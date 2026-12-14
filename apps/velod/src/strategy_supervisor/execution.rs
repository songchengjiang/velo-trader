use std::sync::atomic::AtomicU64;

use nautilus_model::{
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    types::{Price, Quantity},
};
use serde_json::Value;
use velo_command::{
    dsl::{Action, CompiledCommand, RequiredCapability},
    protocol::{
        CommandError, CommandResult, Environment, ExchangeResult, InstrumentPage, LimitResult,
        MarketEstimate, OrderBatchItem, OrderBatchOutcome, OrderBatchResult, PendingOrders,
        RecoveryState, RecoveryStatus,
    },
    strategy::{StrategyQuery, StrategyTrade},
};
use velo_engine_core::backtest_strategy_core::{
    confirmed_trade, instrument_to_info, normalize_strategy_data, order_to_status_report,
    validate_order_id, validate_query_range,
};
use velod::order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission};

use super::registry::{SupervisorBackend, check_run_epoch, error};

pub(super) async fn execute_strategy_query(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
    bound: &InstrumentAny,
    query: StrategyQuery,
) -> Result<Value, CommandError> {
    query.check_target(bound.id())?;
    if let StrategyQuery::Algos { instrument } = query {
        let algos = match backend {
            SupervisorBackend::Live { .. } => {
                let slot = backend.live_slot()?;
                let mgr = slot.ctx.smart_order_manager().ok_or_else(|| {
                    error(
                        "smart_order_unavailable",
                        "SmartOrderManager is not attached to this node",
                    )
                })?;
                mgr.query_parents_for_strategy(
                    strategy_id,
                    owner_epoch,
                    run_epoch,
                    instrument.as_deref(),
                )?
            }
            SupervisorBackend::OfflinePaperFixture => Vec::new(),
            SupervisorBackend::Backtest { .. } => {
                return Err(error(
                    "unsupported_query",
                    "Use ReplaySmartOrders query channel for historical smart-order queries",
                ));
            }
            SupervisorBackend::OfflineUnavailable(env) => {
                return Err(crate::command::unconfigured_account(
                    *env,
                    "query smart orders",
                ));
            }
        };
        let mut data = serde_json::to_value(algos)
            .map_err(|e| error("strategy_query_serialization_failed", e.to_string()))?;
        normalize_strategy_data(&mut data, None);
        return Ok(data);
    }

    let mut order_id = None;
    let (mut start_ms, mut end_ms) = (None, None);
    let mut page = None;
    let (target, instrument) = match query {
        StrategyQuery::Quote { instrument_id } => ("quote", Some(instrument_id.to_string())),
        StrategyQuery::Instrument { instrument_id } => {
            ("instrument", Some(instrument_id.to_string()))
        }
        StrategyQuery::Instruments { page: requested } => {
            page = requested;
            ("instruments", None)
        }
        StrategyQuery::Balance { instrument } => ("balance", instrument),
        StrategyQuery::Positions { instrument } => ("positions", instrument),
        StrategyQuery::Orders { instrument } => ("orders", instrument),
        StrategyQuery::Order { id, instrument } => {
            validate_order_id(&id)?;
            order_id = Some(id);
            ("order", instrument)
        }
        StrategyQuery::History { instrument } => ("history", instrument),
        StrategyQuery::Fills {
            instrument,
            from_ms,
            to_ms,
        } => {
            (start_ms, end_ms) = (from_ms, to_ms);
            ("fills", instrument)
        }
        StrategyQuery::Funding {
            instrument_id,
            from_ms,
            to_ms,
        } => {
            (start_ms, end_ms) = (from_ms, to_ms);
            ("funding", Some(instrument_id.to_string()))
        }
        StrategyQuery::Leverage { instrument_id } => ("leverage", Some(instrument_id.to_string())),
        StrategyQuery::Twap { instrument_id } => ("twap", Some(instrument_id.to_string())),
        StrategyQuery::Status => ("status", None),
        StrategyQuery::Pending => ("pending", None),
        StrategyQuery::Risk => ("risk", None),
        StrategyQuery::Algos { .. } => unreachable!("handled above"),
    };
    validate_query_range(start_ms, end_ms)?;

    let compiled = CompiledCommand {
        account_scope: false,
        action: Action::Query {
            target: target.into(),
            instrument: None,
            order_id,
            start_ms,
            end_ms,
            page,
        },
        instrument: None,
        condition: None,
        dependencies: Vec::new(),
        required_capabilities: vec![RequiredCapability::Read],
        edge: false,
        reduce_only: false,
    };

    let result = match backend {
        SupervisorBackend::Live { environment, .. } => {
            if *environment == Environment::Paper
                && matches!(target, "funding" | "leverage" | "twap")
            {
                return Err(error(
                    "unsupported_query",
                    format!(
                        "Query {target:?} is only supported in live mode and is unavailable in paper mode"
                    ),
                ));
            }
            let slot = backend.live_slot()?;
            slot.ctx
                .execute_manual_command(&compiled, instrument.as_deref())
                .await?
        }
        SupervisorBackend::Backtest { jobs, .. } => {
            jobs.execute_command(&compiled, instrument.as_deref())
                .await?
        }
        SupervisorBackend::OfflinePaperFixture => {
            evaluate_offline_paper_query(target, bound, instrument.as_deref())?
        }
        SupervisorBackend::OfflineUnavailable(env) => {
            return Err(crate::command::unconfigured_account(
                *env,
                "query the account",
            ));
        }
    };

    let ser_err =
        |e: serde_json::Error| error("strategy_query_serialization_failed", e.to_string());
    let mut data = if let Some(exchange) = result.exchange {
        serde_json::to_value(exchange)
            .map_err(ser_err)?
            .as_object_mut()
            .and_then(|v| v.remove("data"))
            .ok_or_else(|| {
                error(
                    "strategy_query_serialization_failed",
                    "Query payload is missing",
                )
            })?
    } else if let Some(quote) = result.quote {
        serde_json::to_value(quote).map_err(ser_err)?
    } else {
        return Err(crate::command::unconfigured_account(
            backend.environment(),
            "query the account",
        ));
    };
    normalize_strategy_data(&mut data, None);
    Ok(data)
}

fn evaluate_offline_paper_query(
    target: &str,
    bound: &InstrumentAny,
    _instrument: Option<&str>,
) -> Result<CommandResult, CommandError> {
    let mut result = CommandResult {
        command: CompiledCommand {
            account_scope: false,
            action: Action::Query {
                target: target.into(),
                instrument: None,
                order_id: None,
                start_ms: None,
                end_ms: None,
                page: None,
            },
            instrument: None,
            condition: None,
            dependencies: Vec::new(),
            required_capabilities: vec![RequiredCapability::Read],
            edge: false,
            reduce_only: false,
        },
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };
    match target {
        "instrument" => {
            result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(bound)));
        }
        "instruments" => {
            result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                page: 1,
                page_size: 50,
                total: 1,
                instruments: vec![instrument_to_info(bound)],
            }));
        }
        "status" | "recovery" => {
            result.exchange = Some(ExchangeResult::RecoveryStatus(RecoveryStatus {
                state: RecoveryState::Disabled,
                pending_count: 0,
                native_unconfirmed_count: 0,
                orphan_open_order_count: 0,
                account_configured: false,
                execution_connected: false,
                last_error: None,
                db: None,
                nuke_task: None,
            }));
        }
        "pending" => {
            result.exchange = Some(ExchangeResult::PendingOrders(PendingOrders {
                total: 0,
                orders: vec![],
            }));
        }
        "risk" => {
            result.exchange = Some(ExchangeResult::RiskStatus(
                velo_command::protocol::RiskStatus {
                    paused: false,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: Some(
                        velo_command::protocol::DEFAULT_MAX_ADVERSE_PRICE_BPS,
                    ),
                    max_spread_bps: Some(velo_command::protocol::DEFAULT_MAX_SPREAD_BPS),
                },
            ));
        }
        "funding" | "leverage" | "twap" => {
            return Err(error(
                "unsupported_query",
                format!(
                    "Query {target:?} is only supported in live mode and is unavailable in paper mode"
                ),
            ));
        }
        _ => {
            return Err(crate::command::unconfigured_account(
                Environment::Paper,
                "query the account",
            ));
        }
    }
    Ok(result)
}

pub(super) fn offline_paper_fixture_default_quote(
    instrument_id: InstrumentId,
) -> nautilus_model::data::QuoteTick {
    nautilus_model::data::QuoteTick::new(
        instrument_id,
        Price::from("50000.0"),
        Price::from("50000.1"),
        Quantity::from("0.001"),
        Quantity::from("0.002"),
        1_700_000_000_000_000_000u64.into(),
        1_700_000_000_000_001_000u64.into(),
    )
}

pub(super) async fn execute_strategy_trade(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    bound: &InstrumentAny,
    trade: StrategyTrade,
    last_quote: Option<nautilus_model::data::QuoteTick>,
    intent_epoch: u64,
    epoch_gate: &AtomicU64,
) -> Result<(Value, bool), CommandError> {
    check_run_epoch(intent_epoch, epoch_gate)?;
    trade.check_target(bound.id())?;

    let (simulated, exchange, limit, market_estimate) = match backend {
        SupervisorBackend::Live { environment, .. } => {
            let slot = backend.live_slot()?;
            if *environment != Environment::Paper && !slot.execute_enabled {
                return Err(crate::command::unconfigured_account(*environment, "trade"));
            }
            if *environment == Environment::Paper
                && matches!(
                    trade,
                    StrategyTrade::Twap { .. } | StrategyTrade::CancelTwap { .. }
                )
            {
                return Err(error(
                    "unsupported_in_mode",
                    "Native venue TWAP is only supported in live mode and is unavailable in paper mode",
                ));
            }
            let exec = slot
                .ctx
                .execute_strategy_trade_with_epoch(strategy_id, intent_epoch, &trade, bound)
                .await?;
            (
                *environment == Environment::Paper,
                exec.exchange,
                exec.limit,
                exec.market_estimate,
            )
        }
        SupervisorBackend::OfflinePaperFixture => {
            if matches!(
                trade,
                StrategyTrade::Twap { .. } | StrategyTrade::CancelTwap { .. }
            ) {
                return Err(error(
                    "unsupported_in_mode",
                    "Native venue TWAP is only supported in live mode and is unavailable in paper mode",
                ));
            }
            if trade.is_smart_order() {
                return Err(error(
                    "unsupported_in_mode",
                    "Smart orders require an active paper/live node or replay/backtest engine",
                ));
            }
            let quote =
                last_quote.or_else(|| Some(offline_paper_fixture_default_quote(bound.id())));
            let planned = OrderPlanner::plan_strategy_trade(
                &trade,
                &PlanContext {
                    trader_id: TraderId::from("TRADER-PAPER"),
                    strategy_id,
                    instrument: bound,
                    quote,
                    mark_price: None,
                    available_quote_balance: None,
                    open_position_qty: None,
                    ts_init: 0.into(),
                },
            )?;
            if matches!(trade, StrategyTrade::Batch { .. }) {
                let PlannedStrategyTrade::Submit(sub) = planned else {
                    return Err(error(
                        "internal",
                        "Batch planner produced unexpected single submission",
                    ));
                };
                let PlannedSubmission::List { orders, .. } = *sub else {
                    return Err(error(
                        "internal",
                        "Batch planner produced unexpected single submission",
                    ));
                };
                let items = orders
                    .iter()
                    .filter_map(|o| {
                        let report = order_to_status_report(
                            o,
                            nautilus_model::identifiers::AccountId::from("PAPER-001"),
                        )?;
                        Some(OrderBatchItem {
                            client_order_id: o.client_order_id().to_string(),
                            outcome: OrderBatchOutcome::Accepted(report),
                        })
                    })
                    .collect::<Vec<_>>();
                let accepted = items.len();
                (
                    true,
                    Some(ExchangeResult::OrderBatch(OrderBatchResult {
                        instrument: bound.id(),
                        accepted,
                        filled: 0,
                        canceled: 0,
                        denied: 0,
                        rejected: 0,
                        unknown: 0,
                        orders: items,
                    })),
                    None,
                    None,
                )
            } else {
                let limit = if matches!(trade, StrategyTrade::Limit { .. }) {
                    let entry_order = match &planned {
                        PlannedStrategyTrade::Submit(sub) => match sub.as_ref() {
                            PlannedSubmission::Single { order, .. } => Some(order),
                            PlannedSubmission::List { orders, .. } => orders.first(),
                        },
                        _ => None,
                    };
                    entry_order.and_then(|o| {
                        let limit_price = o.price()?;
                        let quantity = o.quantity();
                        let notional = bound
                            .try_calculate_notional_value(quantity, limit_price, None)
                            .ok()?;
                        Some(LimitResult {
                            instrument: bound.id(),
                            quantity,
                            limit_price,
                            notional,
                        })
                    })
                } else {
                    None
                };
                (true, None, limit, None)
            }
        }
        SupervisorBackend::Backtest { .. } => {
            return Err(error(
                "unsupported_in_mode",
                "Use SubprocessBacktestStepHandler for historical strategy trade execution",
            ));
        }
        SupervisorBackend::OfflineUnavailable(env) => {
            return Err(crate::command::unconfigured_account(*env, "trade"));
        }
    };

    let dependency_succeeded = match exchange.as_ref() {
        Some(exchange) => confirmed_trade(exchange),
        None => simulated,
    };

    #[derive(serde::Serialize)]
    struct TradeResultPayload {
        simulated: bool,
        exchange: Option<ExchangeResult>,
        limit: Option<LimitResult>,
        market_estimate: Option<MarketEstimate>,
    }

    let mut data = serde_json::to_value(TradeResultPayload {
        simulated,
        exchange,
        limit,
        market_estimate,
    })
    .map_err(|e| error("strategy_trade_serialization_failed", e.to_string()))?;
    normalize_strategy_data(&mut data, None);
    Ok((data, dependency_succeeded))
}
