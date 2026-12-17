use std::{collections::HashMap, sync::atomic::AtomicU64};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::QuoteTick,
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
use serde_json::Value;
use velo_command::{
    command::{Command, QueryTarget},
    protocol::{
        CommandError, CommandResult, Environment, ExchangeResult, InstrumentPage, RecoveryState,
        RecoveryStatus, RiskStatus,
    },
    strategy::{BookSnapshot, StrategyQuery, StrategyTrade},
    strategy_wire::WireTradeAction,
};
use velo_engine_core::{
    backtest_strategy_core::{
        instrument_to_info, normalize_strategy_data, validate_order_id, validate_query_range,
    },
    bridge::{DEFAULT_BOOK_SNAPSHOT_DEPTH, capture_book_snapshot},
    role_gate::RoleGate,
};
use velod::order_planner::{OrderPlanner, PlanContext};

use super::registry::{SupervisorBackend, check_run_epoch, error};

fn resolve_query_instrument(
    instruments: &[InstrumentAny],
    target: Option<InstrumentId>,
) -> Result<&InstrumentAny, CommandError> {
    match target {
        Some(id) => instruments.iter().find(|i| i.id() == id).ok_or_else(|| {
            error(
                "unauthorized_instrument",
                "Target outside the strategy binding",
            )
        }),
        None => instruments
            .first()
            .ok_or_else(|| error("internal", "Strategy has no bound instruments")),
    }
}

pub(super) async fn execute_strategy_query(
    backend: &SupervisorBackend,
    instruments: &[InstrumentAny],
    query: StrategyQuery,
) -> Result<Value, CommandError> {
    if !instruments
        .iter()
        .any(|inst| query.check_target(inst.id()).is_ok())
    {
        return Err(error(
            "unauthorized_instrument",
            "Target outside the strategy binding",
        ));
    }

    if let StrategyQuery::ResolveMarket { instrument } = query {
        let resolved = match backend {
            SupervisorBackend::Live { .. } => backend
                .live_slot()?
                .ctx
                .resolve_instrument(&instrument)
                .ok()
                .map(|i| i.id()),
            SupervisorBackend::Backtest { jobs, .. } => {
                jobs.resolve_instrument(&instrument).ok().map(|i| i.id())
            }
            SupervisorBackend::OfflinePaperFixture => instruments
                .iter()
                .find(|i| {
                    let trimmed = instrument.trim();
                    i.raw_symbol().as_str().eq_ignore_ascii_case(trimmed)
                        || i.id().to_string().eq_ignore_ascii_case(trimmed)
                        || i.id().symbol.as_str().eq_ignore_ascii_case(trimmed)
                })
                .map(Instrument::id),
            SupervisorBackend::OfflineUnavailable(_) => None,
        };
        return match resolved.filter(|id| instruments.iter().any(|i| i.id() == *id)) {
            Some(id) => Ok(Value::String(id.to_string())),
            None => Err(error(
                "unknown_instrument",
                format!("Unknown or unbound instrument '{instrument}'"),
            )),
        };
    }

    if let StrategyQuery::Book {
        instrument_id,
        depth,
    } = query
    {
        let inst = resolve_query_instrument(instruments, Some(instrument_id))?;
        let d = depth.map_or(DEFAULT_BOOK_SNAPSHOT_DEPTH, usize::from);
        let snap = match backend {
            SupervisorBackend::Live { .. } => {
                let slot = backend.live_slot()?;
                let cache = slot.ctx.cache.borrow();
                capture_book_snapshot(&cache, inst.id(), d, cache.quote(&inst.id())).unwrap_or(
                    BookSnapshot {
                        instrument_id: inst.id(),
                        bids: Vec::new(),
                        asks: Vec::new(),
                        ts_ms: 0,
                    },
                )
            }
            SupervisorBackend::OfflinePaperFixture => {
                let q = offline_paper_fixture_default_quote(inst.id());
                BookSnapshot {
                    instrument_id: inst.id(),
                    bids: vec![(q.bid_price.as_f64(), q.bid_size.as_f64())],
                    asks: vec![(q.ask_price.as_f64(), q.ask_size.as_f64())],
                    ts_ms: q.ts_event.as_u64() / 1_000_000,
                }
            }
            SupervisorBackend::Backtest { .. } => {
                return Err(error(
                    "unsupported_in_mode",
                    "Book queries in replay are answered locally from BacktestEngine cache",
                ));
            }
            SupervisorBackend::OfflineUnavailable(env) => {
                return Err(crate::command::unconfigured_account(
                    *env,
                    "query the order book",
                ));
            }
        };
        return serde_json::to_value(snap)
            .map_err(|e| error("strategy_query_serialization_failed", e.to_string()));
    }

    let (start_ms, end_ms) = match &query {
        StrategyQuery::Fills { from_ms, to_ms, .. }
        | StrategyQuery::Funding { from_ms, to_ms, .. } => (*from_ms, *to_ms),
        _ => (None, None),
    };
    validate_query_range(start_ms, end_ms)?;

    let ser_err =
        |e: serde_json::Error| error("strategy_query_serialization_failed", e.to_string());

    // Fast cache-first / range-preserving Live & Paper strategy queries:
    // avoids REST HTTP on hot path, unifies flat PositionStatusReport shape across all 4 modes,
    // and honors `from_ms`/`to_ms` on fills & funding.
    if let SupervisorBackend::Live { environment, .. } = backend {
        let slot = backend.live_slot()?;
        let direct: Option<Value> = match &query {
            StrategyQuery::Balance { .. } => {
                if let Ok(state) = slot.ctx.query_account_from_cache() {
                    Some(serde_json::to_value(state).map_err(ser_err)?)
                } else {
                    None
                }
            }
            StrategyQuery::Positions { instrument } => {
                let id = instrument
                    .as_deref()
                    .map(|s| slot.ctx.resolve_instrument(s).map(|i| i.id()))
                    .transpose()?;
                Some(
                    serde_json::to_value(slot.ctx.query_positions_from_cache(id)?)
                        .map_err(ser_err)?,
                )
            }
            StrategyQuery::Fills { instrument, .. } => {
                let id = instrument
                    .as_deref()
                    .map(|s| slot.ctx.resolve_instrument(s).map(|i| i.id()))
                    .transpose()?;
                Some(
                    serde_json::to_value(slot.ctx.query_fills(id, start_ms, end_ms).await?)
                        .map_err(ser_err)?,
                )
            }
            StrategyQuery::Funding { instrument_id, .. } if *environment != Environment::Paper => {
                let inst = slot.ctx.resolve_instrument(&instrument_id.to_string())?;
                Some(
                    serde_json::to_value(
                        slot.ctx
                            .query_funding_history(Some(&inst), start_ms, end_ms)
                            .await?,
                    )
                    .map_err(ser_err)?,
                )
            }
            _ => None,
        };
        if let Some(mut data) = direct {
            normalize_strategy_data(&mut data, None);
            return Ok(data);
        }
    }

    let (target, instrument, is_live_only) = match query {
        StrategyQuery::Quote { instrument_id } => (
            QueryTarget::Quote {
                symbol: Some(instrument_id.to_string()),
                positional: None,
            },
            Some(instrument_id.to_string()),
            false,
        ),
        StrategyQuery::Instrument { instrument_id } => (
            QueryTarget::Instrument {
                symbol: Some(instrument_id.to_string()),
                positional: None,
            },
            Some(instrument_id.to_string()),
            false,
        ),
        StrategyQuery::Instruments { page } => (
            QueryTarget::Instruments {
                page: page.unwrap_or(1),
            },
            None,
            false,
        ),
        StrategyQuery::Balance { instrument } => (QueryTarget::Balance, instrument, false),
        StrategyQuery::Positions { instrument } => (
            QueryTarget::Positions {
                symbol: instrument.clone(),
            },
            instrument,
            false,
        ),
        StrategyQuery::Orders { instrument } => (
            QueryTarget::Orders {
                symbol: instrument.clone(),
            },
            instrument,
            false,
        ),
        StrategyQuery::Order { id, instrument } => {
            validate_order_id(&id)?;
            (QueryTarget::Order { order_id: id }, instrument, false)
        }
        StrategyQuery::Fills { instrument, .. } => (
            QueryTarget::Fills {
                symbol: instrument.clone(),
            },
            instrument,
            false,
        ),
        StrategyQuery::Funding { instrument_id, .. } => (
            QueryTarget::Funding {
                symbol: Some(instrument_id.to_string()),
            },
            Some(instrument_id.to_string()),
            true,
        ),
        StrategyQuery::Leverage { instrument_id } => (
            QueryTarget::Leverage {
                symbol: Some(instrument_id.to_string()),
            },
            Some(instrument_id.to_string()),
            true,
        ),
        StrategyQuery::Status => (QueryTarget::Status, None, false),
        StrategyQuery::Risk => (QueryTarget::Risk, None, false),
        StrategyQuery::Book { .. } | StrategyQuery::ResolveMarket { .. } => unreachable!(),
    };

    let cmd = Command::Query { target };
    let result = match backend {
        SupervisorBackend::Live { environment, .. } => {
            if *environment == Environment::Paper && is_live_only {
                return Err(error(
                    "unsupported_query",
                    "Query is only supported in live mode and is unavailable in paper mode",
                ));
            }
            let slot = backend.live_slot()?;
            slot.ctx
                .execute_manual_command(&cmd, instrument.as_deref())
                .await?
        }
        SupervisorBackend::Backtest { jobs, .. } => {
            jobs.execute_command(&cmd, instrument.as_deref()).await?
        }
        SupervisorBackend::OfflinePaperFixture => {
            let bound = resolve_query_instrument(instruments, None)?;
            evaluate_offline_paper_query(&cmd, bound)?
        }
        SupervisorBackend::OfflineUnavailable(env) => {
            return Err(crate::command::unconfigured_account(
                *env,
                "query the account",
            ));
        }
    };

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
    cmd: &Command,
    bound: &InstrumentAny,
) -> Result<CommandResult, CommandError> {
    let mut result = CommandResult {
        command: cmd.clone(),
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };
    let Command::Query { target } = cmd else {
        return Err(error("unsupported_query", "Expected query command"));
    };
    match target {
        QueryTarget::Instrument { .. } => {
            result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(bound)));
        }
        QueryTarget::Instruments { .. } => {
            result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                page: 1,
                page_size: 50,
                total: 1,
                instruments: vec![instrument_to_info(bound)],
            }));
        }
        QueryTarget::Status => {
            result.exchange = Some(ExchangeResult::RecoveryStatus(RecoveryStatus {
                state: RecoveryState::Disabled,
                pending_count: 0,
                native_unconfirmed_count: 0,
                orphan_open_order_count: 0,
                account_configured: false,
                funding_unsettled: false,
                execution_connected: false,
                last_error: None,
                nuke_task: None,
            }));
        }
        QueryTarget::Risk => {
            result.exchange = Some(ExchangeResult::RiskStatus(RiskStatus::default()));
        }
        QueryTarget::Funding { .. } | QueryTarget::Leverage { .. } => {
            return Err(error(
                "unsupported_query",
                "Query is only supported in live mode and is unavailable in paper mode",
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

pub(super) fn offline_paper_fixture_default_quote(instrument_id: InstrumentId) -> QuoteTick {
    QuoteTick::new(
        instrument_id,
        Price::from("50000.0"),
        Price::from("50000.1"),
        Quantity::from("0.001"),
        Quantity::from("0.002"),
        1_700_000_000_000_000_000u64.into(),
        1_700_000_000_000_001_000u64.into(),
    )
}

/// Fire-and-Forget synchronous dispatch for one [`WireTradeAction`] emitted during a callback.
///
/// Never awaits venue ACKs or REST endpoints. Returns `Err((instrument_id, err))` ONLY on
/// immediate local planning, authorization, epoch, or `RiskGate` rejection so the supervisor
/// can synthesize an `OrderDenied` execution event back to the strategy.
#[expect(clippy::too_many_arguments)]
pub(super) fn dispatch_strategy_trade_fire_and_forget(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    instruments: &[InstrumentAny],
    role_gate: Option<&RoleGate>,
    action: &WireTradeAction,
    last_quotes: &HashMap<InstrumentId, QuoteTick>,
    intent_epoch: u64,
    epoch_gate: &AtomicU64,
) -> Result<(), (InstrumentId, CommandError)> {
    let default_id = instruments[0].id();
    let target_id = action.trade.target().unwrap_or(default_id);
    if let Err(err) = check_run_epoch(intent_epoch, epoch_gate) {
        return Err((target_id, err));
    }
    let inst = resolve_query_instrument(instruments, action.trade.target())
        .map_err(|err| (target_id, err))?;
    if !matches!(action.trade, StrategyTrade::CancelAllOwned {})
        && let Some(gate) = role_gate
    {
        let now_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
        gate.check(inst.id(), action.trade.is_opening(), now_ns)
            .map_err(|err| (inst.id(), err))?;
    }

    match backend {
        SupervisorBackend::Live { environment, .. } => {
            let slot = backend.live_slot().map_err(|err| (inst.id(), err))?;
            if *environment != Environment::Paper && !slot.execute_enabled {
                return Err((
                    inst.id(),
                    crate::command::unconfigured_account(*environment, "trade"),
                ));
            }
            slot.ctx
                .dispatch_strategy_trade_fire_and_forget(strategy_id, &action.trade, inst)
                .map_err(|err| (inst.id(), err))
        }
        SupervisorBackend::OfflinePaperFixture => {
            let quote = last_quotes
                .get(&inst.id())
                .copied()
                .or_else(|| Some(offline_paper_fixture_default_quote(inst.id())));
            OrderPlanner::plan_strategy_trade(
                &action.trade,
                &PlanContext {
                    trader_id: TraderId::from("TRADER-PAPER"),
                    strategy_id,
                    instrument: inst,
                    quote,
                    mark_price: None,
                    available_quote_balance: None,
                    open_position_qty: None,
                    ts_init: 0.into(),
                },
            )
            .map(|_| ())
            .map_err(|err| (inst.id(), err))
        }
        SupervisorBackend::Backtest { .. } => Err((
            inst.id(),
            error(
                "unsupported_in_mode",
                "Use SubprocessBacktestStepHandler for historical strategy trade execution",
            ),
        )),
        SupervisorBackend::OfflineUnavailable(env) => Err((
            inst.id(),
            crate::command::unconfigured_account(*env, "trade"),
        )),
    }
}
