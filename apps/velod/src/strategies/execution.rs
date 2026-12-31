use std::{collections::HashMap, sync::atomic::AtomicU64, time::Duration};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::QuoteTick,
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
use serde_json::Value;
use velo_command::{
    protocol::{
        CommandError, Environment, InstrumentPage, RecoveryState, RecoveryStatus, RiskStatus,
    },
    strategy::normalize_strategy_data,
};
use velo_engine_core::{
    bridge::{DEFAULT_BOOK_SNAPSHOT_DEPTH, capture_book_snapshot},
    projections::{
        account_to_summary, fill_report_to_dto, instrument_to_info, order_report_to_dto,
        position_report_to_dto, validate_order_id, validate_query_range,
    },
    role_gate::RoleGate,
};
use velo_strategy_step::{
    Session, StrategyMarketSnapshot, StrategyQuery, StrategyTrade, StrategyTradeAction,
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

/// Capture only bound markets before on_start. Subsequent frames advance the
/// worker's local view. No query can see a newer tick from the host cache.
pub(super) fn initial_market(
    backend: &SupervisorBackend,
    instruments: &[InstrumentAny],
    session: &Session,
) -> Result<StrategyMarketSnapshot, CommandError> {
    let mut market = StrategyMarketSnapshot {
        instruments: instruments.iter().map(instrument_to_info).collect(),
        ..Default::default()
    };
    match backend {
        SupervisorBackend::Live { .. } => {
            let slot = backend.live_slot()?;
            let ctx = &slot.ctx;
            market.freshness = ctx.execution.risk_gate.price_freshness_budget();
            let connection = ctx.venue.market_gate.as_ref().map(|g| g.state());
            if connection.is_some_and(|s| !s.ready) {
                return Ok(market);
            }
            let cache = ctx.node.cache.borrow();
            for (&id, sub) in session.instrument_table.iter().zip(&session.subscriptions) {
                let wants_quote = session.roles.is_empty() || sub.quote;
                if !wants_quote && !sub.book_deltas {
                    continue;
                }
                let quote = cache.quote(&id).filter(|q| {
                    wants_quote && connection.is_none_or(|s| q.ts_init.as_u64() >= s.opened_ns)
                });
                market.quotes.extend(quote.copied());
                let book = capture_book_snapshot(&cache, id, DEFAULT_BOOK_SNAPSHOT_DEPTH, quote);
                market.books.extend(
                    book.filter(|b| connection.is_none_or(|s| b.ts_ms >= s.opened_ns / 1_000_000)),
                );
            }
        }
        SupervisorBackend::OfflinePaperFixture => {
            market.quotes.extend(
                session
                    .instrument_table
                    .iter()
                    .zip(&session.subscriptions)
                    .filter_map(|(id, sub)| (session.roles.is_empty() || sub.quote).then_some(id))
                    .copied()
                    .map(offline_paper_fixture_default_quote),
            );
        }
        SupervisorBackend::OfflineUnavailable(env) => {
            return Err(crate::command::unconfigured_account(
                *env,
                "start the strategy",
            ));
        }
    }
    Ok(market)
}

/// Cold strategy queries only read a current local projection. Deliberately
/// synchronous so adding an exchange request requires changing this contract.
pub(super) fn execute_strategy_query(
    backend: &SupervisorBackend,
    instruments: &[InstrumentAny],
    query: StrategyQuery,
    remaining: Duration,
) -> Result<Value, CommandError> {
    let scope = |name: Option<&str>| {
        name.map(|name| {
            instruments
                .iter()
                .map(Instrument::id)
                .find(|id| id.to_string() == name)
                .ok_or_else(|| error("unknown_instrument", "Instrument outside the data binding"))
        })
        .transpose()
    };

    match &query {
        StrategyQuery::Funding { from_ms, to_ms, .. }
        | StrategyQuery::Fills { from_ms, to_ms, .. } => validate_query_range(*from_ms, *to_ms)?,
        StrategyQuery::Order { id, .. } => validate_order_id(id)?,
        _ => {}
    }
    let mut data = match query {
        StrategyQuery::Quote { .. }
        | StrategyQuery::Book { .. }
        | StrategyQuery::Instrument { .. }
        | StrategyQuery::ResolveMarket { .. } => {
            return Err(error(
                "state_version_unavailable",
                "Market queries require the strategy's local frame",
            ));
        }
        StrategyQuery::Funding { .. } | StrategyQuery::Leverage { .. } => {
            return Err(error(
                "unsupported_query",
                "No local funding payment or leverage snapshot is available",
            ));
        }
        _ => match backend {
            SupervisorBackend::Live { .. } => {
                let ctx = backend.live_slot()?.ctx;
                match query {
                    StrategyQuery::Instruments { page } => {
                        serde_json::to_value(ctx.query_instruments_from_cache(page.unwrap_or(1)))
                    }
                    StrategyQuery::Balance { instrument } => {
                        scope(instrument.as_deref())?;
                        serde_json::to_value(account_to_summary(&ctx.query_account_from_cache()?)?)
                    }
                    StrategyQuery::Positions { instrument } => serde_json::to_value(
                        ctx.query_positions_from_cache(scope(instrument.as_deref())?)?
                            .iter()
                            .map(position_report_to_dto)
                            .collect::<Vec<_>>(),
                    ),
                    StrategyQuery::Orders { instrument } => serde_json::to_value(
                        ctx.query_open_orders_from_cache(scope(instrument.as_deref())?)?
                            .iter()
                            .map(order_report_to_dto)
                            .collect::<Result<Vec<_>, _>>()?,
                    ),
                    StrategyQuery::Order { id, instrument } => serde_json::to_value(
                        ctx.query_order_status(&id, scope(instrument.as_deref())?)?
                            .as_ref()
                            .map(order_report_to_dto)
                            .transpose()?,
                    ),
                    StrategyQuery::Fills {
                        instrument,
                        from_ms,
                        to_ms,
                    } => serde_json::to_value(
                        ctx.query_fills_from_cache(
                            scope(instrument.as_deref())?,
                            from_ms,
                            to_ms,
                            Some(remaining),
                        )?
                        .iter()
                        .map(fill_report_to_dto)
                        .collect::<Vec<_>>(),
                    ),
                    StrategyQuery::Status => serde_json::to_value(ctx.recovery_status()),
                    StrategyQuery::Risk => serde_json::to_value(ctx.execution.risk_gate.status()),
                    _ => unreachable!(),
                }
            }
            SupervisorBackend::OfflinePaperFixture => match query {
                StrategyQuery::Instruments { .. } => serde_json::to_value(InstrumentPage {
                    page: 1,
                    page_size: 50,
                    total: instruments.len() as u32,
                    instruments: instruments.iter().map(instrument_to_info).collect(),
                }),
                StrategyQuery::Status => serde_json::to_value(RecoveryStatus {
                    state: RecoveryState::Disabled,
                    pending_count: 0,
                    native_unconfirmed_count: 0,
                    orphan_open_order_count: 0,
                    unverified_fault_orders: 0,
                    account_configured: false,
                    funding_unsettled: false,
                    execution_connected: false,
                    last_error: None,
                    nuke_task: None,
                    execution_health: None,
                }),
                StrategyQuery::Risk => serde_json::to_value(RiskStatus::default()),
                _ => {
                    return Err(crate::command::unconfigured_account(
                        Environment::Paper,
                        "query the account",
                    ));
                }
            },
            SupervisorBackend::OfflineUnavailable(env) => {
                return Err(crate::command::unconfigured_account(
                    *env,
                    "query the account",
                ));
            }
        },
    }
    .map_err(|e| error("strategy_query_serialization_failed", e.to_string()))?;
    normalize_strategy_data(&mut data, None);
    Ok(data)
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

/// Fire-and-Forget synchronous dispatch for one [`StrategyTradeAction`] emitted during a callback.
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
    action: &StrategyTradeAction,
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
        SupervisorBackend::OfflineUnavailable(env) => Err((
            inst.id(),
            crate::command::unconfigured_account(*env, "trade"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local::new_shared_live_state;
    use nautilus_core::UUID4;
    use nautilus_model::{
        accounts::{AccountAny, MarginAccount},
        enums::AccountType,
        events::AccountState,
        identifiers::Venue,
        types::{AccountBalance, Money},
    };
    use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};

    #[test]
    fn live_strategy_queries_do_not_require_an_adapter_and_reject_stale_accounts() {
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _guard = rt.enter();
        let venue = Venue::from("HYPERLIQUID");
        let mut host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-LOCAL"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let ctx = &mut host.ctx;
        ctx.venue.live_execution_enabled = true;
        assert!(ctx.venue.adapter.is_none());
        let backend = SupervisorBackend::Live {
            environment: Environment::Testnet,
            state: new_shared_live_state(ctx.clone(), true, None),
        };
        let instruments = [velo_venues_core::default_decoder_for_venue(venue)
            .unwrap()
            .instrument()
            .clone()];
        let id = instruments[0].id();
        ctx.node
            .cache
            .borrow_mut()
            .add_instrument(instruments[0].clone())
            .unwrap();
        let quote = offline_paper_fixture_default_quote(id);
        ctx.node.cache.borrow_mut().add_quote(quote).unwrap();
        let seed = initial_market(&backend, &instruments, &Session::all(id)).unwrap();
        assert_eq!(seed.instruments[0].instrument, id.to_string());
        assert_eq!(seed.quotes, [quote]);
        assert_eq!(seed.books[0].instrument_id, id);
        let gate = velo_venues::OrderGate::new(velo_venues::OrderDenial::Disconnected);
        gate.open(gate.state().generation);
        if let SupervisorBackend::Live { state, .. } = &backend {
            state.borrow_mut().ctx.venue.market_gate = Some(gate);
        }
        let reopened = initial_market(&backend, &instruments, &Session::all(id)).unwrap();
        assert!(reopened.quotes.is_empty() && reopened.books.is_empty());
        assert_eq!(reopened.instruments, seed.instruments);
        let run = |q| execute_strategy_query(&backend, &instruments, q, Duration::from_secs(1));
        let fills = StrategyQuery::Fills {
            instrument: Some(id.to_string()),
            from_ms: Some(1),
            to_ms: Some(2),
        };
        assert_eq!(run(fills.clone()).unwrap(), serde_json::json!([]));
        // The offline host has no connected adapter to publish the initial balance.
        let total = Money::from("1000 USDC");
        let account = AccountState::new(
            ctx.account_id,
            AccountType::Margin,
            vec![AccountBalance::new(total, Money::from("0 USDC"), total)],
            vec![],
            true,
            UUID4::new(),
            42_999_999.into(),
            43_000_000.into(),
            Some(total.currency),
        );
        ctx.node
            .cache
            .borrow_mut()
            .add_account(AccountAny::Margin(MarginAccount::new(account, false)))
            .unwrap();
        let balance = run(StrategyQuery::Balance { instrument: None }).unwrap();
        assert_eq!(balance["account_type"], "margin");
        assert_eq!(balance["ts_event_ms"], 42);
        assert!(balance.get("ts_init").is_none());
        assert_eq!(balance["balances"][0]["currency"], "USDC");
        assert_eq!(
            balance["balances"][0]["total"],
            total.as_decimal().to_string()
        );
        assert_eq!(
            execute_strategy_query(&backend, &instruments, fills.clone(), Duration::ZERO)
                .unwrap_err()
                .code,
            "strategy_query_timeout"
        );
        for q in [
            StrategyQuery::Funding {
                instrument_id: id,
                from_ms: None,
                to_ms: None,
            },
            StrategyQuery::Leverage { instrument_id: id },
        ] {
            assert_eq!(run(q).unwrap_err().code, "unsupported_query");
        }
        assert_eq!(
            run(StrategyQuery::Fills {
                instrument: None,
                from_ms: Some(2),
                to_ms: Some(1)
            })
            .unwrap_err()
            .code,
            "invalid_argument"
        );
        ctx.execution.risk_gate.set_reconcile_blocking(true);
        for q in [
            fills,
            StrategyQuery::Balance { instrument: None },
            StrategyQuery::Orders { instrument: None },
            StrategyQuery::Positions { instrument: None },
        ] {
            assert_eq!(run(q).unwrap_err().code, "recovery_in_progress");
        }
    }
}
