use std::{cell::RefCell, collections::HashMap, rc::Rc};

use futures_util::future::join_all;
use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    messages::execution::{BatchCancelOrders, CancelOrder, ModifyOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedHandler},
};
use nautilus_core::{Params, UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    enums::{OrderSide, OrderStatus, PositionSide},
    events::OrderEventAny,
    identifiers::{ClientOrderId, InstrumentId, PositionId, StrategyId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::Price,
};
use rust_decimal::Decimal;
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, timeout, timeout_at},
};
use ustr::Ustr;
use velo_command::{
    command::{Amount, Command, MarginMode, QueryTarget, RiskCmd},
    protocol::{
        AmendResult, CANCEL_BATCH_CONFIRM_TIMEOUT, CLOSE_UNSUBMITTED_DEADLINE_CODE,
        CLOSE_UNSUBMITTED_DISCONNECTED_CODE, CancelBatchItem, CancelBatchResult, CancelBatchStatus,
        CancelResult, CloseBatchItem, CloseBatchOutcome, CloseBatchResult, CommandError,
        CommandResult, ExchangeResult, FundingPayment, InstrumentInfo, InstrumentPage,
        MarginSettings, MarginSettingsChange, RiskStatus,
    },
};
use velo_engine_core::risk_gate::RiskLimitUpdate;

use super::{
    LiveNodeContext, MAX_NATIVE_CANCEL_ORDERS, ORDER_ACK_TIMEOUT, ORDER_EVENT_PATTERN,
    OrderEventSubscription, ack_to_exchange_result, denial_reason_to_cmd, instrument_to_info,
    release_risk_orders, venue_err_to_cmd, venue_query,
};
use crate::{
    manual_desk::{MANUAL_DESK_STRATEGY_ID, ManualActionAck, ManualOrderAck, VeloManualDesk},
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
};

pub(crate) struct SizingInputs {
    pub balance: Option<Decimal>,
    pub position: Option<(OrderSide, Decimal)>,
}

fn with_manual_desk<T>(
    f: impl FnOnce(&mut VeloManualDesk) -> Result<T, CommandError>,
) -> Result<T, CommandError> {
    let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&Ustr::from(MANUAL_DESK_STRATEGY_ID))
        .ok_or_else(|| {
            CommandError::new("internal", "VeloManualDesk strategy is not registered")
        })?;
    f(&mut desk)
}

impl LiveNodeContext {
    pub(crate) async fn sizing_inputs(
        &self,
        instrument: &InstrumentAny,
        strategy: Option<StrategyId>,
        refresh_balance: bool,
        refresh_position: bool,
    ) -> Result<SizingInputs, CommandError> {
        let currency = instrument.quote_currency();
        let balance = if self.live_execution_enabled && refresh_balance {
            let state = self.query_account().await?;
            Some(
                state
                    .balances
                    .iter()
                    .find(|b| b.currency == currency)
                    .ok_or_else(|| {
                        CommandError::new("invalid_snapshot", format!("Missing {currency} balance"))
                    })?
                    .free
                    .as_decimal(),
            )
        } else {
            self.cache
                .borrow()
                .account(&self.account_id)
                .and_then(|a| a.balance_free(Some(currency)))
                .map(|m| m.as_decimal())
        };
        let mut position = self
            .cache
            .borrow()
            .positions_open(None, Some(&instrument.id()), strategy.as_ref(), None, None)
            .into_iter()
            .find(|p| !p.quantity.is_zero())
            .map(|p| {
                (
                    if p.side == PositionSide::Short {
                        OrderSide::Sell
                    } else {
                        OrderSide::Buy
                    },
                    p.quantity.as_decimal().abs(),
                )
            });
        if self.live_execution_enabled && refresh_position {
            let actual = self
                .close_targets(Some(instrument))
                .await?
                .into_iter()
                .next()
                .map(|(_, s, q)| (s, q));
            position = if strategy.is_some() {
                position
                    .zip(actual)
                    .and_then(|((s, owned), (ns, net))| (s == ns).then_some((s, owned.min(net))))
            } else {
                actual
            };
        }
        Ok(SizingInputs { balance, position })
    }

    pub async fn execute_manual_command(
        &self,
        command: &Command,
        instrument_query: Option<&str>,
    ) -> Result<CommandResult, CommandError> {
        self.execute_manual_command_with_cancel(command, instrument_query, None)
            .await
    }

    pub async fn execute_manual_command_with_cancel(
        &self,
        command: &Command,
        instrument_query: Option<&str>,
        mut cancel: Option<watch::Receiver<bool>>,
    ) -> Result<CommandResult, CommandError> {
        let mut result = CommandResult {
            command: command.clone(),
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: None,
        };

        match command {
            Command::Use { symbol, clear } => {
                if !clear && let Some(sym) = symbol.as_deref() {
                    result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(
                        &self.resolve_instrument(sym)?,
                    )));
                }
                return Ok(result);
            }
            Command::Halt => {
                result.exchange = Some(ExchangeResult::RiskStatus(
                    self.set_risk_paused_async(true).await?,
                ));
                return Ok(result);
            }
            Command::Resume => {
                if self.is_nuke_in_progress() {
                    return Err(CommandError::new(
                        "nuke_in_progress",
                        "Cannot resume opening orders while an emergency nuke task is in progress.",
                    ));
                }
                if self.live_execution_enabled
                    && self.is_running()
                    && self.risk_gate.reconcile_blocking()
                {
                    let _ = self.try_reconcile_account_recovery_if_needed().await;
                }
                if self.risk_gate.reconcile_blocking() {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        "Account reconciliation has not completed; cannot resume opening orders.",
                    ));
                }
                result.exchange = Some(ExchangeResult::RiskStatus(
                    self.set_risk_paused_async(false).await?,
                ));
                return Ok(result);
            }
            Command::Nuke { force, symbol } => {
                let scope = self
                    .resolve_opt_instrument(symbol.as_deref())?
                    .map(|i| i.id());
                result.exchange = Some(ExchangeResult::Nuke(
                    crate::nuke_manager::execute_kill_switch(self, scope, *force).await?,
                ));
                return Ok(result);
            }
            Command::Risk { cmd } => {
                result.exchange = Some(ExchangeResult::RiskStatus(
                    self.execute_risk_cmd(cmd).await?,
                ));
                return Ok(result);
            }
            Command::Query { target } => {
                self.execute_query_target(target, instrument_query, &mut result)
                    .await?;
                return Ok(result);
            }
            Command::Strat { .. } | Command::Replay { .. } => {
                return Err(CommandError::new(
                    "unsupported_command",
                    "Strategy and replay commands must be dispatched through the daemon router",
                ));
            }
            _ => {}
        }

        self.require_running()?;

        match command {
            Command::Cancel { order_id, symbol } => {
                self.risk_gate.admit_cancel(1)?;
                let expected = self
                    .resolve_opt_instrument(symbol.as_deref())?
                    .map(|i| i.id());
                match self.cancel_order_by_id(order_id.as_str(), expected).await? {
                    ManualActionAck::Confirmed => {
                        result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                            order_id: order_id.clone(),
                        }))
                    }
                    ManualActionAck::Rejected(reason) => {
                        return Err(CommandError::new("cancel_rejected", reason));
                    }
                }
                return Ok(result);
            }
            Command::CancelAll { symbol } => {
                let inst_id = self
                    .resolve_opt_instrument(symbol.as_deref())?
                    .map(|i| i.id());
                let open_count = self
                    .cache
                    .borrow()
                    .orders_open(None, inst_id.as_ref(), None, Some(&self.account_id), None)
                    .len();
                if open_count > 0 {
                    self.risk_gate.admit_cancel(open_count)?;
                }
                result.exchange = Some(ExchangeResult::CancelBatch(self.cancel_all(inst_id).await));
                return Ok(result);
            }
            Command::Amend {
                order_id,
                price,
                amount,
                symbol,
            } => {
                let expected = self
                    .resolve_opt_instrument(symbol.as_deref())?
                    .map(|i| i.id());
                result.exchange = Some(ExchangeResult::Amend(
                    self.amend_order_by_id(order_id, *price, *amount, expected)
                        .await?,
                ));
                return Ok(result);
            }
            Command::Leverage {
                leverage,
                mode,
                symbol,
            } => {
                let inst = self
                    .resolve_instrument(symbol.as_deref().or(instrument_query).unwrap_or("BTC"))?;
                let lev = std::num::NonZeroU32::new(*leverage).ok_or_else(|| {
                    CommandError::new("invalid_leverage", "Leverage must be positive")
                })?;
                let adapter = self.require_adapter()?;
                let resolved_mode = match mode {
                    Some(m) => *m,
                    None => match venue_query(
                        adapter.query_active_asset_data(&inst),
                        "exchange_query_timeout",
                        "Leverage query timed out",
                    )
                    .await
                    {
                        Ok(data) => match data.mode {
                            velo_venues::VenueMarginMode::Cross => MarginMode::Cross,
                            velo_venues::VenueMarginMode::Isolated => MarginMode::Isolated,
                        },
                        Err(_) => MarginMode::Cross,
                    },
                };
                adapter
                    .set_leverage(&inst, lev, resolved_mode == MarginMode::Cross)
                    .await
                    .map_err(venue_err_to_cmd)?;
                result.exchange =
                    Some(ExchangeResult::MarginSettingsChange(MarginSettingsChange {
                        requested: MarginSettings {
                            leverage: *leverage,
                            mode: resolved_mode,
                        },
                        observed: None,
                    }));
                return Ok(result);
            }
            Command::Close {
                all: true, symbol, ..
            } => {
                let inst = self.resolve_opt_instrument(symbol.as_deref())?;
                result.exchange = Some(ExchangeResult::CloseBatch(
                    self.close_all_positions(inst.as_ref(), cancel).await?,
                ));
                return Ok(result);
            }
            _ => {}
        }

        let canonical = command.clone().canonicalize();
        let inst = self.resolve_instrument(
            canonical
                .explicit_symbol()
                .or(instrument_query)
                .unwrap_or("BTC"),
        )?;
        if self.paper_manual_quotes {
            with_manual_desk(|desk| {
                desk.pin_paper_quotes(inst.id());
                Ok(())
            })?;
        }
        let live_close = self.live_execution_enabled && matches!(canonical, Command::Close { .. });
        if live_close && is_cancelled(&cancel) {
            return Err(close_disconnected_error());
        }

        let (percent, reduce_only) = match &canonical {
            Command::Market {
                amount,
                reduce_only,
                ..
            }
            | Command::Limit {
                amount,
                reduce_only,
                ..
            } => (matches!(amount, Amount::Percent(_)), *reduce_only),
            Command::Stop {
                amount,
                reduce_only,
                ..
            }
            | Command::Take {
                amount,
                reduce_only,
                ..
            } => (
                matches!(amount, Some(Amount::Percent(_))),
                *reduce_only || amount.is_none(),
            ),
            Command::Close { amount, .. } => (matches!(amount, Some(Amount::Percent(_))), true),
            _ => (false, false),
        };
        let needs_position = live_close
            || (self.live_execution_enabled
                && (matches!(
                    canonical,
                    Command::Stop { amount: None, .. } | Command::Take { amount: None, .. }
                ) || (percent && reduce_only)));

        let quote = if live_close {
            let cached = self.cache.borrow().quote(&inst.id()).copied();
            match cached {
                Some(q) => Some(q),
                None => tokio::select! {
                    biased;
                    () = wait_cancelled(&mut cancel) => return Err(close_disconnected_error()),
                    quote = self.query_quote(&inst) => quote.ok(),
                },
            }
        } else {
            self.query_quote(&inst).await.ok()
        };

        let sizing = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel), if needs_position => return Err(close_disconnected_error()),
            inputs = self.sizing_inputs(&inst, None, percent && !reduce_only, needs_position) => inputs?,
        };
        let plan_ctx = PlanContext {
            trader_id: self.trader_id,
            strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
            instrument: &inst,
            quote,
            mark_price: None,
            available_quote_balance: sizing.balance,
            open_position_qty: sizing.position,
            ts_init: get_atomic_clock_realtime().get_time_ns(),
        };

        match OrderPlanner::plan_command(&canonical, &plan_ctx)? {
            PlannedSubmission::Single {
                order,
                params,
                risk,
            } => {
                if live_close
                    && sizing
                        .position
                        .is_some_and(|(_, qty)| order.quantity().as_decimal() > qty)
                {
                    return Err(CommandError::new(
                        "invalid_input",
                        "Close quantity exceeds the current venue position",
                    ));
                }
                self.admit_with_price_guard_and_reconcile(
                    &inst,
                    std::slice::from_ref(&order),
                    params.as_ref(),
                    quote,
                    &risk,
                    1,
                )
                .await?;
                if live_close && is_cancelled(&cancel) {
                    release_risk_orders(&self.risk_gate, &risk);
                    return Err(close_disconnected_error());
                }
                let cid = order.client_order_id();
                let rx = self
                    .submit_via_manual_desk(order, params)
                    .inspect_err(|_| release_risk_orders(&self.risk_gate, &risk))?;
                let ack = timeout(ORDER_ACK_TIMEOUT, rx).await
                    .map_err(|_| CommandError::new("order_outcome_unknown", format!("Order submission timed out waiting for acknowledgment (client_order_id={cid})")))?
                    .map_err(|_| CommandError::new("order_outcome_unknown", format!("Order acknowledgment channel closed (client_order_id={cid})")))?;
                result.exchange = Some(if live_close {
                    ExchangeResult::Order(self.close_receipt_until(ack, None, &mut cancel).await?)
                } else {
                    ack_to_exchange_result(ack)?
                });
            }
            PlannedSubmission::List {
                orders,
                params,
                risk,
            } => {
                self.admit_with_price_guard_and_reconcile(
                    &inst,
                    &orders,
                    params.as_ref(),
                    quote,
                    &risk,
                    orders.len(),
                )
                .await?;
                let receivers = self
                    .submit_list_via_manual_desk(orders, params)
                    .inspect_err(|_| release_risk_orders(&self.risk_gate, &risk))?;
                let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
                let acks = join_all(
                    receivers
                        .into_iter()
                        .map(|(_, rx)| timeout_at(deadline, rx)),
                )
                .await;
                let mut reports = Vec::with_capacity(acks.len());
                for ack_res in acks {
                    let ack = ack_res
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Order list timed out waiting for acknowledgment",
                            )
                        })?
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Order list acknowledgment channel closed",
                            )
                        })?;
                    match ack {
                        ManualOrderAck::Accepted {
                            report: Some(r), ..
                        }
                        | ManualOrderAck::Filled {
                            report: Some(r), ..
                        }
                        | ManualOrderAck::Canceled {
                            report: Some(r), ..
                        } => reports.push(r),
                        ManualOrderAck::Denied { reason, .. } => {
                            return Err(denial_reason_to_cmd(&reason));
                        }
                        ManualOrderAck::Rejected { reason, .. } => {
                            return Err(CommandError::new("order_rejected", reason));
                        }
                        _ => {}
                    }
                }
                result.exchange = Some(ExchangeResult::Orders(reports));
            }
        }
        Ok(result)
    }

    async fn execute_risk_cmd(&self, cmd: &RiskCmd) -> Result<RiskStatus, CommandError> {
        let gate = self.risk_gate.clone();
        let status = match cmd {
            RiskCmd::Status => return Ok(gate.status()),
            RiskCmd::Set {
                max_order_notional,
                max_market_exposure,
                max_account_exposure,
                max_adverse_price_bps,
                max_spread_bps,
                max_daily_loss,
                max_drawdown_pct,
                max_open_orders,
                max_order_submit_rate,
                max_cancel_rate,
                strategy,
                strategy_paused,
            } => {
                if strategy_paused.is_some() && strategy.is_none() {
                    return Err(CommandError::new(
                        "invalid_argument",
                        "--strategy-paused requires --strategy <STRATEGY_ID>",
                    ));
                }
                let update = RiskLimitUpdate {
                    max_order_notional: *max_order_notional,
                    max_market_exposure: *max_market_exposure,
                    max_account_exposure: *max_account_exposure,
                    max_adverse_price_bps: *max_adverse_price_bps,
                    max_spread_bps: *max_spread_bps,
                    max_daily_loss: *max_daily_loss,
                    max_drawdown_pct: *max_drawdown_pct,
                    max_open_orders: *max_open_orders,
                    max_order_submit_rate: max_order_submit_rate.clone(),
                    max_cancel_rate: max_cancel_rate.clone(),
                    strategy: strategy.clone(),
                };
                if update.is_empty() && strategy_paused.is_none() {
                    return Err(CommandError::new(
                        "invalid_argument",
                        "Specify at least one risk limit or --strategy-paused",
                    ));
                }
                let (sid, paused) = (strategy.clone(), *strategy_paused);
                tokio::task::spawn_blocking(move || {
                    let mut last = (!update.is_empty())
                        .then(|| gate.configure(update, None))
                        .transpose()?;
                    if let (Some(sid), Some(p)) = (sid, paused) {
                        last = Some(gate.set_strategy_paused(&sid, p)?);
                    }
                    Ok::<_, CommandError>(last.unwrap_or_else(|| gate.status()))
                })
                .await
                .map_err(|e| {
                    CommandError::new("risk_unavailable", format!("risk update task failed: {e}"))
                })??
            }
            RiskCmd::Clear { strategy } => {
                let sid = strategy.clone();
                tokio::task::spawn_blocking(move || match sid {
                    Some(sid) => gate.clear_strategy_limits(&sid),
                    None => gate.clear_limits(None),
                })
                .await
                .map_err(|e| {
                    CommandError::new("risk_unavailable", format!("risk clear task failed: {e}"))
                })??
            }
            RiskCmd::ResetDrawdown => {
                tokio::task::spawn_blocking(move || gate.reset_drawdown_watermarks())
                    .await
                    .map_err(|e| {
                        CommandError::new(
                            "risk_unavailable",
                            format!("risk reset task failed: {e}"),
                        )
                    })??
            }
        };
        self.risk_gate.sync_to_risk_engine(&self.risk_engine);
        Ok(status)
    }

    fn resolve_opt_instrument(
        &self,
        q: Option<&str>,
    ) -> Result<Option<InstrumentAny>, CommandError> {
        q.map(|s| self.resolve_instrument(s)).transpose()
    }

    async fn execute_query_target(
        &self,
        target: &QueryTarget,
        instrument_query: Option<&str>,
        result: &mut CommandResult,
    ) -> Result<(), CommandError> {
        let effective = target.symbol().or(instrument_query);
        match target {
            QueryTarget::Instrument { .. } => {
                let q = effective.ok_or_else(|| {
                    CommandError::new(
                        "instrument_required",
                        "Select an instrument first with `use <symbol>` or pass `--symbol`.",
                    )
                })?;
                result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(
                    &self.resolve_instrument(q)?,
                )));
            }
            QueryTarget::Instruments { page } => {
                let mut all: Vec<InstrumentInfo> = self
                    .cache
                    .borrow()
                    .instruments(&self.primary_venue, None)
                    .into_iter()
                    .map(instrument_to_info)
                    .collect();
                all.sort_by(|a, b| a.symbol.cmp(&b.symbol));
                let (per_page, total) = (50_u32, all.len());
                let requested = (*page).clamp(1, total.div_ceil(per_page as usize).max(1) as u32);
                let start = ((requested - 1) * per_page) as usize;
                result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                    page: requested,
                    page_size: per_page,
                    total: total as u32,
                    instruments: all
                        .into_iter()
                        .skip(start)
                        .take(per_page as usize)
                        .collect(),
                }));
            }
            QueryTarget::Status => {
                result.exchange = Some(ExchangeResult::RecoveryStatus(self.recovery_status()))
            }
            QueryTarget::Risk => {
                result.exchange = Some(ExchangeResult::RiskStatus(self.risk_gate.status()))
            }
            QueryTarget::Quote { .. } => {
                result.quote = Some(
                    self.query_quote(&self.resolve_instrument(effective.unwrap_or("BTC"))?)
                        .await?,
                )
            }
            QueryTarget::Book { depth, .. } => {
                let inst = self.resolve_instrument(effective.unwrap_or("BTC"))?;
                result.exchange = Some(ExchangeResult::Book(
                    self.query_book_from_cache(&inst, *depth)?,
                ));
            }
            QueryTarget::Balance => {
                result.exchange = Some(ExchangeResult::Account(self.query_account_from_cache()?))
            }
            QueryTarget::Positions { .. } => {
                let inst = self.resolve_opt_instrument(effective)?;
                result.exchange = Some(if self.live_execution_enabled {
                    ExchangeResult::PositionDetails(
                        self.query_venue_positions(inst.as_ref()).await?,
                    )
                } else {
                    ExchangeResult::Positions(
                        self.query_positions_from_cache(inst.as_ref().map(Instrument::id)),
                    )
                });
            }
            QueryTarget::Orders { .. } => {
                let id = self.resolve_opt_instrument(effective)?.map(|i| i.id());
                result.exchange = Some(ExchangeResult::Orders(
                    self.query_open_orders_from_cache(id),
                ));
            }
            QueryTarget::Order { order_id } => {
                result.exchange = Some(ExchangeResult::OrderStatus(
                    self.query_order_status(order_id, None).await?,
                ));
            }
            QueryTarget::Fills { .. } => {
                let id = self.resolve_opt_instrument(effective)?.map(|i| i.id());
                result.exchange = Some(ExchangeResult::Fills(
                    self.query_fills(id, None, None).await?,
                ));
            }
            QueryTarget::Leverage { .. } => {
                let inst = self.resolve_instrument(effective.unwrap_or("BTC"))?;
                let data = venue_query(
                    self.require_adapter()?.query_active_asset_data(&inst),
                    "exchange_query_timeout",
                    "Leverage query timed out",
                )
                .await?;
                result.exchange = Some(ExchangeResult::MarginSettings(MarginSettings {
                    leverage: data.leverage,
                    mode: match data.mode {
                        velo_venues::VenueMarginMode::Cross => MarginMode::Cross,
                        velo_venues::VenueMarginMode::Isolated => MarginMode::Isolated,
                    },
                }));
            }
            QueryTarget::Funding { .. } => {
                let inst = self.resolve_opt_instrument(effective)?;
                let rows = venue_query(
                    self.require_adapter()?
                        .query_funding_history(inst.as_ref(), None, None),
                    "exchange_query_timeout",
                    "Funding query timed out",
                )
                .await?;
                result.exchange = Some(ExchangeResult::Funding(
                    rows.into_iter()
                        .map(|r| FundingPayment {
                            ts_ms: r.ts_ms,
                            amount: r.amount,
                            position_size: r.position_size,
                            funding_rate: r.funding_rate,
                        })
                        .collect(),
                ));
            }
        }
        Ok(())
    }

    fn resolve_reduce_only_position_id(&self, order: &OrderAny) -> Option<PositionId> {
        if !order.is_reduce_only() {
            return None;
        }
        let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
        self.cache
            .borrow()
            .positions_open(None, Some(&order.instrument_id()), None, None, None)
            .into_iter()
            .find(|p| {
                p.strategy_id == manual_sid
                    && !p.quantity.is_zero()
                    && order.would_reduce_only(p.side, p.quantity)
            })
            .map(|p| p.id)
    }

    pub(crate) fn submit_via_manual_desk(
        &self,
        order: OrderAny,
        params: Option<Params>,
    ) -> Result<oneshot::Receiver<ManualOrderAck>, CommandError> {
        let pos_id = self.resolve_reduce_only_position_id(&order);
        with_manual_desk(|desk| {
            desk.submit_manual_order(order, pos_id, None, params)
                .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
        })
    }

    fn submit_list_via_manual_desk(
        &self,
        orders: Vec<OrderAny>,
        params: Option<Params>,
    ) -> Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>, CommandError> {
        let pos_id = orders
            .first()
            .and_then(|o| self.resolve_reduce_only_position_id(o));
        with_manual_desk(|desk| {
            desk.submit_manual_order_list(orders, pos_id, None, params)
                .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
        })
    }

    fn find_cached_order(
        &self,
        id: &str,
        expected_instrument: Option<InstrumentId>,
    ) -> Result<OrderAny, CommandError> {
        let cache = self.cache.borrow();
        let order = cache
            .order(&ClientOrderId::from(id))
            .map(|o| (*o).clone())
            .or_else(|| {
                let vid = VenueOrderId::from(id);
                cache
                    .orders_open(None, None, None, None, None)
                    .into_iter()
                    .find(|o| o.venue_order_id() == Some(vid))
                    .map(|o| (*o).clone())
            })
            .ok_or_else(|| CommandError::new("order_not_found", format!("Order {id} not found")))?;
        if let Some(exp) = expected_instrument
            && order.instrument_id() != exp
        {
            return Err(CommandError::new(
                "instrument_mismatch",
                format!("Order {id} belongs to {}, not {exp}", order.instrument_id()),
            ));
        }
        Ok(order)
    }

    async fn cancel_order_by_id(
        &self,
        id: &str,
        expected_instrument: Option<InstrumentId>,
    ) -> Result<ManualActionAck, CommandError> {
        let order = self.find_cached_order(id, expected_instrument)?;
        let (cid, command_id, now) = (
            order.client_order_id(),
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
        );
        let (tx, rx) = oneshot::channel();
        let (tx, cache) = (RefCell::new(Some(tx)), Rc::clone(&self.cache));
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            if event.client_order_id() != cid {
                return;
            }
            let ack = match event {
                OrderEventAny::Canceled(_) => ManualActionAck::Confirmed,
                OrderEventAny::CancelRejected(e)
                    if e.causation_id.is_none_or(|c| c == command_id) =>
                {
                    ManualActionAck::Rejected(e.reason.to_string())
                }
                OrderEventAny::CancelDenied(e)
                    if e.causation_id.is_none_or(|c| c == command_id) =>
                {
                    ManualActionAck::Rejected(e.reason.to_string())
                }
                OrderEventAny::Expired(_)
                | OrderEventAny::Filled(_)
                | OrderEventAny::Rejected(_)
                | OrderEventAny::Denied(_)
                    if cache.borrow().order(&cid).is_some_and(|o| o.is_closed()) =>
                {
                    ManualActionAck::Rejected("Order closed before cancel confirmation".to_string())
                }
                _ => return,
            };
            if let Some(tx) = tx.borrow_mut().take() {
                let _ = tx.send(ack);
            }
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
        let _sub = OrderEventSubscription(handler);
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::CancelOrder(CancelOrder::new(
                self.trader_id,
                None,
                order.strategy_id(),
                order.instrument_id(),
                cid,
                order.venue_order_id(),
                command_id,
                now,
                None,
                None,
            )),
        );
        timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("cancel_timeout", "Cancel request timed out"))?
            .map_err(|_| CommandError::new("cancel_timeout", "Cancel channel closed"))
    }

    async fn cancel_all(&self, instrument_id: Option<InstrumentId>) -> CancelBatchResult {
        let (mut pending, mut receivers, now) = (
            HashMap::new(),
            Vec::new(),
            get_atomic_clock_realtime().get_time_ns(),
        );
        let mut by_inst: HashMap<InstrumentId, Vec<CancelOrder>> = HashMap::new();
        for order in self.cache.borrow().orders_open(
            None,
            instrument_id.as_ref(),
            None,
            Some(&self.account_id),
            None,
        ) {
            let (cid, command_id, (tx, rx)) =
                (order.client_order_id(), UUID4::new(), oneshot::channel());
            pending.insert(cid, (command_id, tx));
            receivers.push((cid, rx));
            by_inst
                .entry(order.instrument_id())
                .or_default()
                .push(CancelOrder::new(
                    self.trader_id,
                    None,
                    order.strategy_id(),
                    order.instrument_id(),
                    cid,
                    order.venue_order_id(),
                    command_id,
                    now,
                    None,
                    None,
                ));
        }
        let (pending, cache) = (RefCell::new(pending), Rc::clone(&self.cache));
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            let cid = event.client_order_id();
            let mut pending = pending.borrow_mut();
            let Some((command_id, _)) = pending.get(&cid) else {
                return;
            };
            let command_id = *command_id;
            let outcome = match event {
                OrderEventAny::CancelRejected(e) if e.causation_id == Some(command_id) => {
                    (CancelBatchStatus::Rejected, Some(e.reason.to_string()))
                }
                OrderEventAny::CancelDenied(e) if e.causation_id == Some(command_id) => {
                    (CancelBatchStatus::NotSent, Some(e.reason.to_string()))
                }
                OrderEventAny::Canceled(_)
                | OrderEventAny::Expired(_)
                | OrderEventAny::Filled(_)
                | OrderEventAny::Rejected(_)
                | OrderEventAny::Denied(_)
                | OrderEventAny::FillVoided(_) => {
                    let cache = cache.borrow();
                    let Some(order) = cache
                        .order(&cid)
                        .filter(|o| o.last_event() == event && o.is_closed())
                    else {
                        return;
                    };
                    match event {
                        OrderEventAny::Canceled(c)
                            if order.status() == OrderStatus::Canceled
                                && c.causation_id.is_none_or(|id| id == command_id) =>
                        {
                            (CancelBatchStatus::Canceled, None)
                        }
                        _ if order.status() == OrderStatus::Canceled => return,
                        _ => (
                            CancelBatchStatus::Rejected,
                            Some(event.message().as_deref().map_or_else(
                                || {
                                    format!(
                                        "Order {} before cancellation was confirmed",
                                        order.status().as_ref().to_ascii_lowercase()
                                    )
                                },
                                ToString::to_string,
                            )),
                        ),
                    }
                }
                _ => return,
            };
            if let Some((_, tx)) = pending.remove(&cid) {
                let _ = tx.send(outcome);
            }
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
        let _sub = OrderEventSubscription(handler);
        let (deadline, manual_sid) = (
            Instant::now() + CANCEL_BATCH_CONFIRM_TIMEOUT,
            StrategyId::from(MANUAL_DESK_STRATEGY_ID),
        );
        for (inst_id, cancels) in by_inst {
            for chunk in cancels.chunks(MAX_NATIVE_CANCEL_ORDERS) {
                msgbus::send_trading_command(
                    MessagingSwitchboard::exec_engine_queue_execute(),
                    TradingCommand::CancelOrders(BatchCancelOrders::new(
                        self.trader_id,
                        None,
                        manual_sid,
                        inst_id,
                        chunk.to_vec(),
                        UUID4::new(),
                        now,
                        None,
                        None,
                    )),
                );
            }
        }
        const MAX_CANCEL_BATCH_ITEMS: usize = 100;
        let mut res = CancelBatchResult {
            canceled: 0,
            rejected: 0,
            unknown: 0,
            not_sent: 0,
            omitted: 0,
            items: Vec::with_capacity(receivers.len().min(MAX_CANCEL_BATCH_ITEMS)),
        };
        for (cid, rx) in receivers {
            let (status, message) = timeout_at(deadline, rx)
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_else(|| {
                    (
                        CancelBatchStatus::Unknown,
                        Some("Cancel confirmation timed out".to_owned()),
                    )
                });
            match status {
                CancelBatchStatus::Canceled => res.canceled += 1,
                CancelBatchStatus::Rejected => res.rejected += 1,
                CancelBatchStatus::Unknown => res.unknown += 1,
                CancelBatchStatus::NotSent => res.not_sent += 1,
            }
            if res.items.len() < MAX_CANCEL_BATCH_ITEMS {
                res.items.push(CancelBatchItem {
                    order_id: cid.to_string(),
                    status,
                    message,
                });
            } else {
                res.omitted += 1;
            }
        }
        res
    }

    async fn amend_order_by_id(
        &self,
        id: &str,
        price: Option<Decimal>,
        amount: Option<Amount>,
        expected_instrument: Option<InstrumentId>,
    ) -> Result<AmendResult, CommandError> {
        if price.is_none() && amount.is_none() {
            return Err(CommandError::new(
                "invalid_input",
                "Amend requires --price and/or --amount",
            ));
        }
        let order = self.find_cached_order(id, expected_instrument)?;
        let instrument = self
            .cache
            .borrow()
            .instrument(&order.instrument_id())
            .cloned()
            .ok_or_else(|| CommandError::new("unknown_instrument", "Instrument not in cache"))?;
        let quote = self.query_quote(&instrument).await.ok();
        // A fill or earlier amendment can arrive while the quote is fetched.
        let order = self.find_cached_order(id, Some(instrument.id()))?;
        let new_price = price
            .map(|d| {
                instrument
                    .try_make_price_from_decimal(d)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))
            })
            .transpose()?;
        let ref_px = new_price
            .or_else(|| order.price())
            .or_else(|| order.trigger_price())
            .map(|p| p.as_decimal());
        let new_rem = amount
            .map(|amt| match amt {
                Amount::Base(d) => Ok(d),
                Amount::QuoteUsd(usd) => ref_px
                    .filter(|p| *p > Decimal::ZERO)
                    .map(|px| usd / px)
                    .ok_or_else(|| {
                        CommandError::new(
                            "invalid_input",
                            "Cannot convert USD amount without a positive order price",
                        )
                    }),
                Amount::Percent(_) => Err(CommandError::new(
                    "invalid_input",
                    "Percentage amounts are not supported for amend; specify base or USD",
                )),
            })
            .transpose()?;
        let remaining = new_rem
            .map(|d| {
                instrument
                    .try_make_qty_from_decimal(d, Some(true))
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))
            })
            .transpose()?;
        let plan = OrderPlanner::resolve_amendment(&order, new_price, remaining)?;
        let amend_cid = order.client_order_id();
        let book = self.order_book_freshness(instrument.id(), quote);
        self.risk_gate.admit_amend(
            &amend_cid,
            plan.price,
            Some(plan.remaining.as_decimal()),
            Some(&book),
        )?;
        let (command_id, now) = (UUID4::new(), get_atomic_clock_realtime().get_time_ns());
        let (tx, rx) = oneshot::channel();
        self.risk_gate.bind_amend(&amend_cid, command_id);
        let tx = RefCell::new(Some(tx));
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            if event.client_order_id() != amend_cid {
                return;
            }
            let ack = match event {
                OrderEventAny::Updated(e) if e.causation_id.is_none_or(|id| id == command_id) => {
                    ManualActionAck::Confirmed
                }
                OrderEventAny::ModifyRejected(e)
                    if e.causation_id.is_none_or(|c| c == command_id) =>
                {
                    ManualActionAck::Rejected(e.reason.to_string())
                }
                OrderEventAny::ModifyDenied(e)
                    if e.causation_id.is_none_or(|c| c == command_id) =>
                {
                    ManualActionAck::Rejected(e.reason.to_string())
                }
                _ => return,
            };
            if let Some(tx) = tx.borrow_mut().take() {
                let _ = tx.send(ack);
            }
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
        let _sub = OrderEventSubscription(handler);
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::ModifyOrder(ModifyOrder::new(
                self.trader_id,
                None,
                order.strategy_id(),
                order.instrument_id(),
                amend_cid,
                order.venue_order_id(),
                Some(plan.total),
                plan.price,
                None,
                command_id,
                now,
                None,
                None,
            )),
        );
        match timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("amend_timeout", "Amend timed out"))?
            .map_err(|_| CommandError::new("amend_timeout", "Amend channel closed"))?
        {
            ManualActionAck::Confirmed => {
                let updated = self.cache.borrow().order(&amend_cid).map(|o| (*o).clone());
                let venue_id = updated
                    .as_ref()
                    .and_then(Order::venue_order_id)
                    .or_else(|| order.venue_order_id());
                let eff_px = updated
                    .as_ref()
                    .and_then(|o| o.price().or_else(|| o.trigger_price()))
                    .or(new_price)
                    .or_else(|| order.price())
                    .or_else(|| order.trigger_price())
                    .unwrap_or_else(|| Price::zero(instrument.price_precision()));
                Ok(AmendResult {
                    order_id: venue_id.map_or_else(|| amend_cid.to_string(), |v| v.to_string()),
                    cloid: amend_cid.to_string(),
                    limit_price: eff_px,
                    quantity: remaining.map(|_| plan.total),
                })
            }
            ManualActionAck::Rejected(reason) => Err(CommandError::new("amend_rejected", reason)),
        }
    }

    async fn close_targets(
        &self,
        instrument: Option<&InstrumentAny>,
    ) -> Result<Vec<(InstrumentAny, OrderSide, Decimal)>, CommandError> {
        let positions = if self.live_execution_enabled {
            self.query_venue_positions(instrument)
                .await?
                .into_iter()
                .map(|d| d.position)
                .collect()
        } else {
            self.query_positions_from_cache(instrument.map(Instrument::id))
        };
        let cache = self.cache.borrow();
        positions
            .into_iter()
            .filter(|p| !p.quantity.is_zero())
            .map(|p| {
                let inst = cache.instrument(&p.instrument_id).ok_or_else(|| {
                    CommandError::new(
                        "unknown_instrument",
                        format!("No instrument for position {}", p.instrument_id),
                    )
                })?;
                let side = match p.position_side {
                    PositionSide::Short => OrderSide::Sell,
                    PositionSide::Long => OrderSide::Buy,
                    _ => {
                        return Err(CommandError::new(
                            "invalid_snapshot",
                            format!("Invalid position side for {}", p.instrument_id),
                        ));
                    }
                };
                Ok((inst.clone(), side, p.quantity.as_decimal().abs()))
            })
            .collect()
    }

    async fn close_receipt_until(
        &self,
        ack: ManualOrderAck,
        deadline: Option<Instant>,
        cancel: &mut Option<watch::Receiver<bool>>,
    ) -> Result<OrderStatusReport, CommandError> {
        let (cid, report) = match ack {
            ManualOrderAck::Accepted {
                client_order_id,
                report,
                ..
            }
            | ManualOrderAck::Filled {
                client_order_id,
                report,
                ..
            }
            | ManualOrderAck::Canceled {
                client_order_id,
                report,
                ..
            } => (client_order_id, report),
            ManualOrderAck::Denied { reason, .. } => return Err(denial_reason_to_cmd(&reason)),
            ManualOrderAck::Rejected { reason, .. } => {
                return Err(CommandError::new("order_rejected", reason));
            }
        };
        let current = || {
            self.cache
                .borrow()
                .order(&cid)
                .and_then(|o| super::order_to_status_report(&o, self.account_id))
        };
        if let Some(done) = &report
            && (done.order_status.is_closed() || !self.live_execution_enabled)
        {
            return Ok(done.clone());
        }
        if self.live_execution_enabled {
            if let Some(done) = current().filter(|r| r.order_status.is_closed()) {
                return Ok(done);
            }
            let wait_until = deadline.map_or_else(
                || Instant::now() + self.close_receipt_wait,
                |d| d.min(Instant::now() + self.close_receipt_wait),
            );
            if !is_cancelled(cancel) && wait_until > Instant::now() {
                let (tx, rx) = oneshot::channel();
                let (tx, cache) = (RefCell::new(Some(tx)), Rc::clone(&self.cache));
                let handler = TypedHandler::from(move |event: &OrderEventAny| {
                    if event.client_order_id() == cid
                        && cache.borrow().order(&cid).is_some_and(|o| o.is_closed())
                        && let Some(tx) = tx.borrow_mut().take()
                    {
                        let _ = tx.send(());
                    }
                });
                msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
                let _sub = OrderEventSubscription(handler);
                tokio::select! { biased; () = wait_cancelled(cancel) => {} _ = timeout_at(wait_until, rx) => {} }
            }
        }
        current().or(report).ok_or_else(|| {
            CommandError::new(
                "order_outcome_unknown",
                format!("Missing close order report for {cid}"),
            )
        })
    }

    async fn close_all_positions(
        &self,
        instrument: Option<&InstrumentAny>,
        mut cancel: Option<watch::Receiver<bool>>,
    ) -> Result<CloseBatchResult, CommandError> {
        let deadline = Instant::now() + self.close_batch_budget;
        if is_cancelled(&cancel) {
            return Err(close_disconnected_error());
        }
        if Instant::now() >= deadline {
            return Err(CommandError::new(
                "close_deadline_exceeded",
                "Close batch deadline expired before querying venue positions; no close orders were submitted",
            ));
        }
        let open_positions = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel) => return Err(close_disconnected_error()),
            targets = timeout_at(deadline, self.close_targets(instrument)) => match targets {
                Ok(Ok(positions)) => positions,
                Ok(Err(err)) => return Err(err),
                Err(_) => return Err(CommandError::new("close_deadline_exceeded", "Close batch deadline expired while querying venue positions; no close orders were submitted")),
            },
        };

        let mut items = Vec::with_capacity(open_positions.len());
        let mut targets = open_positions.into_iter();
        while let Some((inst, pos_side, size)) = targets.next() {
            if let Some(reason) = close_stop_reason(&cancel, deadline) {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, reason);
                break;
            }
            let cached = self.cache.borrow().quote(&inst.id()).copied();
            let quote = match cached {
                Some(q) => Some(q),
                None => {
                    let fetched = tokio::select! {
                        biased;
                        () = wait_cancelled(&mut cancel) => Err(close_disconnected_error()),
                        res = timeout_at(deadline, self.query_quote(&inst)) => match res {
                            Ok(Ok(q)) => Ok(Some(q)),
                            Ok(Err(_)) => Ok(None),
                            Err(_) => Err(close_deadline_error()),
                        },
                    };
                    match fetched {
                        Ok(q) => q,
                        Err(stop) => {
                            mark_unsubmitted(&mut items, Some(inst.id()), targets, stop);
                            break;
                        }
                    }
                }
            };
            if let Some(reason) = close_stop_reason(&cancel, deadline) {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, reason);
                break;
            }
            let close_cmd = Command::Close {
                amount: None,
                symbol: Some(inst.id().to_string()),
                all: false,
                ttl_ms: None,
            };
            let plan_ctx = PlanContext {
                trader_id: self.trader_id,
                strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                instrument: &inst,
                quote,
                mark_price: None,
                available_quote_balance: None,
                open_position_qty: Some((pos_side, size)),
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            };
            match OrderPlanner::plan_command(&close_cmd, &plan_ctx) {
                Ok(PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                }) => {
                    if let Err(err) = self.risk_gate.admit_with_price_guard(&risk, &[], None, 1) {
                        items.push(CloseBatchItem {
                            instrument: inst.id(),
                            outcome: CloseBatchOutcome::Failed(err),
                        });
                        continue;
                    }
                    if let Some(reason) = close_stop_reason(&cancel, deadline) {
                        release_risk_orders(&self.risk_gate, &risk);
                        mark_unsubmitted(&mut items, Some(inst.id()), targets, reason);
                        break;
                    }
                    let (cid, mut stop_reason) = (order.client_order_id(), None);
                    let outcome = match self.submit_via_manual_desk(order, params) {
                        Ok(rx) => {
                            let ack_deadline = deadline.min(Instant::now() + ORDER_ACK_TIMEOUT);
                            tokio::select! {
                                biased;
                                () = wait_cancelled(&mut cancel) => {
                                    stop_reason = Some(close_disconnected_error());
                                    close_unknown(cid, "was submitted before client disconnected")
                                }
                                ack_res = timeout_at(ack_deadline, rx) => {
                                    let out = match ack_res {
                                        Ok(Ok(ack)) => match self.close_receipt_until(ack, Some(deadline), &mut cancel).await {
                                            Ok(r) => CloseBatchOutcome::Submitted(r),
                                            Err(e) if e.code == "order_outcome_unknown" => CloseBatchOutcome::Unknown(e),
                                            Err(e) => CloseBatchOutcome::Failed(e),
                                        },
                                        Ok(Err(_)) => close_unknown(cid, "acknowledgment channel closed"),
                                        Err(_) => close_unknown(cid, "timed out awaiting confirmation"),
                                    };
                                    stop_reason = close_stop_reason(&cancel, deadline);
                                    out
                                }
                            }
                        }
                        Err(e) => {
                            release_risk_orders(&self.risk_gate, &risk);
                            CloseBatchOutcome::Failed(e)
                        }
                    };
                    items.push(CloseBatchItem {
                        instrument: inst.id(),
                        outcome,
                    });
                    if let Some(reason) = stop_reason {
                        mark_unsubmitted(&mut items, None, targets, reason);
                        break;
                    }
                }
                Ok(_) => items.push(CloseBatchItem {
                    instrument: inst.id(),
                    outcome: CloseBatchOutcome::Failed(CommandError::new(
                        "internal",
                        "Unexpected close plan shape",
                    )),
                }),
                Err(e) => items.push(CloseBatchItem {
                    instrument: inst.id(),
                    outcome: CloseBatchOutcome::Failed(e),
                }),
            }
        }
        Ok(CloseBatchResult::from_items(items))
    }
}

fn close_unknown(cid: ClientOrderId, detail: &str) -> CloseBatchOutcome {
    CloseBatchOutcome::Unknown(CommandError::new(
        "order_outcome_unknown",
        format!("Close order {cid} {detail}; verify with 'query order {cid}'"),
    ))
}
fn is_cancelled(cancel: &Option<watch::Receiver<bool>>) -> bool {
    cancel.as_ref().is_some_and(|rx| *rx.borrow())
}
fn close_stop_reason(
    cancel: &Option<watch::Receiver<bool>>,
    deadline: Instant,
) -> Option<CommandError> {
    if is_cancelled(cancel) {
        Some(close_disconnected_error())
    } else if Instant::now() >= deadline {
        Some(close_deadline_error())
    } else {
        None
    }
}
async fn wait_cancelled(cancel: &mut Option<watch::Receiver<bool>>) {
    let Some(rx) = cancel.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    while !*rx.borrow() && rx.changed().await.is_ok() {}
}
fn close_deadline_error() -> CommandError {
    CommandError::new(
        CLOSE_UNSUBMITTED_DEADLINE_CODE,
        "Close batch deadline reached before submission; order was not submitted",
    )
}
fn close_disconnected_error() -> CommandError {
    CommandError::new(
        CLOSE_UNSUBMITTED_DISCONNECTED_CODE,
        "Client disconnected before submission; order was not submitted",
    )
}
fn mark_unsubmitted(
    items: &mut Vec<CloseBatchItem>,
    first: Option<InstrumentId>,
    rest: impl Iterator<Item = (InstrumentAny, OrderSide, Decimal)>,
    reason: CommandError,
) {
    for inst_id in first.into_iter().chain(rest.map(|(i, _, _)| i.id())) {
        items.push(CloseBatchItem {
            instrument: inst_id,
            outcome: CloseBatchOutcome::unsubmitted(reason.clone()),
        });
    }
}
