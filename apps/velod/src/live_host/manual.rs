use std::{cell::RefCell, collections::HashMap, rc::Rc};

use futures_util::future::join_all;
use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    messages::execution::{BatchCancelOrders, CancelOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedHandler},
};
use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    enums::{OrderSide, OrderStatus, PositionSide},
    events::OrderEventAny,
    identifiers::{ClientOrderId, InstrumentId, StrategyId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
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
        CANCEL_BATCH_CONFIRM_TIMEOUT, CLOSE_UNSUBMITTED_DEADLINE_CODE,
        CLOSE_UNSUBMITTED_DISCONNECTED_CODE, CancelBatchItem, CancelBatchResult, CancelBatchStatus,
        CancelResult, CloseBatchItem, CloseBatchOutcome, CloseBatchResult, CommandError,
        CommandResult, ExchangeResult, FundingPayment, InstrumentInfo, InstrumentPage,
        MarginSettings, MarginSettingsChange,
    },
};
use velo_engine_core::risk_gate::RiskLimitUpdate;

use crate::{
    manual_desk::{MANUAL_DESK_STRATEGY_ID, ManualActionAck, ManualOrderAck, VeloManualDesk},
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
};

use super::{
    LiveNodeContext, MAX_NATIVE_CANCEL_ORDERS, ORDER_ACK_TIMEOUT, ORDER_EVENT_PATTERN,
    OrderEventSubscription, VENUE_QUERY_TIMEOUT, ack_to_exchange_result, amendment_total_quantity,
    denial_reason_to_cmd, instrument_to_info, venue_err_to_cmd,
};

pub(crate) struct SizingInputs {
    pub balance: Option<Decimal>,
    pub position: Option<(OrderSide, Decimal)>,
    pub position_id: Option<nautilus_model::identifiers::PositionId>,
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
                .and_then(|acc| acc.balance_free(Some(currency)))
                .map(|m| m.as_decimal())
        };
        let local = self
            .cache
            .borrow()
            .positions_open(None, Some(&instrument.id()), strategy.as_ref(), None, None)
            .into_iter()
            .find(|p| !p.quantity.is_zero())
            .map(|p| {
                let side = if p.side == PositionSide::Short {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                ((side, p.quantity.as_decimal().abs()), p.id)
            });
        let mut position = local.map(|(qty, _)| qty);
        if self.live_execution_enabled && refresh_position {
            let actual = self
                .close_targets(Some(instrument))
                .await?
                .into_iter()
                .next()
                .map(|(_, side, qty)| (side, qty));
            position = if strategy.is_some() {
                position
                    .zip(actual)
                    .and_then(|((side, owned), (net_side, net))| {
                        (side == net_side).then_some((side, owned.min(net)))
                    })
            } else {
                actual
            };
        }
        Ok(SizingInputs {
            balance,
            position,
            position_id: local.map(|(_, id)| id),
        })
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
                if !clear
                    && let Some(sym) = symbol.as_deref()
                {
                    let inst = self.resolve_instrument(sym)?;
                    result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
                }
                return Ok(result);
            }
            Command::Halt => {
                let status = self.set_risk_paused_async(true).await?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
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
                let status = self.set_risk_paused_async(false).await?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            Command::Nuke { force, symbol } => {
                let scope = symbol
                    .as_deref()
                    .map(|q| self.resolve_instrument(q).map(|i| i.id()))
                    .transpose()?;
                let report = crate::nuke_manager::execute_kill_switch(self, scope, *force).await?;
                result.exchange = Some(ExchangeResult::Nuke(report));
                return Ok(result);
            }
            Command::Risk { cmd } => {
                let status = self.execute_risk_cmd(cmd).await?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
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

        // All mutating trading commands require LiveNode::Running.
        self.require_running()?;

        match command {
            Command::Cancel { order_id, .. } => {
                self.risk_gate.admit_cancel(1)?;
                match self.cancel_order_by_id(order_id.as_str()).await? {
                    ManualActionAck::Confirmed => {
                        result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                            order_id: order_id.clone(),
                        }));
                    }
                    ManualActionAck::Rejected(reason) => {
                        return Err(CommandError::new("cancel_rejected", reason));
                    }
                }
                return Ok(result);
            }
            Command::CancelAll { symbol } => {
                let inst_id = symbol
                    .as_deref()
                    .or(instrument_query)
                    .map(|q| self.resolve_instrument(q).map(|i| i.id()))
                    .transpose()?;
                let open_count = self
                    .cache
                    .borrow()
                    .orders_open(None, inst_id.as_ref(), None, Some(&self.account_id), None)
                    .len();
                if open_count > 0 {
                    self.risk_gate.admit_cancel(open_count)?;
                }
                let summary = self.cancel_all(inst_id, None).await;
                result.exchange = Some(ExchangeResult::CancelBatch(summary));
                return Ok(result);
            }
            Command::Amend {
                order_id,
                price,
                amount,
                ..
            } => {
                let amend = self
                    .amend_order_by_id(order_id.as_str(), *price, *amount)
                    .await?;
                result.exchange = Some(ExchangeResult::Amend(amend));
                return Ok(result);
            }
            Command::Leverage {
                leverage,
                mode,
                symbol,
            } => {
                let inst = self
                    .resolve_instrument(symbol.as_deref().or(instrument_query).unwrap_or("BTC"))?;
                let adapter = self.require_adapter()?;
                let lev = std::num::NonZeroU32::new(*leverage).ok_or_else(|| {
                    CommandError::new("invalid_leverage", "Leverage must be positive")
                })?;
                let cross = !matches!(mode, Some(MarginMode::Isolated));
                adapter
                    .set_leverage(&inst, lev, cross)
                    .await
                    .map_err(venue_err_to_cmd)?;
                result.exchange =
                    Some(ExchangeResult::MarginSettingsChange(MarginSettingsChange {
                        requested: MarginSettings {
                            leverage: *leverage,
                            mode: mode.unwrap_or(MarginMode::Cross),
                        },
                        observed: None,
                    }));
                return Ok(result);
            }
            Command::Close {
                all: true, symbol, ..
            } => {
                let inst = symbol
                    .as_deref()
                    .map(|q| self.resolve_instrument(q))
                    .transpose()?;
                let batch = self.close_all_positions(inst.as_ref(), cancel).await?;
                result.exchange = Some(ExchangeResult::CloseBatch(batch));
                return Ok(result);
            }
            _ => {}
        }

        // Standard order submission via OrderPlanner -> RiskAdmissionGate -> VeloManualDesk.
        let canonical = command.clone().canonicalize();
        let effective_sym = canonical
            .explicit_symbol()
            .or(instrument_query)
            .unwrap_or("BTC");
        let inst = self.resolve_instrument(effective_sym)?;
        if self.paper_manual_quotes {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new("internal", "VeloManualDesk strategy is not registered")
            })?;
            desk.pin_paper_quotes(inst.id());
        }
        let live_close =
            self.live_execution_enabled && matches!(canonical, Command::Close { .. });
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
            } => (
                matches!(amount, Some(Amount::Percent(_))),
                *reduce_only || amount.is_none(),
            ),
            Command::Close { amount, .. } => (matches!(amount, Some(Amount::Percent(_))), true),
            _ => (false, false),
        };
        let needs_position = live_close
            || (self.live_execution_enabled
                && (matches!(canonical, Command::Stop { amount: None, .. })
                    || (percent && reduce_only)));

        let quote = if live_close {
            let cached_quote = { self.cache.borrow().quote(&inst.id()).copied() };
            match cached_quote {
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

        let planned = OrderPlanner::plan_command(&canonical, &plan_ctx)?;
        match planned {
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
                    for r in &risk {
                        self.risk_gate.release(&r.client_order_id);
                    }
                    return Err(close_disconnected_error());
                }
                let cid = order.client_order_id();
                let rx = match self.submit_via_manual_desk(order, params) {
                    Ok(rx) => rx,
                    Err(err) => {
                        for r in &risk {
                            self.risk_gate.release(&r.client_order_id);
                        }
                        return Err(err);
                    }
                };
                let ack = timeout(ORDER_ACK_TIMEOUT, rx)
                    .await
                    .map_err(|_| {
                        CommandError::new(
                            "order_outcome_unknown",
                            format!("Order submission timed out waiting for acknowledgment (client_order_id={cid})"),
                        )
                    })?
                    .map_err(|_| {
                        CommandError::new(
                            "order_outcome_unknown",
                            format!("Order acknowledgment channel closed (client_order_id={cid})"),
                        )
                    })?;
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
                let receivers = match self.submit_list_via_manual_desk(orders, params) {
                    Ok(rxs) => rxs,
                    Err(err) => {
                        for r in &risk {
                            self.risk_gate.release(&r.client_order_id);
                        }
                        return Err(err);
                    }
                };
                let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
                let acks = join_all(
                    receivers
                        .into_iter()
                        .map(|(_, rx)| async move { timeout_at(deadline, rx).await }),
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
                        ManualOrderAck::Accepted { report: Some(r), .. }
                        | ManualOrderAck::Filled { report: Some(r), .. }
                        | ManualOrderAck::Canceled { report: Some(r), .. } => reports.push(r),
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

    async fn execute_risk_cmd(
        &self,
        cmd: &RiskCmd,
    ) -> Result<velo_command::protocol::RiskStatus, CommandError> {
        match cmd {
            RiskCmd::Status => Ok(self.risk_gate.status()),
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
                let gate = self.risk_gate.clone();
                let strategy_clone = strategy.clone();
                let strat_paused = *strategy_paused;
                let status = tokio::task::spawn_blocking(move || {
                    let mut last = None;
                    if !update.is_empty() {
                        last = Some(gate.configure(update, None)?);
                    }
                    if let (Some(sid), Some(paused)) = (strategy_clone, strat_paused) {
                        last = Some(gate.set_strategy_paused(&sid, paused)?);
                    }
                    Ok::<_, CommandError>(last.unwrap_or_else(|| gate.status()))
                })
                .await
                .map_err(|e| CommandError::new("risk_unavailable", format!("risk update task failed: {e}")))??;
                self.risk_gate.sync_to_risk_engine(&self.risk_engine);
                Ok(status)
            }
            RiskCmd::Clear { strategy } => {
                let gate = self.risk_gate.clone();
                let strategy_clone = strategy.clone();
                let status = tokio::task::spawn_blocking(move || match strategy_clone {
                    Some(sid) => gate.clear_strategy_limits(&sid),
                    None => gate.clear_limits(None),
                })
                .await
                .map_err(|e| CommandError::new("risk_unavailable", format!("risk clear task failed: {e}")))??;
                self.risk_gate.sync_to_risk_engine(&self.risk_engine);
                Ok(status)
            }
        }
    }

    async fn execute_query_target(
        &self,
        target: &QueryTarget,
        instrument_query: Option<&str>,
        result: &mut CommandResult,
    ) -> Result<(), CommandError> {
        let effective_inst = target.symbol().or(instrument_query);
        match target {
            QueryTarget::Instrument { .. } => {
                let q = effective_inst.ok_or_else(|| {
                    CommandError::new(
                        "instrument_required",
                        "Select an instrument first with `use <symbol>` or pass `--symbol`.",
                    )
                })?;
                let inst = self.resolve_instrument(q)?;
                result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
            }
            QueryTarget::Instruments { page } => {
                let all: Vec<InstrumentInfo> = {
                    let cache = self.cache.borrow();
                    let mut items: Vec<InstrumentInfo> = cache
                        .instruments(&self.primary_venue, None)
                        .into_iter()
                        .map(instrument_to_info)
                        .collect();
                    items.sort_by(|a, b| a.symbol.cmp(&b.symbol));
                    items
                };
                let per_page = 50_u32;
                let total = all.len();
                let pages = (total.div_ceil(per_page as usize)).max(1) as u32;
                let requested = (*page).clamp(1, pages);
                let start = ((requested - 1) * per_page) as usize;
                let slice = all.into_iter().skip(start).take(per_page as usize).collect();
                result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                    page: requested,
                    page_size: per_page,
                    total: total as u32,
                    instruments: slice,
                }));
            }
            QueryTarget::Status => {
                result.exchange = Some(ExchangeResult::RecoveryStatus(self.recovery_status()));
            }
            QueryTarget::Risk => {
                result.exchange = Some(ExchangeResult::RiskStatus(self.risk_gate.status()));
            }
            QueryTarget::Quote { .. } => {
                let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                result.quote = Some(self.query_quote(&inst).await?);
            }
            QueryTarget::Book { depth, .. } => {
                let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                result.exchange = Some(ExchangeResult::Book(
                    self.query_book_from_cache(&inst, *depth)?,
                ));
            }
            QueryTarget::Balance => {
                result.exchange = Some(ExchangeResult::Account(self.query_account().await?));
            }
            QueryTarget::Positions { .. } => {
                let inst = effective_inst
                    .map(|q| self.resolve_instrument(q))
                    .transpose()?;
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
                let inst = effective_inst
                    .map(|q| self.resolve_instrument(q))
                    .transpose()?;
                result.exchange = Some(ExchangeResult::Orders(
                    self.query_open_orders_from_cache(inst.as_ref().map(Instrument::id)),
                ));
            }
            QueryTarget::Order { order_id } => {
                let scope = effective_inst
                    .map(|q| self.resolve_instrument(q))
                    .transpose()?
                    .map(|i| i.id());
                result.exchange = Some(ExchangeResult::OrderStatus(
                    self.query_order_status(order_id, scope).await?,
                ));
            }
            QueryTarget::Fills { .. } => {
                let inst = effective_inst
                    .map(|q| self.resolve_instrument(q))
                    .transpose()?;
                result.exchange = Some(ExchangeResult::Fills(
                    self.query_fills(inst.as_ref().map(Instrument::id), None, None)
                        .await?,
                ));
            }
            QueryTarget::Leverage { .. } => {
                let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                let adapter = self.require_adapter()?;
                let data = timeout(VENUE_QUERY_TIMEOUT, adapter.query_active_asset_data(&inst))
                    .await
                    .map_err(|_| {
                        CommandError::new("exchange_query_timeout", "Leverage query timed out")
                    })?
                    .map_err(venue_err_to_cmd)?;
                result.exchange = Some(ExchangeResult::MarginSettings(MarginSettings {
                    leverage: data.leverage,
                    mode: match data.mode {
                        velo_venues::VenueMarginMode::Cross => MarginMode::Cross,
                        velo_venues::VenueMarginMode::Isolated => MarginMode::Isolated,
                    },
                }));
            }
            QueryTarget::Funding { .. } => {
                let inst = effective_inst
                    .map(|q| self.resolve_instrument(q))
                    .transpose()?;
                let adapter = self.require_adapter()?;
                let rows = timeout(
                    VENUE_QUERY_TIMEOUT,
                    adapter.query_funding_history(inst.as_ref(), None, None),
                )
                .await
                .map_err(|_| CommandError::new("exchange_query_timeout", "Funding query timed out"))?
                .map_err(venue_err_to_cmd)?;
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

    fn resolve_reduce_only_position_id(
        &self,
        order: &OrderAny,
    ) -> Option<nautilus_model::identifiers::PositionId> {
        if !order.is_reduce_only() {
            return None;
        }
        let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
        let cache = self.cache.borrow();
        cache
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
        let position_id = self.resolve_reduce_only_position_id(&order);
        let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
        let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
            CommandError::new("internal", "VeloManualDesk strategy is not registered")
        })?;
        desk.submit_manual_order(order, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
    }

    fn submit_list_via_manual_desk(
        &self,
        orders: Vec<OrderAny>,
        params: Option<Params>,
    ) -> Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>, CommandError> {
        let position_id = orders
            .first()
            .and_then(|o| self.resolve_reduce_only_position_id(o));
        let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
        let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
            CommandError::new("internal", "VeloManualDesk strategy is not registered")
        })?;
        desk.submit_manual_order_list(orders, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
    }

    async fn cancel_order_by_id(&self, id: &str) -> Result<ManualActionAck, CommandError> {
        let order = {
            let cache = self.cache.borrow();
            let cid = ClientOrderId::from(id);
            cache
                .order(&cid)
                .map(|o| (*o).clone())
                .or_else(|| {
                    let vid = VenueOrderId::from(id);
                    cache
                        .orders_open(None, None, None, None, None)
                        .into_iter()
                        .find(|o| o.venue_order_id() == Some(vid))
                        .map(|o| (*o).clone())
                })
                .ok_or_else(|| CommandError::new("order_not_found", format!("Order {id} not found")))?
        };

        let rx = {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new("internal", "VeloManualDesk strategy is not registered")
            })?;
            desk.cancel_manual_order(&order, None)
                .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?
        };

        timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("cancel_timeout", "Cancel request timed out"))?
            .map_err(|_| CommandError::new("cancel_timeout", "Cancel channel closed"))
    }

    pub(super) async fn cancel_all(
        &self,
        instrument_id: Option<InstrumentId>,
        strategy_id: Option<StrategyId>,
    ) -> CancelBatchResult {
        let mut pending = HashMap::new();
        let mut receivers = Vec::new();
        let now = get_atomic_clock_realtime().get_time_ns();
        let cancels_by_instrument = {
            let cache = self.cache.borrow();
            let mut by_inst: HashMap<InstrumentId, Vec<CancelOrder>> = HashMap::new();
            for order in cache.orders_open(
                None,
                instrument_id.as_ref(),
                strategy_id.as_ref(),
                Some(&self.account_id),
                None,
            ) {
                let cid = order.client_order_id();
                let command_id = nautilus_core::UUID4::new();
                let (tx, rx) = oneshot::channel();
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
            by_inst
        };
        let pending = RefCell::new(pending);
        let cache = Rc::clone(&self.cache);
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            let cid = event.client_order_id();
            let mut pending = pending.borrow_mut();
            let Some((command_id, _)) = pending.get(&cid) else {
                return;
            };
            let outcome = match event {
                OrderEventAny::CancelRejected(event) if event.causation_id == Some(*command_id) => {
                    (CancelBatchStatus::Rejected, Some(event.reason.to_string()))
                }
                OrderEventAny::CancelDenied(event) if event.causation_id == Some(*command_id) => {
                    (CancelBatchStatus::NotSent, Some(event.reason.to_string()))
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
                        .filter(|order| order.last_event() == event && order.is_closed())
                    else {
                        return;
                    };
                    match event {
                        OrderEventAny::Canceled(canceled)
                            if order.status() == OrderStatus::Canceled
                                && canceled.causation_id.is_none_or(|id| id == *command_id) =>
                        {
                            (CancelBatchStatus::Canceled, None)
                        }
                        _ if order.status() == OrderStatus::Canceled => return,
                        _ => {
                            let reason = event.message().map_or_else(
                                || {
                                    format!(
                                        "Order {} before cancellation was confirmed",
                                        order.status().as_ref().to_ascii_lowercase()
                                    )
                                },
                                |reason| reason.to_string(),
                            );
                            (CancelBatchStatus::Rejected, Some(reason))
                        }
                    }
                }
                _ => return,
            };
            if let Some((_, sender)) = pending.remove(&cid) {
                let _ = sender.send(outcome);
            }
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
        let _subscription = OrderEventSubscription(handler);
        let deadline = tokio::time::Instant::now() + CANCEL_BATCH_CONFIRM_TIMEOUT;
        for (inst_id, cancels) in cancels_by_instrument {
            for chunk in cancels.chunks(MAX_NATIVE_CANCEL_ORDERS) {
                let command = TradingCommand::CancelOrders(BatchCancelOrders::new(
                    self.trader_id,
                    None,
                    strategy_id.unwrap_or_else(|| StrategyId::from(MANUAL_DESK_STRATEGY_ID)),
                    inst_id,
                    chunk.to_vec(),
                    nautilus_core::UUID4::new(),
                    now,
                    None,
                    None,
                ));
                msgbus::send_trading_command(
                    MessagingSwitchboard::exec_engine_queue_execute(),
                    command,
                );
            }
        }

        const MAX_CANCEL_BATCH_ITEMS: usize = 100;
        let mut result = CancelBatchResult {
            canceled: 0,
            rejected: 0,
            unknown: 0,
            not_sent: 0,
            omitted: 0,
            items: Vec::with_capacity(receivers.len().min(MAX_CANCEL_BATCH_ITEMS)),
        };
        for (cid, receiver) in receivers {
            let (status, message) = match tokio::time::timeout_at(deadline, receiver).await {
                Ok(Ok(outcome)) => outcome,
                _ => (
                    CancelBatchStatus::Unknown,
                    Some("Cancel confirmation timed out".to_owned()),
                ),
            };
            match status {
                CancelBatchStatus::Canceled => result.canceled += 1,
                CancelBatchStatus::Rejected => result.rejected += 1,
                CancelBatchStatus::Unknown => result.unknown += 1,
                CancelBatchStatus::NotSent => result.not_sent += 1,
            }
            if result.items.len() < MAX_CANCEL_BATCH_ITEMS {
                result.items.push(CancelBatchItem {
                    order_id: cid.to_string(),
                    status,
                    message,
                });
            } else {
                result.omitted += 1;
            }
        }
        result
    }

    async fn amend_order_by_id(
        &self,
        id: &str,
        price: Option<Decimal>,
        amount: Option<Amount>,
    ) -> Result<velo_command::protocol::AmendResult, CommandError> {
        if price.is_none() && amount.is_none() {
            return Err(CommandError::new(
                "invalid_input",
                "Amend requires --price and/or --amount",
            ));
        }
        let (order, instrument) = {
            let cache = self.cache.borrow();
            let cid = ClientOrderId::from(id);
            let order = cache
                .order(&cid)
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
            let inst = cache
                .instrument(&order.instrument_id())
                .cloned()
                .ok_or_else(|| CommandError::new("unknown_instrument", "Instrument not in cache"))?;
            (order, inst)
        };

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
        let new_remaining_qty = amount
            .map(|amt| -> Result<Decimal, CommandError> {
                match amt {
                    Amount::Base(d) => Ok(d),
                    Amount::QuoteUsd(usd) => {
                        let px = ref_px.filter(|p| *p > Decimal::ZERO).ok_or_else(|| {
                            CommandError::new(
                                "invalid_input",
                                "Cannot convert USD amount without a positive order price",
                            )
                        })?;
                        Ok(usd / px)
                    }
                    Amount::Percent(_) => Err(CommandError::new(
                        "invalid_input",
                        "Percentage amounts are not supported for amend; specify base or USD",
                    )),
                }
            })
            .transpose()?;

        let new_qty = new_remaining_qty
            .map(|d| {
                instrument
                    .try_make_qty_from_decimal(d, Some(true))
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    .and_then(|remaining| amendment_total_quantity(&order, remaining))
            })
            .transpose()?;

        let amend_cid = order.client_order_id();
        let quote = self.query_quote(&instrument).await.ok();
        let book = self.order_book_freshness(instrument.id(), quote);
        self.risk_gate
            .admit_amend(&amend_cid, new_price, new_remaining_qty, Some(&book))?;

        let rx = {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new("internal", "VeloManualDesk strategy is not registered")
            })?;
            desk.modify_manual_order(&order, new_qty, new_price, None, None)
                .map_err(|e| CommandError::new("amend_failed", e.to_string()))?
        };

        match timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("amend_timeout", "Amend timed out"))?
            .map_err(|_| CommandError::new("amend_timeout", "Amend channel closed"))?
        {
            ManualActionAck::Confirmed => {
                let effective_price = new_price
                    .or_else(|| order.price())
                    .or_else(|| order.trigger_price())
                    .unwrap_or_else(|| nautilus_model::types::Price::zero(instrument.price_precision()));
                Ok(velo_command::protocol::AmendResult {
                    order_id: order
                        .venue_order_id()
                        .map_or_else(|| amend_cid.to_string(), |v| v.to_string()),
                    cloid: amend_cid.to_string(),
                    limit_price: effective_price,
                    quantity: new_qty,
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
            ManualOrderAck::Accepted { client_order_id, report, .. }
            | ManualOrderAck::Filled { client_order_id, report, .. }
            | ManualOrderAck::Canceled { client_order_id, report, .. } => (client_order_id, report),
            ManualOrderAck::Denied { reason, .. } => return Err(denial_reason_to_cmd(&reason)),
            ManualOrderAck::Rejected { reason, .. } => {
                return Err(CommandError::new("order_rejected", reason));
            }
        };
        let current = || {
            self.cache
                .borrow()
                .order(&cid)
                .and_then(|order| super::order_to_status_report(&order, self.account_id))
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
            let wait_until = match deadline {
                Some(batch_deadline) => batch_deadline.min(Instant::now() + self.close_receipt_wait),
                None => Instant::now() + self.close_receipt_wait,
            };
            if !is_cancelled(cancel) && wait_until > Instant::now() {
                let (tx, rx) = oneshot::channel();
                let tx = RefCell::new(Some(tx));
                let cache = Rc::clone(&self.cache);
                let handler = TypedHandler::from(move |event: &OrderEventAny| {
                    if event.client_order_id() == cid
                        && cache
                            .borrow()
                            .order(&cid)
                            .is_some_and(|order| order.is_closed())
                        && let Some(tx) = tx.borrow_mut().take()
                    {
                        let _ = tx.send(());
                    }
                });
                msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
                let _subscription = OrderEventSubscription(handler);
                tokio::select! {
                    biased;
                    () = wait_cancelled(cancel) => {}
                    _ = timeout_at(wait_until, rx) => {}
                }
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
                Err(_) => {
                    return Err(CommandError::new(
                        "close_deadline_exceeded",
                        "Close batch deadline expired while querying venue positions; no close orders were submitted",
                    ));
                }
            },
        };

        let mut items = Vec::with_capacity(open_positions.len());
        let mut targets = open_positions.into_iter();
        while let Some((inst, pos_side, size)) = targets.next() {
            if is_cancelled(&cancel) {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, close_disconnected_error());
                break;
            }
            if Instant::now() >= deadline {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, close_deadline_error());
                break;
            }

            let cached_quote = { self.cache.borrow().quote(&inst.id()).copied() };
            let quote = match cached_quote {
                Some(q) => Some(q),
                None => {
                    let quote_outcome = tokio::select! {
                        biased;
                        () = wait_cancelled(&mut cancel) => Err(close_disconnected_error()),
                        res = timeout_at(deadline, self.query_quote(&inst)) => match res {
                            Ok(Ok(q)) => Ok(Some(q)),
                            Ok(Err(_)) => Ok(None),
                            Err(_) => Err(close_deadline_error()),
                        },
                    };
                    match quote_outcome {
                        Ok(q) => q,
                        Err(stop_err) => {
                            mark_unsubmitted(&mut items, Some(inst.id()), targets, stop_err);
                            break;
                        }
                    }
                }
            };
            if is_cancelled(&cancel) {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, close_disconnected_error());
                break;
            }
            if Instant::now() >= deadline {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, close_deadline_error());
                break;
            }

            let close_cmd = Command::Close {
                amount: None,
                symbol: Some(inst.id().to_string()),
                all: false,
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
                    if is_cancelled(&cancel) {
                        for r in &risk {
                            self.risk_gate.release(&r.client_order_id);
                        }
                        mark_unsubmitted(&mut items, Some(inst.id()), targets, close_disconnected_error());
                        break;
                    }
                    if Instant::now() >= deadline {
                        for r in &risk {
                            self.risk_gate.release(&r.client_order_id);
                        }
                        mark_unsubmitted(&mut items, Some(inst.id()), targets, close_deadline_error());
                        break;
                    }

                    let cid = order.client_order_id();
                    let mut stop_reason: Option<CommandError> = None;
                    let outcome = match self.submit_via_manual_desk(order, params) {
                        Ok(rx) => {
                            let ack_deadline = deadline.min(Instant::now() + ORDER_ACK_TIMEOUT);
                            tokio::select! {
                                biased;
                                () = wait_cancelled(&mut cancel) => {
                                    stop_reason = Some(close_disconnected_error());
                                    CloseBatchOutcome::Unknown(CommandError::new(
                                        "order_outcome_unknown",
                                        format!("Close order {cid} was submitted before client disconnected; verify with 'query order {cid}'"),
                                    ))
                                }
                                ack_res = timeout_at(ack_deadline, rx) => match ack_res {
                                    Ok(Ok(ack)) => {
                                        let receipt = self
                                            .close_receipt_until(ack, Some(deadline), &mut cancel)
                                            .await;
                                        if is_cancelled(&cancel) {
                                            stop_reason = Some(close_disconnected_error());
                                        } else if Instant::now() >= deadline {
                                            stop_reason = Some(close_deadline_error());
                                        }
                                        match receipt {
                                            Ok(report) => CloseBatchOutcome::Submitted(report),
                                            Err(e) if e.code == "order_outcome_unknown" => {
                                                CloseBatchOutcome::Unknown(e)
                                            }
                                            Err(e) => CloseBatchOutcome::Failed(e),
                                        }
                                    }
                                    Ok(Err(_)) => {
                                        if is_cancelled(&cancel) {
                                            stop_reason = Some(close_disconnected_error());
                                        } else if Instant::now() >= deadline {
                                            stop_reason = Some(close_deadline_error());
                                        }
                                        CloseBatchOutcome::Unknown(CommandError::new(
                                            "order_outcome_unknown",
                                            format!("Close order {cid} acknowledgment channel closed; verify with 'query order {cid}'"),
                                        ))
                                    }
                                    Err(_) => {
                                        if is_cancelled(&cancel) {
                                            stop_reason = Some(close_disconnected_error());
                                        } else if Instant::now() >= deadline {
                                            stop_reason = Some(close_deadline_error());
                                        }
                                        CloseBatchOutcome::Unknown(CommandError::new(
                                            "order_outcome_unknown",
                                            format!("Close order {cid} timed out awaiting confirmation; verify with 'query order {cid}'"),
                                        ))
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            for r in &risk {
                                self.risk_gate.release(&r.client_order_id);
                            }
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
                Ok(_) => {
                    items.push(CloseBatchItem {
                        instrument: inst.id(),
                        outcome: CloseBatchOutcome::Failed(CommandError::new(
                            "internal",
                            "Unexpected close plan shape",
                        )),
                    });
                }
                Err(e) => {
                    items.push(CloseBatchItem {
                        instrument: inst.id(),
                        outcome: CloseBatchOutcome::Failed(e),
                    });
                }
            }
        }

        Ok(CloseBatchResult::from_items(items))
    }
}

fn is_cancelled(cancel: &Option<watch::Receiver<bool>>) -> bool {
    cancel.as_ref().is_some_and(|rx| *rx.borrow())
}

async fn wait_cancelled(cancel: &mut Option<watch::Receiver<bool>>) {
    let Some(rx) = cancel.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    if *rx.borrow() {
        return;
    }
    loop {
        if rx.changed().await.is_err() || *rx.borrow() {
            return;
        }
    }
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
    if let Some(inst_id) = first {
        items.push(CloseBatchItem {
            instrument: inst_id,
            outcome: CloseBatchOutcome::unsubmitted(reason.clone()),
        });
    }
    for (inst, _, _) in rest {
        items.push(CloseBatchItem {
            instrument: inst.id(),
            outcome: CloseBatchOutcome::unsubmitted(reason.clone()),
        });
    }
}
