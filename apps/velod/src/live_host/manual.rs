use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    rc::Rc,
};

use futures_util::future::join_all;
use nautilus_common::{
    messages::execution::{BatchCancelOrders, CancelOrder, ModifyOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedHandler},
};
use nautilus_core::{Params, UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    enums::{ContingencyType, OrderSide, OrderStatus},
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
use velo_command::{
    command::{Amount, Command, MarginMode, QueryTarget, RiskCmd, TwapCmd},
    protocol::{
        AmendResult, CANCEL_BATCH_CONFIRM_TIMEOUT, CLOSE_UNSUBMITTED_DEADLINE_CODE,
        CLOSE_UNSUBMITTED_DISCONNECTED_CODE, CancelBatchItem, CancelBatchResult, CancelBatchStatus,
        CancelResult, CloseBatchItem, CloseBatchOutcome, CloseBatchResult, CommandError,
        CommandResult, ExchangeResult, MarginSettings, MarginSettingsChange, RiskStatus,
    },
};
use velo_engine_core::projections::{
    account_to_summary, fill_report_to_dto, order_report_to_dto, position_report_to_dto,
    quote_to_snapshot,
};
use velo_live_core::risk_supervisor::RiskLimitUpdate;

use super::{
    LiveNodeContext, MAX_NATIVE_CANCEL_ORDERS, ORDER_ACK_TIMEOUT, ORDER_EVENT_PATTERN,
    OrderEventSubscription, ack_to_exchange_result, denial_reason_to_cmd, instrument_to_info,
    release_risk_orders, venue_err_to_cmd, venue_query, with_manual_desk,
};
use crate::{
    manual_desk::{MANUAL_DESK_STRATEGY_ID, ManualActionAck, ManualOrderAck},
    nuke_manager::{
        AccountGeneration, CloseTarget, allocate_close_target, allocate_verified_close_target,
        read_close_snapshot,
    },
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
};

pub(crate) struct SizingInputs {
    pub balance: Option<Decimal>,
    pub position: Option<(OrderSide, Decimal)>,
}

impl LiveNodeContext {
    fn check_manual_opening(&self, reduce_only: bool) -> Result<(), CommandError> {
        if !reduce_only
            && (self.execution.nuke_state.blocks_opening()
                || self.execution.risk_gate.emergency_latched())
        {
            return Err(CommandError::new(
                "trading_halted",
                "Emergency stop permits only reduce-only orders and cancellations",
            ));
        }
        Ok(())
    }

    async fn venue_margin_settings(
        &self,
        instrument: &InstrumentAny,
    ) -> Result<MarginSettings, CommandError> {
        let data = venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_active_asset_data(instrument),
            "exchange_query_timeout",
            "Leverage query timed out",
        )
        .await?;
        Ok(MarginSettings {
            leverage: data.leverage,
            mode: match data.mode {
                velo_venues::VenueMarginMode::Cross => MarginMode::Cross,
                velo_venues::VenueMarginMode::Isolated => MarginMode::Isolated,
            },
        })
    }

    pub(super) fn sizing_inputs(
        &self,
        instrument: &InstrumentAny,
        needs_balance: bool,
        needs_position: bool,
    ) -> Result<SizingInputs, CommandError> {
        if needs_balance || needs_position {
            self.require_current_account()?;
        }
        let currency = instrument.quote_currency();
        let cache = self.node.cache.borrow();
        let balance = cache
            .account(&self.account_id)
            .and_then(|a| a.balance_free(Some(currency)))
            .map(|m| m.as_decimal());
        if self.venue.live_execution_enabled && needs_balance && balance.is_none() {
            return Err(CommandError::new(
                "invalid_snapshot",
                format!("Missing {currency} balance"),
            ));
        }
        let positions = cache.positions_open_refs(
            Some(&self.primary_venue),
            Some(&instrument.id()),
            None,
            Some(&self.account_id),
            None,
        );
        let net = if self.venue.live_execution_enabled {
            positions.iter().map(|p| p.signed_decimal_qty()).sum()
        } else {
            positions
                .first()
                .map_or(Decimal::ZERO, |p| p.signed_decimal_qty())
        };
        let position = (!net.is_zero()).then(|| {
            (
                if net.is_sign_negative() {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                },
                net.abs(),
            )
        });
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
        cancel: Option<watch::Receiver<bool>>,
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
            Command::Strat { .. } => {
                return Err(CommandError::new(
                    "unsupported_command",
                    "Strategy commands must be dispatched through the daemon router",
                ));
            }
            _ => {}
        }

        self.require_running()?;

        match command {
            Command::Twap { cmd } => {
                if let TwapCmd::Buy(args) | TwapCmd::Sell(args) = cmd {
                    self.check_manual_opening(args.reduce_only)?;
                }
                let symbol = command
                    .explicit_symbol()
                    .or(instrument_query)
                    .ok_or_else(|| {
                        CommandError::new(
                            "instrument_required",
                            "Select a TWAP instrument with -s or use",
                        )
                    })?;
                let instrument = self.resolve_instrument(symbol)?;
                result.exchange = Some(self.execute_twap(cmd, &instrument).await?);
                return Ok(result);
            }
            Command::Cancel { order_id, symbol } => {
                self.execution.risk_gate.admit_cancel(1)?;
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
                    .node
                    .cache
                    .borrow()
                    .orders_open(None, inst_id.as_ref(), None, Some(&self.account_id), None)
                    .len();
                if open_count > 0 {
                    self.execution.risk_gate.admit_cancel(open_count)?;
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
                let adapter = self.venue.require_adapter(self.primary_venue)?;
                let resolved_mode = match mode {
                    Some(m) => *m,
                    // A failed lookup must never turn an isolated position into cross margin.
                    None => self.venue_margin_settings(&inst).await?.mode,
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
                        // The write was acknowledged even if the independent read fails.
                        observed: self.venue_margin_settings(&inst).await.ok(),
                    }));
                return Ok(result);
            }
            Command::Close {
                all,
                symbol,
                amount,
                ttl_ms,
            } => {
                let inst = if *all {
                    self.resolve_opt_instrument(symbol.as_deref())?
                } else {
                    let inst = self.resolve_instrument(
                        symbol.as_deref().or(instrument_query).unwrap_or("BTC"),
                    )?;
                    if self.market.paper_manual_quotes {
                        with_manual_desk(|desk| {
                            desk.pin_paper_quotes(inst.id());
                            Ok(())
                        })?;
                    }
                    Some(inst)
                };
                let mut batch = velo_venues::hyperliquid::critical(self.close_positions(
                    inst.as_ref(),
                    *amount,
                    *ttl_ms,
                    cancel,
                ))
                .await?;
                // Preserve the single-order reply for single-leg symbol closes.
                result.exchange = Some(if !all && batch.items.len() <= 1 {
                    match batch.items.pop().map(|item| item.outcome) {
                        Some(CloseBatchOutcome::Submitted(report)) => ExchangeResult::Order(report),
                        Some(CloseBatchOutcome::Failed(err) | CloseBatchOutcome::Unknown(err)) => {
                            return Err(err);
                        }
                        _ => {
                            return Err(CommandError::new(
                                "no_open_position",
                                "No open position to close",
                            ));
                        }
                    }
                } else {
                    ExchangeResult::CloseBatch(batch)
                });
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
        if self.market.paper_manual_quotes {
            with_manual_desk(|desk| {
                desk.pin_paper_quotes(inst.id());
                Ok(())
            })?;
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
            _ => (false, false),
        };
        self.check_manual_opening(reduce_only)?;
        let needs_position = self.venue.live_execution_enabled
            && (matches!(
                canonical,
                Command::Stop { amount: None, .. } | Command::Take { amount: None, .. }
            ) || (percent && reduce_only));
        let quote = self.query_quote(&inst).await.ok();
        if needs_position && is_cancelled(&cancel) {
            return Err(close_disconnected_error());
        }
        let sizing = self.sizing_inputs(&inst, percent && !reduce_only, needs_position)?;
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

        let submission = OrderPlanner::plan_command(&canonical, &plan_ctx)?;
        self.execution.risk_gate.sync_triggered_limits(
            &self.node.cache.borrow(),
            inst.id(),
            &self.account_id,
        );
        match submission {
            PlannedSubmission::Single {
                order,
                mut params,
                risk,
            } => {
                self.check_manual_opening(order.is_reduce_only())?;
                self.admit_with_price_guard(
                    &inst,
                    std::slice::from_ref(&order),
                    &mut params,
                    quote,
                    &risk,
                    1,
                )?;
                let cid = order.client_order_id();
                let rx = self
                    .submit_via_manual_desk(order, params)
                    .inspect_err(|_| release_risk_orders(&self.execution.risk_gate, &risk))?;
                let ack = timeout(ORDER_ACK_TIMEOUT, rx).await
                    .map_err(|_| CommandError::new("order_outcome_unknown", format!("Order submission timed out waiting for acknowledgment (client_order_id={cid})")))?
                    .map_err(|_| CommandError::new("order_outcome_unknown", format!("Order acknowledgment channel closed (client_order_id={cid})")))?;
                result.exchange = Some(ack_to_exchange_result(ack)?);
            }
            PlannedSubmission::List {
                orders,
                mut params,
                risk,
            } => {
                self.check_manual_opening(orders.iter().all(Order::is_reduce_only))?;
                self.admit_with_price_guard(
                    &inst,
                    &orders,
                    &mut params,
                    quote,
                    &risk,
                    orders.len(),
                )?;
                let receivers = self
                    .submit_list_via_manual_desk(orders, params)
                    .inspect_err(|_| release_risk_orders(&self.execution.risk_gate, &risk))?;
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
                        } => reports.push(order_report_to_dto(&r)?),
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
        let gate = self.execution.risk_gate.clone();
        let status = match cmd {
            RiskCmd::Status => return Ok(gate.status()),
            RiskCmd::Set {
                max_order_notional,
                max_market_exposure,
                max_account_exposure,
                max_adverse_price_bps,
                max_spread_bps,
                min_liquidation_buffer_bps,
                max_daily_loss,
                max_consecutive_rejections,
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
                    min_liquidation_buffer_bps: *min_liquidation_buffer_bps,
                    max_daily_loss: *max_daily_loss,
                    max_consecutive_rejections: *max_consecutive_rejections,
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
                let commit = gate.clone().prepare_configuration(update, *strategy_paused);
                tokio::task::spawn_blocking(move || {
                    let commit = commit.map_err(|e| gate.checkpoint_on_recovery_error(e))?;
                    commit()
                })
                .await
                .map_err(|e| {
                    CommandError::new("risk_unavailable", format!("risk update task failed: {e}"))
                })??
            }
            RiskCmd::Clear { strategy } => {
                let sid = strategy.clone();
                let epoch = gate.resume_epoch_for(sid.as_deref());
                tokio::task::spawn_blocking(move || {
                    let epoch = epoch.map_err(|e| gate.checkpoint_on_recovery_error(e))?;
                    gate.clear_at(sid.as_deref(), epoch)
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
        self.execution
            .risk_gate
            .sync_to_risk_engine(&self.node.risk_engine);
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
                result.exchange = Some(ExchangeResult::Instruments(
                    self.query_instruments_from_cache(*page),
                ));
            }
            QueryTarget::Status => {
                result.exchange = Some(ExchangeResult::RecoveryStatus(self.recovery_status()))
            }
            QueryTarget::Risk => {
                result.exchange = Some(ExchangeResult::RiskStatus(
                    self.execution.risk_gate.status(),
                ))
            }
            QueryTarget::Quote { .. } => {
                let inst = self.resolve_instrument(effective.unwrap_or("BTC"))?;
                result.quote = Some(quote_to_snapshot(&self.manual_quote(&inst).await?));
            }
            QueryTarget::Book { depth, .. } => {
                let inst = self.resolve_instrument(effective.unwrap_or("BTC"))?;
                result.exchange =
                    Some(ExchangeResult::Book(self.manual_book(&inst, *depth).await?));
            }
            QueryTarget::Balance => {
                result.exchange = Some(ExchangeResult::Account(account_to_summary(
                    &self.query_account_from_cache()?,
                )?))
            }
            QueryTarget::Positions { .. } => {
                let id = self.resolve_opt_instrument(effective)?.map(|i| i.id());
                let positions = self.query_positions_from_cache(id)?;
                result.exchange = Some(if self.venue.live_execution_enabled {
                    ExchangeResult::PositionDetails(
                        positions
                            .into_iter()
                            .map(|p| self.cached_position_details(p))
                            .collect(),
                    )
                } else {
                    ExchangeResult::Positions(
                        positions.iter().map(position_report_to_dto).collect(),
                    )
                });
            }
            QueryTarget::Orders { .. } => {
                let id = self.resolve_opt_instrument(effective)?.map(|i| i.id());
                result.exchange = Some(ExchangeResult::Orders(
                    self.query_open_orders_from_cache(id)?
                        .iter()
                        .map(order_report_to_dto)
                        .collect::<Result<_, _>>()?,
                ));
            }
            QueryTarget::Order { order_id } => {
                let id = self.resolve_opt_instrument(effective)?.map(|i| i.id());
                result.exchange = Some(ExchangeResult::OrderStatus(
                    self.query_order_status(order_id, id)?
                        .as_ref()
                        .map(order_report_to_dto)
                        .transpose()?,
                ));
            }
            QueryTarget::Fills { .. } => {
                let id = self.resolve_opt_instrument(effective)?.map(|i| i.id());
                result.exchange = Some(ExchangeResult::Fills(
                    self.query_fills(id, None, None)
                        .await?
                        .iter()
                        .map(fill_report_to_dto)
                        .collect(),
                ));
            }
            QueryTarget::Twap { twap_id, .. } => {
                let scope = self.resolve_opt_instrument(effective)?;
                result.exchange = Some(ExchangeResult::TwapHistory(
                    self.query_twaps(scope.as_ref(), *twap_id).await?,
                ));
            }
            QueryTarget::Leverage { .. } => {
                let inst = self.resolve_instrument(effective.unwrap_or("BTC"))?;
                result.exchange = Some(ExchangeResult::MarginSettings(
                    self.venue_margin_settings(&inst).await?,
                ));
            }
            QueryTarget::Funding { .. } => {
                let inst = self.resolve_opt_instrument(effective)?;
                result.exchange = Some(ExchangeResult::Funding(
                    self.query_funding_history(inst.as_ref(), None, None)
                        .await?,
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
        self.node
            .cache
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
        self.check_manual_opening(order.is_reduce_only())?;
        let pos_id = self.resolve_reduce_only_position_id(&order);
        with_manual_desk(|desk| {
            self.seed_market_quote(std::slice::from_ref(&order))?;
            desk.submit_manual_order(order, pos_id, None, params)
                .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
        })
    }

    fn submit_list_via_manual_desk(
        &self,
        orders: Vec<OrderAny>,
        params: Option<Params>,
    ) -> Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>, CommandError> {
        self.check_manual_opening(orders.iter().all(Order::is_reduce_only))?;
        let pos_id = orders
            .first()
            .and_then(|o| self.resolve_reduce_only_position_id(o));
        with_manual_desk(|desk| {
            self.seed_market_quote(&orders)?;
            desk.submit_manual_order_list(orders, pos_id, None, params)
                .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
        })
    }

    fn find_cached_order(
        &self,
        id: &str,
        expected_instrument: Option<InstrumentId>,
    ) -> Result<OrderAny, CommandError> {
        let cache = self.node.cache.borrow();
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
        let (tx, cache) = (RefCell::new(Some(tx)), Rc::clone(&self.node.cache));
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
        for order in self.node.cache.borrow().orders_open(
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
        let (pending, cache) = (RefCell::new(pending), Rc::clone(&self.node.cache));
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
            .node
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
        // ModifyOrder.price changes a limit, never a trigger. A native
        // protection price is not an editable limit on a market order.
        let amend_price = if matches!(
            &order,
            OrderAny::StopMarket(_) | OrderAny::MarketIfTouched(_)
        ) {
            if price.is_some() {
                return Err(CommandError::new(
                    "invalid_input",
                    "Trigger market orders do not support --price. Use --amount to change quantity.",
                ));
            }
            None
        } else {
            plan.price
        };
        let amend_cid = order.client_order_id();
        self.check_manual_opening(order.is_reduce_only())?;
        let mut params = None;
        if !order.is_reduce_only() {
            self.bind_opening_quote(&mut params, quote)?;
        }
        let book = self.order_book_freshness(instrument.id(), quote);
        self.execution.risk_gate.sync_triggered_limits(
            &self.node.cache.borrow(),
            instrument.id(),
            &self.account_id,
        );
        self.execution.risk_gate.admit_amend(
            &amend_cid,
            amend_price,
            Some(plan.remaining.as_decimal()),
            Some(&book),
        )?;
        let (command_id, now) = (UUID4::new(), get_atomic_clock_realtime().get_time_ns());
        let (tx, rx) = oneshot::channel();
        self.execution.risk_gate.bind_amend(&amend_cid, command_id);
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
                amend_price,
                None,
                command_id,
                now,
                params,
                None,
            )),
        );
        match timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("amend_timeout", "Amend timed out"))?
            .map_err(|_| CommandError::new("amend_timeout", "Amend channel closed"))?
        {
            ManualActionAck::Confirmed => {
                let updated = self
                    .node
                    .cache
                    .borrow()
                    .order(&amend_cid)
                    .map(|o| (*o).clone());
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
                    limit_price: eff_px.as_decimal(),
                    quantity: remaining.map(|_| plan.total.as_decimal()),
                })
            }
            ManualActionAck::Rejected(reason) => Err(CommandError::new("amend_rejected", reason)),
        }
    }

    // Keep the account view separate from query output. Aggregated reports
    // have lost the PIDs and can hide a pair of offsetting positions.
    pub(crate) fn close_targets(
        &self,
        scope: Option<InstrumentId>,
        venue: Option<&HashMap<InstrumentId, Decimal>>,
        emergency: bool,
    ) -> BTreeMap<InstrumentId, Result<Vec<CloseTarget>, CommandError>> {
        let cache = self.node.cache.borrow();
        let mut groups = BTreeMap::new();
        for p in cache.positions_open_refs(
            Some(&self.primary_venue),
            scope.as_ref(),
            None,
            Some(&self.account_id),
            None,
        ) {
            if !emergency
                && self.venue.live_execution_enabled
                && scope.is_none()
                && matches!(
                    cache.instrument(&p.instrument_id),
                    Some(InstrumentAny::CurrencyPair(_))
                )
            {
                continue;
            }
            groups
                .entry(p.instrument_id)
                .or_insert_with(Vec::new)
                .push(p);
        }
        if let Some(net) = venue {
            for (&id, qty) in net {
                if !qty.is_zero() {
                    groups.entry(id).or_default();
                }
            }
        }
        groups
            .into_iter()
            .map(|(id, mut positions)| {
                positions.sort_by_key(|p| (p.strategy_id, p.id));
                let local: Decimal = positions.iter().map(|p| p.signed_decimal_qty()).sum();
                let net = venue
                    .as_ref()
                    .map_or(local, |v| v.get(&id).copied().unwrap_or_default());
                let gross: Decimal = positions.iter().map(|p| p.quantity.as_decimal()).sum();
                let reject = |reason: &str| {
                    CommandError::new(
                        "invalid_close_target",
                        format!(
                            "{id}: {reason}; residual net={net}, local net={local}, gross={gross}"
                        ),
                    )
                };
                let mut remaining = net;
                // Reject the entire market before sending even its first leg.
                let outside = cache
                    .instrument(&id)
                    .and_then(|inst| {
                        if !matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                            return None;
                        }
                        velo_venues::hyperliquid::perp_dex_from_coin(inst.raw_symbol().as_str())
                    })
                    .is_some_and(|dex| {
                        self.venue
                            .adapter
                            .as_ref()
                            .and_then(|a| a.execution_handle())
                            .is_some_and(|h| !h.perp_dex_scope.allows_dex(Some(&dex)))
                    });
                let targets = if outside && !net.is_zero() {
                    Err(reject(
                        "out_of_scope_dex_position: unverified position owner or quantity",
                    ))
                } else if net != local {
                    Err(reject("venue and local positions disagree"))
                } else if let Some((repair, _)) = self.verified_twap_offset(id) {
                    // Only the proven reduce-only debit may cancel an owner
                    // exactly. A real hedge still fails the gross check.
                    if net.is_zero() {
                        return (id, Ok(Vec::new()));
                    }
                    let owner = positions
                        .iter()
                        .find(|p| p.id != repair)
                        .expect("verified sole owner");
                    let mut owned = owner.signed_decimal_qty();
                    allocate_close_target(&cache, owner, &mut owned)
                        .map(|mut leg| {
                            leg.qty = net.abs();
                            vec![leg]
                        })
                        .map_err(|reason| reject(&reason))
                } else if gross != net.abs() {
                    Err(reject("opposing positions cannot be safely allocated"))
                } else {
                    positions
                        .iter()
                        .map(|p| {
                            allocate_verified_close_target(
                                &cache,
                                p,
                                &mut remaining,
                                self.verified_close_position_owner(&cache, p),
                            )
                            .map_err(|reason| {
                                reject(&format!("{reason} (owner={}, pid={})", p.strategy_id, p.id))
                            })
                        })
                        .collect()
                };
                (id, targets)
            })
            .collect()
    }

    // Paper's matching engine cancels the sibling on an OCO fill.
    // A venue order report cannot prove that grouping survived a live
    // submission or replacement. Keep both reservations in that case.
    fn paper_oco_sibling(
        &self,
        cache: &nautilus_common::cache::Cache,
        cid: ClientOrderId,
    ) -> Option<ClientOrderId> {
        if self.venue.live_execution_enabled {
            return None;
        }
        let order = cache.order(&cid)?;
        let account = Some(self.account_id);
        let id = order.instrument_id();
        let exit = order.order_side();
        let &[other] = order.linked_order_ids()? else {
            return None;
        };
        let sibling = cache.order(&other)?;
        let parent_id = order.parent_order_id()?;
        let list = order.order_list_id()?;
        let pid = order.position_id()?;
        let parent = cache.order(&parent_id)?;
        let owner = order.strategy_id();
        let matches = |o: &OrderAny, partner| {
            o.status() == OrderStatus::Accepted
                && o.is_reduce_only()
                && !o.init_event().reconciliation
                && o.contingency_type() == Some(ContingencyType::Oco)
                && o.order_list_id() == Some(list)
                && o.parent_order_id() == Some(parent_id)
                && o.position_id() == Some(pid)
                && o.linked_order_ids() == Some(&[partner])
                && o.strategy_id() == owner
                && o.account_id() == account
                && o.instrument_id() == id
                && o.order_side() == exit
        };
        (cid != other
            && matches(&order, other)
            && matches(&sibling, cid)
            && parent.contingency_type() == Some(ContingencyType::Oto)
            && parent.order_list_id() == Some(list)
            && parent.strategy_id() == owner
            && parent.account_id() == account
            && parent.instrument_id() == id
            && !parent.init_event().reconciliation
            && parent.status() == OrderStatus::Filled
            && parent.order_side() != exit
            && parent.linked_order_ids().is_some_and(|children| {
                children.len() == 2 && children.contains(&cid) && children.contains(&other)
            })
            && cache
                .position(&pid)
                .is_some_and(|p| p.opening_order_id == parent_id))
        .then_some(other)
    }

    // Independent exits may be visible in three places at once. Join by
    // local order identity and keep the largest possible leaves (including
    // an unacknowledged amendment). Never charge another owner's position.
    fn close_capacity(
        &self,
        target: &CloseTarget,
        verified: &HashMap<PositionId, Decimal>,
        venue_orders: &[OrderStatusReport],
    ) -> Result<Decimal, String> {
        let id = target.inst.id();
        let held = target.side;
        let exit = if held == OrderSide::Buy {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };
        let cache = self.node.cache.borrow();
        let account = Some(&self.account_id);
        let mut positions = HashMap::new();
        let adjustment = self.verified_twap_offset(id);
        for p in cache.positions_open_refs(None, Some(&id), None, account, None) {
            if adjustment.is_some_and(|(pid, _)| pid == p.id) {
                continue;
            }
            let current =
                p.quantity.as_decimal() - adjustment.map_or(Decimal::ZERO, |(_, qty)| qty);
            // A new fill may shrink this leg, but cannot grant more than
            // the verified allocation from the original account snapshot.
            let allocation = verified
                .get(&p.id)
                .ok_or_else(|| format!("unverified new PID {}", p.id))?;
            if positions
                .insert(p.strategy_id, (p.id, current.min(*allocation)))
                .is_some()
            {
                return Err(format!("multiple PIDs for {}", p.strategy_id));
            }
        }
        let mut reserved = HashMap::<ClientOrderId, (StrategyId, Decimal)>::new();
        let mut record = |cid: ClientOrderId,
                          owner: StrategyId,
                          qty: Decimal,
                          reduce_only: bool|
         -> Result<(), String> {
            let Some(&(pid, _)) = positions.get(&owner) else {
                // A proven local opening by a different, flat strategy
                // does not target any of the positions being closed.
                if !reduce_only
                    && !owner.is_external()
                    && cache.order(&cid).is_some_and(|o| {
                        !o.is_reduce_only()
                            && !o.init_event().reconciliation
                            && o.strategy_id() == owner
                            && o.instrument_id() == id
                            && o.account_id() == account.copied()
                            && o.order_side() == exit
                            && o.position_id()
                                .is_none_or(|pid| !verified.contains_key(&pid))
                            && cache
                                .position_id(&cid)
                                .is_none_or(|pid| !verified.contains_key(pid))
                    })
                {
                    return Ok(());
                }
                return Err(format!("unverified exit owner for {cid}"));
            };
            if let Some(order) = cache.order(&cid)
                && (order.instrument_id() != id
                    || order.strategy_id() != owner
                    || order.order_side() != exit
                    || order.init_event().reconciliation
                    || order.account_id().is_some_and(|a| a != self.account_id)
                    || order.position_id().is_some_and(|p| p != pid)
                    || cache.position_id(&cid).is_some_and(|&p| p != pid))
            {
                return Err(format!("unverified exit identity for {cid}"));
            }
            let (sid, max) = reserved.entry(cid).or_insert((owner, qty));
            if *sid != owner {
                return Err(format!("conflicting exit owner for {cid}"));
            }
            *max = (*max).max(qty);
            Ok(())
        };
        let native = self.local_reduce_twaps(id, exit);
        for order in self.execution.risk_gate.close_reservations(id, exit) {
            let cid = order.client_order_id;
            if let Some(owner) = order.strategy_id {
                record(cid, owner, order.remaining_qty, order.reduce_only)?;
            } else if self.exhausted_observed_twap(cid) {
                continue;
            } else if !order.reduce_only || !native.contains_key(&cid) {
                return Err(format!("unverified account exit {cid}"));
            }
        }
        // Only a known local schedule on a single-owner position can be
        // assigned without a strategy ID. Its confirmed fills are already
        // reflected in the verified account quantity.
        for (cid, qty) in native {
            if qty.is_zero() {
                continue;
            }
            if positions.len() != 1 {
                return Err(format!("unverified TWAP allocation for {cid}"));
            }
            record(cid, *positions.keys().next().unwrap(), qty, true)?;
        }
        for order in cache
            .orders_open_refs(None, Some(&id), None, account, Some(exit))
            .into_iter()
            .chain(cache.orders_inflight_refs(None, Some(&id), None, account, Some(exit)))
        {
            record(
                order.client_order_id(),
                order.strategy_id(),
                order.leaves_qty().as_decimal(),
                order.is_reduce_only(),
            )?;
        }
        for row in venue_orders
            .iter()
            .filter(|r| r.instrument_id == id && r.order_side != Some(held))
        {
            let oid = row.venue_order_id;
            let unverified = || format!("unverified venue exit {oid}");
            let cid = cache.client_order_id(&oid).ok_or_else(unverified)?;
            let order = cache.order(cid).ok_or_else(unverified)?;
            if row.account_id != self.account_id
                || row.order_side != Some(exit)
                || order.venue_order_id() != Some(oid)
                || order.is_closed()
                || order.is_reduce_only() != row.reduce_only
                || row.filled_qty > row.quantity
            {
                return Err(unverified());
            }
            record(
                *cid,
                order.strategy_id(),
                row.quantity.as_decimal() - row.filled_qty.as_decimal(),
                row.reduce_only,
            )?;
        }
        let mut account_free: Decimal = positions.values().map(|(_, qty)| *qty).sum();
        for (&cid, &(owner, mut qty)) in &reserved {
            if let Some(other) = self.paper_oco_sibling(&cache, cid)
                && let Some(&(other_owner, other_qty)) = reserved.get(&other)
                && other_owner == owner
            {
                if cid > other {
                    continue;
                }
                qty = qty.max(other_qty);
            }
            let (_, left) = positions.get_mut(&owner).expect("verified exit owner");
            *left -= qty;
            account_free -= qty;
            if *left < Decimal::ZERO {
                return Err(format!("existing exits exceed position for {owner}"));
            }
        }
        let Some(&(pid, owner_free)) = positions.get(&target.owner) else {
            return Err(format!("missing position for {}", target.owner));
        };
        if pid != target.position_id {
            return Err(format!("conflicting PID for {}", target.owner));
        }
        Ok(account_free.min(owner_free))
    }

    fn validate_close_leg(
        &self,
        target: &CloseTarget,
        order: &OrderAny,
        generation: AccountGeneration,
    ) -> Result<(), CommandError> {
        let id = target.inst.id();
        if let Err(reason) = generation.current(self) {
            return Err(CommandError::new(
                "recovery_in_progress",
                reason.to_string(),
            ));
        }
        let cache = self.node.cache.borrow();
        let positions = cache.positions_open_refs(
            Some(&self.primary_venue),
            Some(&id),
            None,
            Some(&self.account_id),
            None,
        );
        let adjustment = self.verified_twap_offset(id);
        if !positions.iter().any(|p| {
            p.id == target.position_id
                && p.strategy_id == target.owner
                && p.opening_order_id == target.opening_order_id
                && p.quantity.as_decimal()
                    >= target.qty + adjustment.map_or(Decimal::ZERO, |(_, qty)| qty)
        }) || positions.iter().any(|p| {
            adjustment.is_none_or(|(pid, _)| pid != p.id)
                && ((p.signed_decimal_qty().is_sign_positive() != (target.side == OrderSide::Buy))
                    || !self.verified_close_position_owner(&cache, p))
        }) {
            return Err(CommandError::new(
                "invalid_close_target",
                "Position changed or owner unknown",
            ));
        }
        // Include pre-dispatch orders and pending amendments which are not
        // necessarily visible in the native open-order cache yet.
        let pid = self.execution.risk_gate.strategy_exit_position(
            &cache,
            target.owner,
            id,
            Some(&self.account_id),
            std::slice::from_ref(order),
        )?;
        if pid != Some(target.position_id) {
            return Err(CommandError::new(
                "invalid_close_target",
                "Conflicting position ID",
            ));
        }
        Ok(())
    }

    async fn submit_close_leg(
        &self,
        target: &CloseTarget,
        plan: PlannedSubmission,
        generation: AccountGeneration,
        deadline: Instant,
        cancel: &mut Option<watch::Receiver<bool>>,
    ) -> Result<OrderStatusReport, CommandError> {
        let PlannedSubmission::Single {
            order,
            mut params,
            risk,
        } = plan
        else {
            return Err(CommandError::new("internal", "Unexpected close plan shape"));
        };
        self.validate_close_leg(target, &order, generation)?;
        if order.quantity().as_decimal() != target.qty {
            return Err(CommandError::new(
                "invalid_close_target",
                "Quantity is off the size grid",
            ));
        }
        let cid = order.client_order_id();
        // The owner bridge dispatches fire-and-forget. Listen before submission
        // so synchronous denials and immediate paper fills are also delivered.
        let (tx, mut rx) = watch::channel(None);
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            if event.client_order_id() != cid {
                return;
            }
            let ack = match event {
                OrderEventAny::Denied(e) => Err(denial_reason_to_cmd(e.reason.as_str())),
                OrderEventAny::Rejected(e) => {
                    Err(CommandError::new("order_rejected", e.reason.to_string()))
                }
                OrderEventAny::Accepted(_)
                | OrderEventAny::Filled(_)
                | OrderEventAny::Canceled(_)
                | OrderEventAny::Expired(_) => Ok(()),
                _ => return,
            };
            let _ = tx.send(Some(ack));
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
        let _sub = OrderEventSubscription(handler);
        self.admit_with_price_guard(
            &target.inst,
            std::slice::from_ref(&order),
            &mut params,
            None,
            &risk,
            1,
        )?;
        if let Some(reason) = close_stop_reason(cancel, deadline) {
            release_risk_orders(&self.execution.risk_gate, &risk);
            return Err(reason);
        }
        // This shared helper only routes a validated PID to its owner.
        // It neither starts an emergency sweep nor changes trading state.
        self.seed_market_quote(std::slice::from_ref(&order))
            .and_then(|()| self.submit_emergency_close_order(order, target.position_id, params))
            .inspect_err(|_| release_risk_orders(&self.execution.risk_gate, &risk))?;
        let unknown = |detail| {
            CommandError::new(
                "order_outcome_unknown",
                format!("Close order {cid} {detail}; verify with 'query order {cid}'"),
            )
        };
        let ack_deadline = deadline.min(Instant::now() + ORDER_ACK_TIMEOUT);
        tokio::select! {
            biased;
            () = wait_cancelled(cancel) => return Err(unknown("was submitted before client disconnected")),
            res = timeout_at(ack_deadline, rx.changed()) => match res {
                Ok(Ok(())) => rx.borrow_and_update().clone().expect("ack received")?,
                Ok(Err(_)) => return Err(unknown("acknowledgment channel closed")),
                Err(_) => return Err(unknown("timed out awaiting confirmation")),
            }
        }
        let wait_until = deadline.min(Instant::now() + self.timeouts.close_receipt_wait);
        loop {
            let report = self
                .node
                .cache
                .borrow()
                .order(&cid)
                .map(|o| super::order_to_status_report(&o, self.account_id))
                .ok_or_else(|| unknown("is missing from cache"))?;
            if report.order_status.is_closed() || !self.venue.live_execution_enabled {
                return Ok(report);
            }
            tokio::select! {
                biased;
                () = wait_cancelled(cancel) => return Ok(report),
                res = timeout_at(wait_until, rx.changed()) => {
                    if !matches!(res, Ok(Ok(()))) {return Ok(report);}
                    rx.borrow_and_update().clone().expect("ack received")?;
                }
            }
        }
    }

    async fn close_positions(
        &self,
        instrument: Option<&InstrumentAny>,
        amount: Option<Amount>,
        ttl_ms: Option<u64>,
        mut cancel: Option<watch::Receiver<bool>>,
    ) -> Result<CloseBatchResult, CommandError> {
        let deadline = Instant::now() + self.timeouts.close_batch_budget;
        if is_cancelled(&cancel) {
            return Err(close_disconnected_error());
        }
        if Instant::now() >= deadline {
            return Err(CommandError::new(
                "close_deadline_exceeded",
                "Close batch deadline expired before reading positions; no close orders were submitted",
            ));
        }
        let recover_observations = || async {
            self.reconcile_account_recovery_if_needed()
                .await
                .map_err(|e| CommandError::new("recovery_in_progress", e))
        };
        if self.execution.twaps.borrow().has_unclaimed_active() {
            tokio::select! {
                biased;
                () = wait_cancelled(&mut cancel) => return Err(close_disconnected_error()),
                res = timeout_at(deadline, recover_observations()) => res.map_err(|_|close_deadline_error())??,
            }
        }
        self.require_current_account()?;
        let generation = AccountGeneration::capture(self);
        let scope = instrument.map(Instrument::id);
        let unverified_twaps = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel) => return Err(close_disconnected_error()),
            res = timeout_at(deadline,self.unverified_close_twaps()) => res.map_err(|_|close_deadline_error())??,
        };
        let competing_twap = |id: InstrumentId, legs: &[CloseTarget]| {
            let first = legs.first()?;
            let exit = if first.side == OrderSide::Buy {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            unverified_twaps
                .contains(&(first.inst.raw_symbol().to_string(), exit))
                .then(|| {
                    let residual: Decimal = legs.iter().map(|t| t.qty).sum();
                    CloseBatchItem {
                        instrument: id.to_string(),
                        outcome: CloseBatchOutcome::Failed(CommandError::new(
                            "invalid_close_target",
                            format!("{id}: unverified venue TWAP; residual net={residual}"),
                        )),
                    }
                })
        };
        if self.execution.twaps.borrow().has_unclaimed_active() {
            // A cached conflict is sufficient to refuse an exit, never to
            // authorize one. Keep the opening gate closed while identity
            // and price remain unverified. A mixed batch still needs a
            // recovered account and a fresh venue read before dispatch.
            let rejected = self
                .close_targets(scope, None, false)
                .into_iter()
                .map(|(id, group)| competing_twap(id, &group.ok()?))
                .collect::<Option<Vec<_>>>();
            if let Some(items) = rejected
                && !items.is_empty()
            {
                return Ok(CloseBatchResult::from_items(items));
            }
            tokio::select! {
                biased;
                () = wait_cancelled(&mut cancel) => return Err(close_disconnected_error()),
                res = timeout_at(deadline, recover_observations()) => res.map_err(|_|close_deadline_error())??,
            }
        }
        let venue = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel) => return Err(close_disconnected_error()),
            res = read_close_snapshot(self, scope, generation, deadline, false) =>
                res.map_err(|e| CommandError::new("invalid_snapshot", format!("{e}; residual unknown, no orders submitted")))?,
        };
        let mut items = Vec::new();
        let (net, orders) = venue.map(|v| (Some(v.net), v.orders)).unwrap_or_default();
        for (id, group) in self.close_targets(scope, net.as_ref(), false) {
            let failed = |e| CloseBatchItem {
                instrument: id.to_string(),
                outcome: CloseBatchOutcome::Failed(e),
            };
            let mut legs = match group {
                Ok(legs) => legs,
                Err(e) => {
                    items.push(failed(e));
                    continue;
                }
            };
            let Some(first) = legs.first() else { continue };
            if let Some(item) = competing_twap(id, &legs) {
                items.push(item);
                continue;
            }
            // Preserve cached quotes for static feeds. A book-only close must
            // refresh an expired top before seed_market_quote checks it again.
            let cached = self.current_top(id).filter(|q| {
                self.node.cache.borrow().quote(&id).is_some() || self.fresh_for_valuation(q)
            });
            let quote = match cached {
                Some(q) => Ok(q),
                None => tokio::select! {
                    biased;
                    () = wait_cancelled(&mut cancel) => Err(close_disconnected_error()),
                    res = timeout_at(deadline, self.query_quote(&first.inst)) =>
                        res.unwrap_or_else(|_| Err(close_deadline_error())),
                },
            };
            let quote = match quote {
                Ok(q) => q,
                Err(mut err) => {
                    let residual: Decimal = legs.iter().map(|t| t.qty).sum();
                    err.message
                        .push_str(&format!(" ({id}, residual={residual})"));
                    items.push(failed(err));
                    continue;
                }
            };
            let plan = |target: &CloseTarget, size, amount| {
                OrderPlanner::plan_command(
                    &Command::Close {
                        amount,
                        symbol: Some(id.to_string()),
                        all: false,
                        ttl_ms,
                    },
                    &PlanContext {
                        trader_id: self.trader_id,
                        strategy_id: target.owner,
                        instrument: &target.inst,
                        quote: Some(quote),
                        mark_price: None,
                        available_quote_balance: None,
                        open_position_qty: Some((target.side, size)),
                        ts_init: get_atomic_clock_realtime().get_time_ns(),
                    },
                )
            };
            // Normalize percentages and USD once on the account net. Never
            // spend the requested amount independently on every owner.
            let mut remaining: Decimal = legs.iter().map(|t| t.qty).sum();
            if amount.is_some() && close_stop_reason(&cancel, deadline).is_none() {
                match plan(first, remaining, amount) {
                    Ok(PlannedSubmission::Single { order, .. }) => {
                        remaining = order.quantity().as_decimal()
                    }
                    Ok(_) => {
                        return Err(CommandError::new("internal", "Unexpected close plan shape"));
                    }
                    Err(e) => {
                        items.push(failed(e));
                        continue;
                    }
                }
            }
            let verified = legs.iter().map(|leg| (leg.position_id, leg.qty)).collect();
            let previous_items = items.len();
            for target in &mut legs {
                if remaining.is_zero() {
                    break;
                }
                // Re-read the ledger after every await, including a prior
                // leg whose ACK has not arrived. Admission and dispatch below
                // are synchronous up to the first wait for this leg's ACK.
                let free = match self.close_capacity(target, &verified, &orders) {
                    Ok(free) => free,
                    Err(reason) => {
                        items.push(failed(CommandError::new(
                            "invalid_close_target",
                            format!("{id}: {reason}; residual net={remaining}"),
                        )));
                        break;
                    }
                };
                target.qty = target.qty.min(remaining).min(free);
                if target.qty.is_zero() {
                    continue;
                }
                remaining -= target.qty;
                let result = if let Some(reason) = close_stop_reason(&cancel, deadline) {
                    Err(reason)
                } else {
                    match plan(target, target.qty, None) {
                        Ok(order) => {
                            self.submit_close_leg(target, order, generation, deadline, &mut cancel)
                                .await
                        }
                        Err(e) => Err(e),
                    }
                };
                let outcome = match result {
                    Ok(report) => match order_report_to_dto(&report) {
                        Ok(receipt) => CloseBatchOutcome::Submitted(receipt),
                        Err(error) => CloseBatchOutcome::Unknown(error),
                    },
                    Err(mut e) => {
                        let unknown = e.code == "order_outcome_unknown";
                        let label = if unknown { "unconfirmed" } else { "residual" };
                        e.message.push_str(&format!(
                            " (owner={}, pid={}, {label}={})",
                            target.owner, target.position_id, target.qty
                        ));
                        if unknown {
                            CloseBatchOutcome::Unknown(e)
                        } else {
                            CloseBatchOutcome::Failed(e)
                        }
                    }
                };
                items.push(CloseBatchItem {
                    instrument: id.to_string(),
                    outcome,
                });
            }
            if items.len() == previous_items {
                items.push(failed(CommandError::new(
                    "invalid_close_target",
                    format!("{id}: no uncommitted position available; residual net={remaining}"),
                )));
            }
        }
        Ok(CloseBatchResult::from_items(items))
    }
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
