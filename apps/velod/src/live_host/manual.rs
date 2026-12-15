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
    dsl::{Action, CompiledCommand, MarginMode, Unit},
    ipc::MAX_FRAME_BYTES,
    protocol::{
        CANCEL_BATCH_CONFIRM_TIMEOUT, CLOSE_UNSUBMITTED_DEADLINE_CODE,
        CLOSE_UNSUBMITTED_DISCONNECTED_CODE, CLOSE_UNSUBMITTED_RESPONSE_BUDGET_CODE,
        CancelBatchItem, CancelBatchResult, CancelBatchStatus, CancelResult, CloseBatchItem,
        CloseBatchOutcome, CloseBatchResult, CommandError, CommandResult, ExchangeResult,
        FundingPayment, InstrumentInfo, InstrumentPage, MarginAdjustment, MarginSettings,
        MarginSettingsChange, TwapHistoryRow,
    },
};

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
    /// Read only required venue inputs. A strategy can reduce at most its own
    /// same-side position, even if other clients hold more on this market.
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

    /// Executes a manual CLI command against `LiveNode` (`VeloManualDesk`, `Cache`, `Portfolio`,
    /// `RiskAdmissionGate`, and `VenueExtension`), never holding any `RefCell` across `.await`.
    pub async fn execute_manual_command(
        &self,
        command: &CompiledCommand,
        instrument_query: Option<&str>,
    ) -> Result<CommandResult, CommandError> {
        self.execute_manual_command_with_cancel(command, instrument_query, None)
            .await
    }

    /// Executes a manual CLI command with an optional cancellation signal triggered when the
    /// requesting IPC client disconnects before the command finishes.
    pub async fn execute_manual_command_with_cancel(
        &self,
        command: &CompiledCommand,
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

        match &command.action {
            Action::Use { symbol } => {
                let inst = self.resolve_instrument(symbol)?;
                result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
                return Ok(result);
            }
            Action::Halt => {
                let (status, _outcome) = self.set_risk_paused_async(true).await?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            Action::Resume => {
                if self.is_nuke_in_progress() {
                    return Err(CommandError::new(
                        "nuke_in_progress",
                        "Cannot resume opening orders while an emergency nuke task is in progress.",
                    ));
                }
                let resume_started_halt_seq = self.risk_gate.latest_halt_issue_seq();
                if self.live_execution_enabled
                    && self.is_running()
                    && self.risk_gate.account_reconcile_blocking()
                {
                    let _ = self.try_reconcile_account_recovery_if_needed().await;
                }
                if self.risk_gate.orphan_open_order_count() > 0 {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        format!(
                            "External orphan open orders must be reconciled before resuming (reason=orphan_open_orders count={})",
                            self.risk_gate.orphan_open_order_count()
                        ),
                    ));
                }
                if self.risk_gate.orphan_reconcile_required() && !self.can_defer_parked_resume() {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        "Venue open-order orphan reconciliation has not completed; cannot resume opening orders while reconciliation is pending.",
                    ));
                }
                if self.risk_gate.restored_reconcile_required() {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        "Post-restore reconciliation has not completed; cannot resume opening orders while reconciliation is pending.",
                    ));
                }
                self.nuke_manager().record_explicit_resume().await?;
                if self.risk_gate.latest_halt_issue_seq() > resume_started_halt_seq
                    || self.is_nuke_in_progress()
                {
                    result.exchange = Some(ExchangeResult::RiskStatus(self.risk_gate.status()));
                    return Ok(result);
                }
                let (status, _outcome) = self.set_risk_paused_async(false).await?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            Action::Nuke {
                all,
                force_close_all,
            } => {
                let scope = if *all {
                    None
                } else if let Some(q) = instrument_query {
                    Some(self.resolve_instrument(q)?.id())
                } else {
                    None
                };
                let report = self
                    .nuke_manager()
                    .execute_nuke_bounded(*all, *force_close_all, scope, self.nuke_inline_wait)
                    .await?;
                result.exchange = Some(ExchangeResult::Nuke(report));
                return Ok(result);
            }
            Action::Query {
                target,
                instrument,
                order_id,
                start_ms,
                end_ms,
                page,
            } => {
                let effective_inst = instrument.as_deref().or(instrument_query);
                match target.as_str() {
                    "instrument" => {
                        let q = effective_inst.ok_or_else(|| {
                            CommandError::new(
                                "instrument_required",
                                "Select an instrument first with `use <symbol>` or run `query instruments`.",
                            )
                        })?;
                        let inst = self.resolve_instrument(q)?;
                        result.exchange =
                            Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
                    }
                    "instruments" => {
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
                        let requested = page.unwrap_or(1).clamp(1, pages);
                        let start = ((requested - 1) * per_page) as usize;
                        let slice = all
                            .into_iter()
                            .skip(start)
                            .take(per_page as usize)
                            .collect();
                        result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                            page: requested,
                            page_size: per_page,
                            total: total as u32,
                            instruments: slice,
                        }));
                    }
                    "status" | "recovery" => {
                        result.exchange = Some(ExchangeResult::RecoveryStatus(
                            self.recovery_status_async().await,
                        ));
                    }
                    "risk" => {
                        result.exchange = Some(ExchangeResult::RiskStatus(self.risk_gate.status()));
                    }
                    "pending" => {
                        result.exchange = Some(ExchangeResult::PendingOrders(
                            self.pending_orders_async().await,
                        ));
                    }
                    "ledger order" | "ledger history" | "ledger fills" => {
                        let scope = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?
                            .map(|i| i.id());
                        result.exchange = Some(match target.as_str() {
                            "ledger order" => {
                                let id = order_id.as_deref().ok_or_else(|| {
                                    CommandError::new("invalid_argument", "Order ID required")
                                })?;
                                ExchangeResult::OrderStatus(
                                    self.query_order_from_cache(id)
                                        .filter(|r| scope.is_none_or(|id| id == r.instrument_id)),
                                )
                            }
                            "ledger history" => ExchangeResult::OrderHistory(
                                self.query_order_history_from_cache(scope),
                            ),
                            _ => ExchangeResult::Fills(
                                self.query_fills_from_cache(scope, *start_ms, *end_ms),
                            ),
                        });
                    }
                    "fills" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let fills = self
                            .query_fills(inst.as_ref().map(Instrument::id), *start_ms, *end_ms)
                            .await?;
                        result.exchange = Some(ExchangeResult::Fills(fills));
                    }
                    "history" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let history = self
                            .query_order_history(inst.as_ref().map(Instrument::id))
                            .await?;
                        result.exchange = Some(ExchangeResult::OrderHistory(history));
                    }
                    "quote" => {
                        let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                        let quote = self.query_quote(&inst).await?;
                        result.quote = Some(quote);
                    }
                    "balance" | "balances" => {
                        let account = self.query_account().await?;
                        result.exchange = Some(ExchangeResult::Account(account));
                    }
                    "positions" => {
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
                    "orders" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let orders =
                            self.query_open_orders_from_cache(inst.as_ref().map(Instrument::id));
                        result.exchange = Some(ExchangeResult::Orders(orders));
                    }
                    "algos" => {
                        let algos = if let Some(mgr) = self.smart_order_manager() {
                            mgr.query_parents(effective_inst)?
                        } else {
                            Vec::new()
                        };
                        result.exchange = Some(ExchangeResult::SmartOrders(algos));
                    }
                    "order" => {
                        let id_str = order_id.as_deref().ok_or_else(|| {
                            CommandError::new("invalid_argument", "Order ID required")
                        })?;
                        let scope = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?
                            .map(|i| i.id());
                        let report = self.query_order_status(id_str, scope).await?;
                        result.exchange = Some(ExchangeResult::OrderStatus(report));
                    }
                    "leverage" => {
                        let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                        let ext = self.require_extension(inst.id().venue)?;
                        let data = timeout(VENUE_QUERY_TIMEOUT, ext.query_active_asset_data(&inst))
                            .await
                            .map_err(|_| {
                                CommandError::new(
                                    "exchange_query_timeout",
                                    "Leverage query timed out",
                                )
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
                    "funding" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let ext = self.require_extension(
                            inst.as_ref().map_or(self.primary_venue, |i| i.id().venue),
                        )?;
                        let rows = timeout(
                            VENUE_QUERY_TIMEOUT,
                            ext.query_funding_history(inst.as_ref(), *start_ms, *end_ms),
                        )
                        .await
                        .map_err(|_| {
                            CommandError::new("exchange_query_timeout", "Funding query timed out")
                        })?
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
                    "twap" => {
                        let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                        let ext = self.require_extension(inst.id().venue)?;
                        let rows =
                            timeout(VENUE_QUERY_TIMEOUT, ext.query_twap_history(&inst, None))
                                .await
                                .map_err(|_| {
                                    CommandError::new(
                                        "exchange_query_timeout",
                                        "TWAP query timed out",
                                    )
                                })?
                                .map_err(venue_err_to_cmd)?;
                        let statuses = crate::engine_adapters::venue_twap_statuses(&rows);
                        self.risk_gate.apply_native_twap_history_statuses(&statuses);
                        self.prune_terminal_strategy_native_twaps(&rows);
                        if self.risk_gate.has_position_sync_targets(inst.id()) {
                            self.sync_terminal_twap_positions(&inst).await;
                        }
                        if self.live_execution_enabled
                            && self.risk_gate.restored_reconcile_required()
                        {
                            let _ = self.try_complete_restored_reconciliation().await;
                        }
                        result.exchange = Some(ExchangeResult::TwapHistory(
                            rows.into_iter()
                                .map(|r| TwapHistoryRow {
                                    twap_id: r.twap_id,
                                    instrument: r.instrument_id,
                                    side: r.side,
                                    size: r.quantity.as_decimal(),
                                    executed_size: r.executed_qty.as_decimal(),
                                    executed_notional: r.executed_notional,
                                    minutes: r.minutes,
                                    reduce_only: r.reduce_only,
                                    randomize: r.randomize,
                                    status: format!("{:?}", r.status).to_lowercase(),
                                    status_description: String::new(),
                                    ts_ms: r.ts_event.as_millis(),
                                })
                                .collect(),
                        ));
                    }
                    other => {
                        return Err(CommandError::new(
                            "unsupported_query",
                            format!("Unsupported live query target {other:?}"),
                        ));
                    }
                }
                return Ok(result);
            }
            _ => {}
        }

        // All mutating trading commands require LiveNode::Running!
        self.require_running()?;

        match &command.action {
            Action::Cancel { order_id } => {
                let ack = self.cancel_order_by_id(order_id.as_str()).await?;
                match ack {
                    ManualActionAck::Confirmed => {
                        result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                            order_id: order_id.to_string(),
                        }));
                    }
                    ManualActionAck::Rejected(reason) => {
                        return Err(CommandError::new("cancel_rejected", reason));
                    }
                }
                return Ok(result);
            }
            Action::CancelAll => {
                let inst_id = instrument_query
                    .map(|q| self.resolve_instrument(q).map(|i| i.id()))
                    .transpose()?;
                let summary = self.cancel_all(inst_id, None).await;
                result.exchange = Some(ExchangeResult::CancelBatch(summary));
                return Ok(result);
            }
            Action::Amend {
                order_id,
                price,
                amount,
            } => {
                self.amend_order_by_id(order_id.as_str(), price.as_ref(), amount.as_ref())
                    .await?;
                return Ok(result);
            }
            Action::Leverage { leverage, mode } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let ext = self.require_extension(inst.id().venue)?;
                let lev = std::num::NonZeroU32::new(*leverage).ok_or_else(|| {
                    CommandError::new("invalid_leverage", "Leverage must be positive")
                })?;
                let cross = !matches!(mode, Some(MarginMode::Isolated));
                ext.set_leverage(&inst, lev, cross)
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
            Action::Margin { mode } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let ext = self.require_extension(inst.id().venue)?;
                let current = ext
                    .query_active_asset_data(&inst)
                    .await
                    .map_err(venue_err_to_cmd)?;
                let lev = std::num::NonZeroU32::new(current.leverage)
                    .unwrap_or(std::num::NonZeroU32::MIN);
                let cross = matches!(mode, MarginMode::Cross);
                ext.set_margin_mode(&inst, lev, cross)
                    .await
                    .map_err(venue_err_to_cmd)?;
                result.exchange =
                    Some(ExchangeResult::MarginSettingsChange(MarginSettingsChange {
                        requested: MarginSettings {
                            leverage: current.leverage,
                            mode: *mode,
                        },
                        observed: None,
                    }));
                return Ok(result);
            }
            Action::IsolatedMargin { add, amount } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let ext = self.require_extension(inst.id().venue)?;
                let lit = amount
                    .literal()
                    .ok_or_else(|| CommandError::new("invalid_input", "Margin amount required"))?;
                let mut dec = Decimal::from_str_exact(lit)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
                if !*add {
                    dec = -dec.abs();
                }
                let money = nautilus_model::types::Money::from_decimal(
                    dec,
                    nautilus_model::types::Currency::USDC(),
                )
                .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
                ext.adjust_isolated_margin(&inst, money)
                    .await
                    .map_err(venue_err_to_cmd)?;
                result.exchange = Some(ExchangeResult::MarginAdjustment(MarginAdjustment {
                    change: money,
                    margin_used: None,
                }));
                return Ok(result);
            }
            Action::NativeTwap {
                side,
                amount,
                minutes,
                randomize,
            } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let qty = if matches!(amount.unit, Unit::Percent | Unit::QuoteAmount) {
                    let quote = self.query_quote(&inst).await?;
                    let percent = amount.unit == Unit::Percent;
                    let sizing = self
                        .sizing_inputs(
                            &inst,
                            None,
                            percent && !command.reduce_only,
                            percent && command.reduce_only,
                        )
                        .await?;
                    let ctx = PlanContext {
                        trader_id: self.trader_id,
                        strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                        instrument: &inst,
                        quote: Some(quote),
                        mark_price: None,
                        available_quote_balance: sizing.balance,
                        open_position_qty: sizing.position,
                        ts_init: get_atomic_clock_realtime().get_time_ns(),
                    };
                    crate::order_planner::resolve_quantity(
                        &ctx,
                        amount,
                        if *side == OrderSide::Buy {
                            quote.ask_price
                        } else {
                            quote.bid_price
                        },
                        command.reduce_only,
                    )?
                } else {
                    let lit = amount.literal().ok_or_else(|| {
                        CommandError::new("invalid_input", "TWAP amount required")
                    })?;
                    let qty_dec = Decimal::from_str_exact(lit)
                        .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
                    inst.try_make_qty_from_decimal(qty_dec, Some(true))
                        .map_err(|e| CommandError::new("invalid_input", e.to_string()))?
                };
                let placed = self
                    .execute_native_twap(
                        &inst,
                        *side,
                        qty,
                        *minutes,
                        *randomize,
                        command.reduce_only,
                        None,
                    )
                    .await
                    .map_err(super::reconciliation::native_twap_diagnostic)?;
                result.exchange = Some(ExchangeResult::TwapPlaced(placed));
                return Ok(result);
            }
            Action::CancelAlgo { parent_id } => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not active on this node",
                    )
                })?;
                let summary = mgr.cancel_parent(parent_id).await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
                return Ok(result);
            }
            Action::Chase { .. } | Action::Swarm { .. } | Action::Twap { .. } => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not active on this node",
                    )
                })?;
                let summary = mgr.submit_command(command, instrument_query).await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
                return Ok(result);
            }
            Action::CancelTwap { twap_id } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let cancel = self.execute_cancel_native_twap(&inst, *twap_id).await?;
                result.exchange = Some(ExchangeResult::TwapCancel(cancel));
                return Ok(result);
            }
            Action::ResolveTwap {
                attempt_seq,
                twap_id,
            } => {
                let status = self
                    .resolve_unknown_native_twap(*attempt_seq, *twap_id, instrument_query)
                    .await?;
                result.exchange = Some(ExchangeResult::RecoveryStatus(status));
                return Ok(result);
            }
            Action::CloseAll => {
                let inst = instrument_query
                    .map(|q| self.resolve_instrument(q))
                    .transpose()?;
                let batch = self.close_all_positions(inst.as_ref(), cancel).await?;
                result.exchange = Some(ExchangeResult::CloseBatch(batch));
                return Ok(result);
            }
            _ => {}
        }

        // Standard order submission via OrderPlanner -> RiskAdmissionGate -> VeloManualDesk!
        let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
        if self.paper_manual_quotes {
            // The permanent desk keeps its own acquisition after the IPC command
            // returns, while Nautilus shares the underlying venue subscription.
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new("internal", "VeloManualDesk strategy is not registered")
            })?;
            desk.pin_paper_quotes(inst.id());
        }
        let live_close =
            self.live_execution_enabled && matches!(command.action, Action::Close { .. });
        if live_close && is_cancelled(&cancel) {
            return Err(close_disconnected_error());
        }
        // A second UI may have used margin or changed the position since the last
        // background snapshot. Resolve percentage sizes from the account at planning time.
        let percent = match &command.action {
            Action::Market { amount, .. }
            | Action::Limit { amount, .. }
            | Action::Scale { amount, .. }
            | Action::TrailingStop { amount, .. }
            | Action::Take { amount, .. }
            | Action::Stop {
                amount: Some(amount),
                ..
            } => amount.unit == Unit::Percent,
            _ => false,
        };
        let needs_position = live_close
            || self.live_execution_enabled
                && (matches!(
                    command.action,
                    Action::Protect { .. } | Action::Stop { amount: None, .. }
                ) || percent && command.reduce_only);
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
            inputs = self.sizing_inputs(&inst, None, percent && !command.reduce_only, needs_position) => inputs?,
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

        let planned = OrderPlanner::plan(command, &plan_ctx)?;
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
                            format!(
                                "Order submission timed out waiting for acknowledgment (client_order_id={cid})"
                            ),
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

    /// Resolves the manual-desk-owned open position ID when `order` is `reduce_only`.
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
        let rx = desk
            .submit_manual_order(order, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?;
        Ok(rx)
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
        let rxs = desk
            .submit_manual_order_list(orders, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?;
        Ok(rxs)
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
                .ok_or_else(|| {
                    CommandError::new("order_not_found", format!("Order {id} not found"))
                })?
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
        instance: Option<&crate::bridge::StrategyInstanceIdentity>,
    ) -> CancelBatchResult {
        // Snapshot the exact orders and keep their command IDs for denial/rejection correlation.
        let mut pending = HashMap::new();
        let mut receivers = Vec::new();
        let now = get_atomic_clock_realtime().get_time_ns();
        let cancels_by_instrument = {
            let cache = self.cache.borrow();
            let mut by_inst: HashMap<InstrumentId, Vec<CancelOrder>> = HashMap::new();
            for order in cache.orders_open(
                None,
                instrument_id.as_ref(),
                instance.map(|s| &s.owner_strategy_id),
                Some(&self.account_id),
                None,
            ) {
                let cid = order.client_order_id();
                if instance
                    .is_some_and(|s| self.order_instance_stamps.borrow().get(&cid) != Some(s))
                {
                    continue;
                }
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
                    // The engine applies lifecycle events before publishing them. A later
                    // cancel rejection may be discarded once the order has become terminal.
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
                    instance.map_or_else(
                        || StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                        |s| s.owner_strategy_id,
                    ),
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

        let mut result = CancelBatchResult {
            canceled: 0,
            rejected: 0,
            unknown: 0,
            not_sent: 0,
            omitted: 0,
            items: Vec::with_capacity(receivers.len()),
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
            result.items.push(CancelBatchItem {
                order_id: cid.to_string(),
                status,
                message,
            });
        }
        result
    }

    async fn amend_order_by_id(
        &self,
        id: &str,
        price_expr: Option<&velo_command::dsl::Expr>,
        amount_expr: Option<&velo_command::dsl::Expr>,
    ) -> Result<(), CommandError> {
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
                .ok_or_else(|| {
                    CommandError::new("order_not_found", format!("Order {id} not found"))
                })?;
            let inst = cache
                .instrument(&order.instrument_id())
                .cloned()
                .ok_or_else(|| {
                    CommandError::new("unknown_instrument", "Instrument not in cache")
                })?;
            (order, inst)
        };

        let new_price = price_expr
            .and_then(|e| e.literal())
            .map(|s| {
                Decimal::from_str_exact(s)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    .and_then(|d| {
                        instrument
                            .try_make_price_from_decimal(d)
                            .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    })
            })
            .transpose()?;

        let new_qty = amount_expr
            .and_then(|e| e.literal())
            .map(|s| {
                Decimal::from_str_exact(s)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    .and_then(|d| {
                        instrument
                            .try_make_qty_from_decimal(d, Some(true))
                            .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    })
                    .and_then(|remaining| amendment_total_quantity(&order, remaining))
            })
            .transpose()?;

        let effective_price = new_price
            .or_else(|| order.price())
            .or_else(|| order.trigger_price())
            .map_or(Decimal::ZERO, |p| p.as_decimal());
        let effective_leaves = new_qty.map_or_else(
            || order.leaves_qty().as_decimal(),
            |q| (q.as_decimal() - order.filled_qty().as_decimal()).max(Decimal::ZERO),
        );
        let amend_cid = order.client_order_id();
        let quote = self.query_quote(&instrument).await.ok();
        let amend_token = {
            let book = self.order_book_freshness(instrument.id(), quote);
            let cache = self.cache.borrow();
            self.risk_gate.reserve_amend_overlap_with_token(
                &cache,
                amend_cid,
                instrument.id(),
                order.order_side(),
                effective_leaves,
                effective_price,
                order.is_reduce_only(),
                Some(&book),
            )?
        };

        let rx = {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = match try_get_actor_unchecked::<VeloManualDesk>(&key) {
                Some(desk) => desk,
                None => {
                    self.risk_gate
                        .release_amend_overlap_token(&amend_cid, amend_token);
                    return Err(CommandError::new(
                        "internal",
                        "VeloManualDesk strategy is not registered",
                    ));
                }
            };
            match desk.modify_manual_order(&order, new_qty, new_price, None, None) {
                Ok(rx) => rx,
                Err(e) => {
                    self.risk_gate
                        .release_amend_overlap_token(&amend_cid, amend_token);
                    return Err(CommandError::new("amend_failed", e.to_string()));
                }
            }
        };

        match timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("amend_timeout", "Amend timed out"))?
            .map_err(|_| CommandError::new("amend_timeout", "Amend channel closed"))?
        {
            ManualActionAck::Confirmed => {
                self.risk_gate
                    .release_amend_overlap_token(&amend_cid, amend_token);
                Ok(())
            }
            ManualActionAck::Rejected(reason) => {
                self.risk_gate
                    .release_amend_overlap_token(&amend_cid, amend_token);
                Err(CommandError::new("amend_rejected", reason))
            }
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

    // The manual desk acknowledges an order once, often at Accepted. An IOC may already
    // have filled by the time this task resumes, or the fills may follow in another frame.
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
                Some(batch_deadline) => {
                    batch_deadline.min(Instant::now() + self.close_receipt_wait)
                }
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
                // Bounded wait only. A missing terminal event must never imply a fill or trigger a retry.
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
        let mut tier0_bytes: usize = 0;
        let mut has_incomplete_non_tier0 = false;
        while let Some((inst, pos_side, size)) = targets.next() {
            if is_cancelled(&cancel) {
                mark_unsubmitted(
                    &mut items,
                    Some(inst.id()),
                    targets,
                    close_disconnected_error(),
                );
                break;
            }
            if Instant::now() >= deadline {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, close_deadline_error());
                break;
            }
            if !can_fit_next_close_submission(tier0_bytes, targets.len(), has_incomplete_non_tier0)
            {
                mark_unsubmitted(
                    &mut items,
                    Some(inst.id()),
                    targets,
                    close_response_budget_error(),
                );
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
                mark_unsubmitted(
                    &mut items,
                    Some(inst.id()),
                    targets,
                    close_disconnected_error(),
                );
                break;
            }
            if Instant::now() >= deadline {
                mark_unsubmitted(&mut items, Some(inst.id()), targets, close_deadline_error());
                break;
            }

            let close_cmd = CompiledCommand {
                account_scope: false,
                action: Action::Close { amount: None },
                instrument: Some(inst.id().to_string()),
                condition: None,
                dependencies: vec![],
                required_capabilities: vec![],
                edge: false,
                reduce_only: true,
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
            match OrderPlanner::plan(&close_cmd, &plan_ctx) {
                Ok(PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                }) => {
                    // Enforce the same per-leg submit rate quota as single `close` orders (while
                    // `reduce_only: true` continues to bypass pause / opening exposure limits).
                    let gate_result = {
                        let cache = self.cache.borrow();
                        self.risk_gate.admit_with_leg_count(&cache, &risk, 1)
                    };
                    if let Err(err) = gate_result {
                        has_incomplete_non_tier0 = true;
                        items.push(CloseBatchItem {
                            instrument: inst.id(),
                            outcome: CloseBatchOutcome::Failed(err),
                        });
                        continue;
                    }
                    if is_cancelled(&cancel) {
                        mark_unsubmitted(
                            &mut items,
                            Some(inst.id()),
                            targets,
                            close_disconnected_error(),
                        );
                        break;
                    }
                    if Instant::now() >= deadline {
                        mark_unsubmitted(
                            &mut items,
                            Some(inst.id()),
                            targets,
                            close_deadline_error(),
                        );
                        break;
                    }
                    if !can_fit_next_close_submission(
                        tier0_bytes,
                        targets.len(),
                        has_incomplete_non_tier0,
                    ) {
                        mark_unsubmitted(
                            &mut items,
                            Some(inst.id()),
                            targets,
                            close_response_budget_error(),
                        );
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
                                        format!(
                                            "Close order {cid} was submitted before client disconnected; verify with 'query order {cid}'"
                                        ),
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
                                            format!(
                                                "Close order {cid} acknowledgment channel closed; verify with 'query order {cid}'"
                                            ),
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
                                            format!(
                                                "Close order {cid} timed out awaiting confirmation; verify with 'query order {cid}'"
                                            ),
                                        ))
                                    }
                                }
                            }
                        }
                        Err(e) => CloseBatchOutcome::Failed(e),
                    };
                    let item = CloseBatchItem {
                        instrument: inst.id(),
                        outcome,
                    };
                    if matches!(
                        item.outcome,
                        CloseBatchOutcome::Submitted(_) | CloseBatchOutcome::Unknown(_)
                    ) {
                        tier0_bytes = tier0_bytes.saturating_add(
                            serde_json::to_vec(&item)
                                .map_or(CLOSE_BATCH_NEXT_RECEIPT_RESERVE, |bytes| bytes.len() + 1),
                        );
                    } else if item.outcome.is_incomplete() {
                        has_incomplete_non_tier0 = true;
                    }
                    items.push(item);
                    if let Some(reason) = stop_reason {
                        mark_unsubmitted(&mut items, None, targets, reason);
                        break;
                    }
                }
                Ok(_) => {
                    has_incomplete_non_tier0 = true;
                    items.push(CloseBatchItem {
                        instrument: inst.id(),
                        outcome: CloseBatchOutcome::Failed(CommandError::new(
                            "internal",
                            "Unexpected close plan shape",
                        )),
                    });
                }
                Err(e) => {
                    has_incomplete_non_tier0 = true;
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

const CLOSE_BATCH_ENVELOPE_RESERVE: usize = 2048;
const CLOSE_BATCH_NEXT_RECEIPT_RESERVE: usize = 1536;
const CLOSE_BATCH_SENTINEL_RESERVE: usize = 512;

fn can_fit_next_close_submission(
    tier0_bytes: usize,
    remaining_after_current: usize,
    has_incomplete_non_tier0: bool,
) -> bool {
    let sentinel_reserve = if remaining_after_current > 0 || has_incomplete_non_tier0 {
        CLOSE_BATCH_SENTINEL_RESERVE
    } else {
        0
    };
    CLOSE_BATCH_ENVELOPE_RESERVE
        .saturating_add(tier0_bytes)
        .saturating_add(CLOSE_BATCH_NEXT_RECEIPT_RESERVE)
        .saturating_add(sentinel_reserve)
        <= MAX_FRAME_BYTES
}

fn close_response_budget_error() -> CommandError {
    CommandError::new(
        CLOSE_UNSUBMITTED_RESPONSE_BUDGET_CODE,
        "Close batch IPC response frame budget reached before submission; order was not submitted",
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
