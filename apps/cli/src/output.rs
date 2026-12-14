use std::{
    fmt::Display,
    io::{self, Write},
};

use nautilus_model::{events::AccountState, reports::OrderStatusReport, types::Money};
use velo_command::{
    dsl::{Action, MarginMode},
    protocol::{
        AccountConnectionStatus, AttachedProtectionState, CancelBatchResult, CancelBatchStatus,
        CloseBatchOutcome, CloseBatchResult, CommandResult, DaemonExecutionMode, DaemonInfo,
        DbHealthSummary, ExchangeResult, InstrumentInfo, MarketProduct, NukeReport,
        NukeStatusSummary, NukeTaskState, ProtectedEntryResult, ProtectionKind, RecoveryState,
        RecoveryStatus, ReplayStatus, ScaleOrderOutcome, ScaleResult, SmartOrderSummary,
        TwapHistoryRow, is_unsubmitted_close_error,
    },
    strategy::StrategyStatus,
};

pub fn write_result(output: &mut impl Write, result: &CommandResult) -> io::Result<()> {
    if (result.market_estimate.is_some()
        || matches!(&result.command.action, Action::Query { target, .. } if target == "quote"))
        && let Some(quote) = result.quote
    {
        table(
            output,
            "Quote",
            [
                "Instrument",
                "Bid",
                "Bid Size",
                "Ask",
                "Ask Size",
                "Time (ns)",
            ],
            [[
                quote.instrument_id.to_string(),
                quote.bid_price.to_string(),
                quote.bid_size.to_string(),
                quote.ask_price.to_string(),
                quote.ask_size.to_string(),
                quote.ts_event.to_string(),
            ]],
            "",
        )?;
    }
    if let Some(limit) = &result.limit {
        table(
            output,
            "Limit Order Estimate",
            ["Instrument", "Limit Price", "Quantity", "Notional"],
            [[
                limit.instrument.to_string(),
                limit.limit_price.to_string(),
                limit.quantity.to_string(),
                limit.notional.to_string(),
            ]],
            "",
        )?;
    }
    if let Some(market) = &result.market_estimate {
        table(
            output,
            "Market Order Estimate",
            ["Reference Price", "Quantity", "Notional"],
            [[
                market.reference_price.to_string(),
                market.quantity.to_string(),
                market.notional.to_string(),
            ]],
            "",
        )?;
    }
    if let Some(exchange) = &result.exchange {
        write_exchange(output, exchange)?;
    }
    Ok(())
}

pub(crate) fn write_daemon_status(output: &mut impl Write, info: &DaemonInfo) -> io::Result<()> {
    let mut rows = vec![
        field("Environment", info.environment),
        field("Status", "running"),
        field("PID", info.pid),
        field(
            "Execution",
            match info.execution_mode() {
                DaemonExecutionMode::Live => "LIVE",
                DaemonExecutionMode::ReadOnly => "read-only",
                DaemonExecutionMode::Simulated => "simulated",
            },
        ),
        field("Offline", info.offline),
        field("Book Feed", &info.book_feed),
        field("Log Path", info.log_path.as_deref().unwrap_or("external")),
    ];
    if let Some(rate) = &info.max_order_submit_rate {
        rows.push(field("Max Order Submit Rate", rate));
    }
    if let Some(rate) = &info.max_order_modify_rate {
        rows.push(field("Max Order Modify Rate", rate));
    }
    if let Some(inflight) = info.ws_action_inflight {
        rows.push(field("WS Action Inflight", inflight));
    }
    if let Some(limit) = info.max_order_notional {
        rows.push(field("Max Order Notional", limit));
    }
    if let Some(limit) = info.max_market_exposure {
        rows.push(field("Max Market Exposure", limit));
    }
    if let Some(limit) = info.max_account_exposure {
        rows.push(field("Max Account Exposure", limit));
    }
    if let Some(bps) = info.max_adverse_price_bps {
        rows.push(field("Max Adverse Price (bps)", bps));
    }
    if let Some(bps) = info.max_spread_bps {
        rows.push(field("Max Spread (bps)", bps));
    }
    if let Some(db) = &info.db_health {
        push_db_health_rows(&mut rows, db);
    }
    table(output, "Daemon Status", ["Field", "Value"], rows, "")
}

fn push_db_health_rows(rows: &mut Vec<[String; 2]>, db: &DbHealthSummary) {
    rows.push(field(
        "DB Schema",
        format!("v{}/v{}", db.schema_version, db.expected_schema_version),
    ));
    rows.push(field("DB Owner Epoch", db.owner_epoch));
    rows.push(field(
        "DB Integrity",
        if db.integrity_ok { "ok" } else { "failed" },
    ));
    rows.push(field("DB Writable", db.writable));
    if db.restored_requires_reconcile {
        rows.push(field("DB Restored Reconcile", "required"));
    }
    if let Some(ts) = db.last_backup_ms {
        rows.push(field("DB Last Backup (ms)", ts));
    }
}

fn write_account_connection(
    output: &mut impl Write,
    status: &AccountConnectionStatus,
) -> io::Result<()> {
    let mode = if status.connected {
        "LIVE"
    } else {
        "read-only"
    };
    let state = match (status.connected, status.already_in_state) {
        (true, true) => "Already connected",
        (true, false) => "Connected",
        (false, true) => "Already read-only",
        (false, false) => "Disconnected",
    };
    let mut rows = vec![
        field("Environment", status.environment),
        field("Mode", mode),
        field("State", state),
    ];
    if let Some(account_id) = &status.account_id {
        rows.push(field("Account ID", account_id));
    }
    if let Some(inflight) = status.ws_action_inflight {
        rows.push(field("WS Action Inflight", inflight));
    }
    if status.connected || status.max_order_notional.is_some() {
        rows.push(field(
            "Max Order Notional",
            status
                .max_order_notional
                .map_or_else(|| "Not configured".into(), |limit| limit.to_string()),
        ));
    }
    if status.connected || status.max_market_exposure.is_some() {
        rows.push(field(
            "Max Market Exposure",
            status
                .max_market_exposure
                .map_or_else(|| "Not configured".into(), |limit| limit.to_string()),
        ));
    }
    if status.connected || status.max_account_exposure.is_some() {
        rows.push(field(
            "Max Account Exposure",
            status
                .max_account_exposure
                .map_or_else(|| "Not configured".into(), |limit| limit.to_string()),
        ));
    }
    if let Some(bps) = status.max_adverse_price_bps {
        rows.push(field("Max Adverse Price (bps)", bps));
    }
    if let Some(bps) = status.max_spread_bps {
        rows.push(field("Max Spread (bps)", bps));
    }
    if let Some(db) = &status.db {
        push_db_health_rows(&mut rows, db);
    }
    table(output, "Account Connection", ["Field", "Value"], rows, "")
}

fn write_service_status(
    output: &mut impl Write,
    status: &RecoveryStatus,
    db: Option<&DbHealthSummary>,
) -> io::Result<()> {
    let state = match status.state {
        RecoveryState::Disabled => "Disabled",
        RecoveryState::Initializing => "Initializing",
        RecoveryState::Ready => "Ready",
        RecoveryState::WaitingForReconciliation => "Waiting for reconciliation",
    };
    let mut rows = vec![
        field("Recovery State", state),
        field("Account Configured", status.account_configured),
        field("Execution Connected", status.execution_connected),
        field("Unconfirmed Orders", status.pending_count),
        field("Unconfirmed Native Orders", status.native_unconfirmed_count),
        field(
            "Last Recovery Error",
            optional(status.last_error.as_deref()),
        ),
    ];
    if status.orphan_open_order_count > 0 {
        rows.push(field("Orphan Open Orders", status.orphan_open_order_count));
    }
    if let Some(db) = db {
        push_db_health_rows(&mut rows, db);
    }
    if let Some(nuke) = &status.nuke_task {
        push_nuke_status_rows(&mut rows, nuke);
    }
    table(output, "Service Status", ["Field", "Value"], rows, "")
}

fn nuke_state_label(state: NukeTaskState) -> &'static str {
    match state {
        NukeTaskState::Latched => "Latched",
        NukeTaskState::FreezingParticipants => "Freezing Participants",
        NukeTaskState::Canceling => "Canceling Orders",
        NukeTaskState::ReconcilingFills => "Reconciling Fills",
        NukeTaskState::Reducing => "Reducing Positions",
        NukeTaskState::Verifying => "Verifying",
        NukeTaskState::CompletedLatched => "Completed (Latched)",
        NukeTaskState::HaltedForManualReview => "Halted for Manual Review",
    }
}

fn push_nuke_status_rows(rows: &mut Vec<[String; 2]>, nuke: &NukeStatusSummary) {
    rows.push(field("Nuke Task ID", &nuke.task_id));
    rows.push(field("Nuke State", nuke_state_label(nuke.state)));
    rows.push(field(
        "Nuke Mode",
        if nuke.force_close_all {
            "force-close-all"
        } else {
            "conservative (Velo-only)"
        },
    ));
    rows.push(field("Nuke Latched", nuke.latched));
    if nuke.external_order_count > 0 {
        rows.push(field("Nuke External Orders", nuke.external_order_count));
    }
    if nuke.residual_position_count > 0 {
        rows.push(field(
            "Nuke Residual Positions",
            nuke.residual_position_count,
        ));
    }
    if !nuke.failure_reasons.is_empty() {
        rows.push(field("Nuke Notes", nuke.failure_reasons.join("; ")));
    }
}

pub(crate) fn write_replay_status(
    output: &mut impl Write,
    status: &ReplayStatus,
) -> io::Result<()> {
    let job = status
        .job_id
        .map_or_else(|| "-".to_owned(), |id| id.to_string());
    let time = status
        .time_ms
        .map_or_else(|| "-".to_owned(), |time| time.to_string());
    writeln!(
        output,
        "  Replay {} | Job {job} | Frames {} | Market time (ms) {time}",
        status.state.as_str(),
        status.frames
    )?;
    let configured = status.configured_initial_balance.map_or_else(
        || "unset".to_owned(),
        |balance| balance.as_decimal().to_string(),
    );
    writeln!(output, "  Configured account | Balance (USDC) {configured}")?;
    if let Some(balance) = status.job_initial_balance {
        writeln!(
            output,
            "  Job account | Balance (USDC) {} | Initial position flat",
            balance.as_decimal()
        )?;
    }
    if let Some(error) = &status.error {
        writeln!(output, "  Error  {error}")?;
    }
    Ok(())
}

fn write_exchange(output: &mut impl Write, exchange: &ExchangeResult) -> io::Result<()> {
    match exchange {
        ExchangeResult::Instrument(info) => {
            write_instruments(output, "Instrument", std::slice::from_ref(info))
        }
        ExchangeResult::Instruments(page) => {
            let page_count = page.total.div_ceil(page.page_size.max(1)).max(1);
            let title = format!(
                "Instruments (page {} of {page_count}, {} total)",
                page.page, page.total
            );
            write_instruments(output, &title, &page.instruments)
        }
        ExchangeResult::RecoveryStatus(status) => {
            write_service_status(output, status, status.db.as_ref())
        }
        ExchangeResult::AccountConnection(status) => write_account_connection(output, status),
        ExchangeResult::RiskStatus(status) => {
            let mut rows = vec![
                field("Trading Pause", if status.paused { "On" } else { "Off" }),
                field("Limit Currency", "Instrument quote currency"),
                field(
                    "Max Order Notional",
                    status
                        .max_order_notional
                        .map_or_else(|| "Not configured".into(), |limit| limit.to_string()),
                ),
                field(
                    "Max Market Exposure",
                    status
                        .max_market_exposure
                        .map_or_else(|| "Not configured".into(), |limit| limit.to_string()),
                ),
                field(
                    "Max Account Exposure",
                    status
                        .max_account_exposure
                        .map_or_else(|| "Not configured".into(), |limit| limit.to_string()),
                ),
            ];
            if let Some(bps) = status.max_adverse_price_bps {
                rows.push(field("Max Adverse Price (bps)", bps));
            }
            if let Some(bps) = status.max_spread_bps {
                rows.push(field("Max Spread (bps)", bps));
            }
            table(output, "Trading Risk", ["Field", "Value"], rows, "")?;
            if status.max_adverse_price_bps.is_some() {
                writeln!(
                    output,
                    "  {}",
                    velo_command::protocol::NATIVE_TWAP_PRICE_NOTICE
                )?;
            }
            Ok(())
        }
        ExchangeResult::PendingOrders(pending) => {
            let title = format!(
                "Pending Orders ({} of {} shown)",
                pending.orders.len(),
                pending.total
            );
            table(
                output,
                &title,
                ["Request ID", "CLOID", "Instrument", "Intent"],
                pending.orders.iter().map(|order| {
                    [
                        order.request_id.clone(),
                        optional(order.cloid.as_deref()),
                        optional(order.instrument.as_deref()),
                        order.intent.clone(),
                    ]
                }),
                "No unconfirmed submissions",
            )?;
            if pending.orders.iter().any(|order| order.cloid.is_none()) {
                writeln!(
                    output,
                    "  For a request without a CLOID, use 'query twap' in its market or check 'query history for <symbol>' before submitting again."
                )?;
            }
            Ok(())
        }
        ExchangeResult::StrategyRuns(runs) => write_strategy_runs(output, runs),
        ExchangeResult::StrategyCommands(commands) => table(
            output,
            "Strategy Commands",
            [
                "Run ID",
                "Strategy",
                "Version",
                "Command",
                "Args",
                "Description",
            ],
            commands.iter().map(|entry| {
                let args = if entry.command.args.is_empty() {
                    "-".to_owned()
                } else {
                    entry
                        .command
                        .args
                        .iter()
                        .map(|(k, v)| {
                            let req = if v.required { "*" } else { "" };
                            format!("{k}{req}:{:?}", v.arg_type).to_ascii_lowercase()
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                [
                    entry.run_id.clone(),
                    entry.strategy.clone(),
                    entry.version.clone(),
                    entry.command.name.clone(),
                    args,
                    optional(entry.command.description.as_deref()),
                ]
            }),
            "No registered strategy commands",
        ),
        ExchangeResult::StrategyCommandResult(exec) => {
            let rendered_data = serde_json::to_string(&exec.data).unwrap_or_else(|_| "null".into());
            table(
                output,
                "Strategy Command Result",
                ["Field", "Value"],
                [
                    field("Run ID", &exec.run_id),
                    field("Version", &exec.version),
                    field("Command", &exec.command),
                    field("Data", rendered_data),
                ],
                "",
            )?;
            if !exec.logs.is_empty() {
                table(
                    output,
                    "Command Logs",
                    ["Log"],
                    exec.logs.iter().map(|line| [line.clone()]),
                    "",
                )?;
            }
            Ok(())
        }
        ExchangeResult::StrategyHandover(handover) => table(
            output,
            "Strategy Handover",
            ["Field", "Value"],
            [
                field("From Run ID", &handover.from_run_id),
                field("To Run ID", &handover.to_run_id),
                field("Instrument", handover.instrument_id),
                field("Old Epoch", handover.old_run_epoch),
                field("New Epoch", handover.new_run_epoch),
                field("Canceled Orders", handover.canceled_orders),
            ],
            "",
        ),
        ExchangeResult::ReplayStatus(status) => write_replay_status(output, status),
        ExchangeResult::Order(report) => write_order(output, "Order Receipt", report),
        ExchangeResult::OrderBatch(batch) => table(
            output,
            "Order Batch Receipt",
            [
                "Instrument",
                "Accepted",
                "Filled",
                "Denied",
                "Rejected",
                "Unknown",
            ],
            [[
                batch.instrument.to_string(),
                batch.accepted.to_string(),
                batch.filled.to_string(),
                batch.denied.to_string(),
                batch.rejected.to_string(),
                batch.unknown.to_string(),
            ]],
            "",
        ),
        ExchangeResult::Scale(result) => write_scale(output, result),
        ExchangeResult::ProtectedEntry(result) => write_protected_entry(output, result),
        ExchangeResult::Amend(receipt) => table(
            output,
            "Amend Receipt",
            [
                "Original Order ID",
                "Client Order ID",
                "Limit Price",
                "New Quantity",
            ],
            [[
                receipt.order_id.clone(),
                receipt.cloid.clone(),
                receipt.limit_price.to_string(),
                optional(receipt.quantity),
            ]],
            "",
        ),
        ExchangeResult::Cancel(cancel) => table(
            output,
            "Cancel Receipt",
            ["Order ID", "Status"],
            [[cancel.order_id.clone(), "CANCELED".into()]],
            "",
        ),
        ExchangeResult::CancelBatch(batch) => write_cancel_batch(output, batch),
        ExchangeResult::CloseBatch(batch) => write_close_batch(output, batch),
        ExchangeResult::Nuke(report) => write_nuke_report(output, report),
        ExchangeResult::TwapPlaced(receipt) => {
            table(
                output,
                "TWAP Order Receipt",
                ["Field", "Value"],
                [
                    field("TWAP ID", receipt.twap_id),
                    field("Instrument", receipt.instrument),
                    field("Side", receipt.side),
                    field("Quantity", receipt.quantity),
                    field("Minutes", receipt.minutes),
                    field("Randomize", receipt.randomize),
                    field("Reduce Only", receipt.reduce_only),
                    field("Status", "RUNNING"),
                ],
                "",
            )?;
            writeln!(output, "  {}", receipt.price_protection)
        }
        ExchangeResult::TwapHistory(history) => write_twap_history(output, history),
        ExchangeResult::TwapCancel(receipt) => table(
            output,
            "TWAP Cancel Receipt",
            ["TWAP ID", "Status"],
            [[receipt.twap_id.to_string(), "CANCELED".into()]],
            "",
        ),
        ExchangeResult::SmartOrder(summary) => write_smart_order(output, summary),
        ExchangeResult::SmartOrders(summaries) => write_smart_orders(output, summaries),
        ExchangeResult::TrailingStopPlaced(receipt) => {
            let retracement = receipt.retracement_percent.map_or_else(
                || optional(receipt.retracement_price),
                |percent| format!("{percent}%"),
            );
            table(
                output,
                "Trailing Stop Receipt",
                ["Field", "Value"],
                [
                    field("Order ID", receipt.order_id),
                    field("Instrument", receipt.instrument),
                    field("Side", receipt.side),
                    field("Quantity", receipt.quantity),
                    field("Retracement", retracement),
                    field("Activation Price", optional(receipt.activation_price)),
                    field("Reduce Only", receipt.reduce_only),
                    field("Status", "ACCEPTED"),
                ],
                "",
            )
        }
        ExchangeResult::Orders(orders) => {
            write_orders(output, "Open Orders", orders, "No open orders")
        }
        ExchangeResult::OrderHistory(orders) => {
            write_orders(output, "Order History", orders, "No order history")
        }
        ExchangeResult::Protection(legs) => table(
            output,
            "Protection Orders",
            [
                "Leg",
                "Client Order ID",
                "Order ID",
                "Status",
                "Trigger",
                "Quantity",
                "Message",
            ],
            legs.iter().map(|leg| {
                let order = leg.order.as_ref();
                let status = match (&leg.error, order) {
                    (Some(error), _) => error.code.clone(),
                    (_, Some(order)) => order.order_status.to_string(),
                    (None, None) => "UNKNOWN".into(),
                };
                [
                    protection_name(leg.kind).into(),
                    leg.cloid.clone(),
                    optional(order.map(|report| report.venue_order_id)),
                    status,
                    optional(
                        leg.trigger_price
                            .or_else(|| order.and_then(|report| report.trigger_price)),
                    ),
                    optional(order.map(|report| {
                        if report.quantity.is_zero() {
                            "Full position".to_string()
                        } else {
                            report.quantity.to_string()
                        }
                    })),
                    optional(leg.error.as_ref().map(|error| error.message.as_str())),
                ]
            }),
            "No protection orders",
        ),
        ExchangeResult::Fills(fills) => table(
            output,
            "Recent Fills",
            [
                "Instrument",
                "Order ID",
                "Trade ID",
                "Side",
                "Quantity",
                "Price",
                "Fee",
                "Time (ns)",
            ],
            fills.iter().map(|fill| {
                [
                    fill.instrument_id.to_string(),
                    fill.venue_order_id.to_string(),
                    fill.trade_id.to_string(),
                    fill.order_side.to_string(),
                    fill.last_qty.to_string(),
                    fill.last_px.to_string(),
                    fill.commission.to_string(),
                    fill.ts_event.to_string(),
                ]
            }),
            "No fills",
        ),
        ExchangeResult::Funding(payments) => table(
            output,
            "Funding Payments",
            ["Time (ms)", "Position Size", "Funding Rate", "Payment"],
            payments.iter().map(|payment| {
                [
                    payment.ts_ms.to_string(),
                    payment.position_size.to_string(),
                    optional(
                        payment
                            .funding_rate
                            .checked_mul(100.into())
                            .map(|rate| format!("{}%", rate.normalize())),
                    ),
                    payment.amount.to_string(),
                ]
            }),
            "No funding payments",
        ),
        ExchangeResult::Positions(positions) => table(
            output,
            "Positions",
            ["Instrument", "Side", "Quantity", "Avg Open", "Liquidation"],
            positions.iter().map(|position| {
                [
                    position.instrument_id.to_string(),
                    position.position_side.to_string(),
                    position.quantity.to_string(),
                    optional(position.avg_px_open),
                    optional(position.liquidation_price),
                ]
            }),
            "No open positions",
        ),
        ExchangeResult::PositionDetails(positions) => table(
            output,
            "Positions",
            [
                "Instrument",
                "Side",
                "Quantity",
                "Avg Open",
                "Mark",
                "Unrealized P&L",
                "Liquidation",
                "Margin Mode",
                "Leverage",
                "Margin Used",
            ],
            positions.iter().map(|detail| {
                let position = &detail.position;
                [
                    position.instrument_id.to_string(),
                    position.position_side.to_string(),
                    position.quantity.to_string(),
                    optional(position.avg_px_open),
                    optional(detail.mark_price),
                    optional(detail.unrealized_pnl),
                    optional(position.liquidation_price),
                    optional(detail.mode.map(margin_mode)),
                    optional(detail.leverage.map(|leverage| format!("{leverage}x"))),
                    optional(detail.margin_used),
                ]
            }),
            "No open positions",
        ),
        ExchangeResult::MarginSettings(settings) => table(
            output,
            "Margin Settings",
            ["Margin Mode", "Leverage"],
            [[
                margin_mode(settings.mode).into(),
                format!("{}x", settings.leverage),
            ]],
            "",
        ),
        ExchangeResult::MarginSettingsChange(change) => table(
            output,
            "Margin Settings Receipt",
            [
                "Requested Mode",
                "Requested Leverage",
                "Observed Mode",
                "Observed Leverage",
                "Readback",
            ],
            [[
                margin_mode(change.requested.mode).into(),
                format!("{}x", change.requested.leverage),
                optional(change.observed.map(|settings| margin_mode(settings.mode))),
                optional(
                    change
                        .observed
                        .map(|settings| format!("{}x", settings.leverage)),
                ),
                if change.observed == Some(change.requested) {
                    "Confirmed".into()
                } else {
                    "Pending".into()
                },
            ]],
            "",
        ),
        ExchangeResult::MarginAdjustment(adjustment) => table(
            output,
            "Isolated Margin Receipt",
            ["Margin Change", "Observed Margin Used"],
            [[
                adjustment.change.to_string(),
                optional(adjustment.margin_used),
            ]],
            "",
        ),
        ExchangeResult::Account(account) => write_account(output, account),
        ExchangeResult::OrderStatus(Some(status)) => write_order(output, "Order Status", status),
        ExchangeResult::OrderStatus(None) => writeln!(output, "  Order Status\n  Order not found"),
    }
}

fn write_smart_order(output: &mut impl Write, summary: &SmartOrderSummary) -> io::Result<()> {
    let slices = match summary.total_slices {
        Some(total) => format!("{}/{total}", summary.slice_index),
        None => summary.slice_index.to_string(),
    };
    let mut rows = vec![
        field("Parent ID", &summary.parent_id),
        field("Kind", &summary.kind),
        field("Instrument", &summary.instrument_id),
        field("Side", summary.side),
        field("Status", &summary.status),
        field("Total Qty", summary.total_qty),
        field("Filled Qty", summary.filled_qty),
        field("Remaining Qty", summary.remaining_qty),
        field("Slices", slices),
        field("Price Bound", optional(summary.price_bound)),
        field("Deadline (ms)", optional(summary.deadline_ms)),
        field("Active Child", optional(summary.active_child_id.as_deref())),
        field("Reduce Only", summary.reduce_only),
        field("Seed", summary.seed),
        field(
            "Owner",
            summary.owner_strategy_id.as_deref().unwrap_or("manual"),
        ),
    ];
    if let Some(error) = &summary.last_error {
        rows.push(field("Last Error", error));
    }
    table(output, "Smart Order", ["Field", "Value"], rows, "")
}

fn write_smart_orders(output: &mut impl Write, summaries: &[SmartOrderSummary]) -> io::Result<()> {
    table(
        output,
        "Smart Orders",
        [
            "Parent ID",
            "Kind",
            "Instrument",
            "Side",
            "Status",
            "Filled / Total",
            "Remaining",
            "Price Bound",
            "Active Child",
            "Owner",
        ],
        summaries.iter().map(|s| {
            [
                s.parent_id.clone(),
                s.kind.clone(),
                s.instrument_id.clone(),
                s.side.to_string(),
                s.status.clone(),
                format!("{} / {}", s.filled_qty, s.total_qty),
                s.remaining_qty.to_string(),
                optional(s.price_bound),
                optional(s.active_child_id.as_deref()),
                s.owner_strategy_id
                    .clone()
                    .unwrap_or_else(|| "manual".to_owned()),
            ]
        }),
        "No smart orders",
    )
}

fn write_strategy_runs(output: &mut impl Write, runs: &[StrategyStatus]) -> io::Result<()> {
    table(
        output,
        "Strategy Runs",
        [
            "Strategy",
            "Instrument",
            "Run ID",
            "Version",
            "State",
            "Quotes",
            "Trades",
            "Books",
            "Bars",
            "Candle Interval",
            "Dropped",
        ],
        runs.iter().map(|run| {
            let dropped = if run.bars_dropped > 0 {
                format!("{} ({} bars)", run.market_events_dropped, run.bars_dropped)
            } else {
                run.market_events_dropped.to_string()
            };
            [
                run.name.clone(),
                optional(run.instrument_id),
                run.run_id.clone(),
                run.version.clone(),
                run.state.as_str().into(),
                run.quotes_processed.to_string(),
                run.trades_processed.to_string(),
                run.book_updates_processed.to_string(),
                run.bars_processed.to_string(),
                optional(run.candle_interval.as_deref()),
                dropped,
            ]
        }),
        "No strategy runs",
    )?;

    let mut messages = Vec::new();
    for run in runs {
        if let Some(error) = &run.last_error {
            messages.push([
                run.name.clone(),
                run.run_id.clone(),
                "Last Error".into(),
                error.clone(),
            ]);
        }
        if run.market_events_dropped > 0 {
            let detail = if run.bars_dropped > 0 {
                format!(
                    "Dropped {} market events ({} closed bars) due to strategy backpressure",
                    run.market_events_dropped, run.bars_dropped
                )
            } else {
                format!(
                    "Dropped {} market events due to strategy backpressure",
                    run.market_events_dropped
                )
            };
            messages.push([
                run.name.clone(),
                run.run_id.clone(),
                "Warning".into(),
                detail,
            ]);
        }
        messages.extend(run.recent_logs.iter().map(|log| {
            [
                run.name.clone(),
                run.run_id.clone(),
                "Log".into(),
                log.clone(),
            ]
        }));
    }
    if !messages.is_empty() {
        table(
            output,
            "Strategy Messages",
            ["Strategy", "Run ID", "Type", "Message"],
            messages,
            "",
        )?;
    }
    Ok(())
}

fn write_instruments(
    output: &mut impl Write,
    title: &str,
    instruments: &[InstrumentInfo],
) -> io::Result<()> {
    table(
        output,
        title,
        ["Symbol", "Instrument", "Product", "Price Step", "Size Step"],
        instruments.iter().map(|info| {
            let product = match info.product {
                MarketProduct::Perpetual => "Perpetual",
                MarketProduct::Hip3 => "HIP-3",
                MarketProduct::Spot => "Spot",
                MarketProduct::Outcome => "Outcome",
            };
            [
                info.symbol.clone(),
                info.instrument.to_string(),
                product.into(),
                info.price_increment.to_string(),
                info.size_increment.to_string(),
            ]
        }),
        "No instruments",
    )
}

fn margin_mode(mode: MarginMode) -> &'static str {
    match mode {
        MarginMode::Cross => "Cross",
        MarginMode::Isolated => "Isolated",
    }
}

fn write_protected_entry(output: &mut impl Write, result: &ProtectedEntryResult) -> io::Result<()> {
    let entry = result.entry.as_ref();
    table(
        output,
        "Entry Order",
        [
            "Client Order ID",
            "Order ID",
            "Status",
            "Quantity",
            "Filled",
            "Avg Fill",
            "Message",
        ],
        [[
            result.entry_cloid.clone(),
            optional(entry.map(|report| report.venue_order_id)),
            match (&result.entry_error, entry) {
                (Some(error), _) => error.code.clone(),
                (_, Some(entry)) => entry.order_status.to_string(),
                (None, None) => "UNKNOWN".into(),
            },
            optional(entry.map(|report| report.quantity)),
            optional(entry.map(|report| report.filled_qty)),
            optional(entry.and_then(|report| report.avg_px)),
            optional(result.entry_error.as_ref().map(|error| &error.message)),
        ]],
        "",
    )?;
    table(
        output,
        "Attached Protection",
        [
            "Leg",
            "Client Order ID",
            "Order ID",
            "State",
            "Trigger",
            "Quantity",
            "Message",
        ],
        result.legs.iter().map(|leg| {
            let order = leg.order.as_ref();
            let state = match leg.state {
                AttachedProtectionState::WaitingForFill => "WAITING FOR FILL".into(),
                AttachedProtectionState::WaitingForTrigger => "ARMED".into(),
                AttachedProtectionState::Working => "WORKING".into(),
                AttachedProtectionState::Finished => order.map_or_else(
                    || "FINISHED".into(),
                    |report| report.order_status.to_string(),
                ),
                AttachedProtectionState::NotPlaced => "NOT PLACED".into(),
                AttachedProtectionState::Rejected => "REJECTED".into(),
                AttachedProtectionState::Unknown => "UNKNOWN".into(),
            };
            [
                protection_name(leg.kind).into(),
                leg.cloid.clone(),
                optional(order.map(|report| report.venue_order_id)),
                state,
                optional(
                    leg.trigger_price
                        .or_else(|| order.and_then(|report| report.trigger_price)),
                ),
                optional(order.map(|report| report.quantity)),
                optional(leg.error.as_ref()),
            ]
        }),
        "No attached protection orders",
    )
}

fn protection_name(kind: ProtectionKind) -> &'static str {
    match kind {
        ProtectionKind::StopLoss => "Stop Loss",
        ProtectionKind::TakeProfit => "Take Profit",
    }
}

fn write_cancel_batch(output: &mut impl Write, batch: &CancelBatchResult) -> io::Result<()> {
    let total = batch.canceled + batch.rejected + batch.unknown + batch.not_sent;
    let omitted = batch.omitted.max(total.saturating_sub(batch.items.len()));
    table(
        output,
        "Cancel Summary",
        [
            "Total", "Canceled", "Rejected", "Unknown", "Not Sent", "Omitted",
        ],
        [[
            total.to_string(),
            batch.canceled.to_string(),
            batch.rejected.to_string(),
            batch.unknown.to_string(),
            batch.not_sent.to_string(),
            omitted.to_string(),
        ]],
        "",
    )?;
    table(
        output,
        "Cancel Results",
        ["Order ID", "Status", "Message"],
        batch.items.iter().map(|item| {
            let status = match item.status {
                CancelBatchStatus::Canceled => "CANCELED",
                CancelBatchStatus::Rejected => "REJECTED",
                CancelBatchStatus::Unknown => "UNKNOWN",
                CancelBatchStatus::NotSent => "NOT SENT",
            };
            [
                item.order_id.clone(),
                status.into(),
                optional(item.message.as_deref()),
            ]
        }),
        if total == 0 {
            "No open orders"
        } else {
            "No order details returned"
        },
    )
}

fn write_close_batch(output: &mut impl Write, batch: &CloseBatchResult) -> io::Result<()> {
    let summary = batch.effective_summary();
    let retained = batch
        .items
        .iter()
        .filter(|item| !item.outcome.is_truncation_indicator())
        .count();
    let total = summary.total.max(retained.saturating_add(batch.omitted));
    let omitted = total.saturating_sub(retained);
    if total > 0 && (batch.summary.is_some() || omitted > 0) {
        table(
            output,
            "Close Summary",
            [
                "Total",
                "Submitted",
                "Filled",
                "Incomplete",
                "Unknown",
                "Failed",
                "Unsubmitted",
                "Omitted",
            ],
            [[
                total.to_string(),
                summary.submitted.to_string(),
                summary.filled.to_string(),
                summary.incomplete.to_string(),
                summary.unknown.to_string(),
                summary.failed.to_string(),
                summary.unsubmitted.to_string(),
                omitted.to_string(),
            ]],
            "",
        )?;
    }
    table(
        output,
        "Close Results",
        [
            "Instrument",
            "Outcome",
            "Order ID",
            "Order Status",
            "Quantity",
            "Filled",
            "Message",
        ],
        batch.items.iter().map(|item| {
            let (outcome, order, error) = match &item.outcome {
                CloseBatchOutcome::Flat => ("FLAT", None, None),
                CloseBatchOutcome::Submitted(order) if item.outcome.is_incomplete() => {
                    ("INCOMPLETE", Some(order), None)
                }
                CloseBatchOutcome::Submitted(order) => ("SUBMITTED", Some(order), None),
                CloseBatchOutcome::Failed(error) if is_unsubmitted_close_error(error) => {
                    ("UNSUBMITTED", None, Some(error))
                }
                CloseBatchOutcome::Failed(error) if item.outcome.is_truncation_indicator() => {
                    ("OMITTED", None, Some(error))
                }
                CloseBatchOutcome::Failed(error) => ("FAILED", None, Some(error)),
                CloseBatchOutcome::Unknown(error) => ("UNKNOWN", None, Some(error)),
            };
            [
                item.instrument.to_string(),
                outcome.into(),
                optional(order.map(|report| report.venue_order_id)),
                optional(order.map(|report| report.order_status)),
                optional(order.map(|report| report.quantity)),
                optional(order.map(|report| report.filled_qty)),
                optional(error),
            ]
        }),
        if total == 0 {
            "No open perpetual positions"
        } else {
            "No close details returned"
        },
    )?;
    if omitted > 0 {
        writeln!(
            output,
            "  {omitted} additional results omitted ({} submitted, {} unknown, {} failed, {} unsubmitted total). Run 'query positions' and 'query pending'.",
            summary.submitted, summary.unknown, summary.failed, summary.unsubmitted,
        )?;
    }
    if summary.submitted > 0
        || summary.unknown > 0
        || summary.unsubmitted > 0
        || omitted > 0
        || batch.items.iter().any(|item| {
            matches!(
                item.outcome,
                CloseBatchOutcome::Submitted(_) | CloseBatchOutcome::Unknown(_)
            ) || item.outcome.is_unsubmitted()
        })
    {
        writeln!(
            output,
            "  Check remaining positions with 'query positions for <symbol>'."
        )?;
    }
    Ok(())
}

fn write_nuke_report(output: &mut impl Write, report: &NukeReport) -> io::Result<()> {
    let mut summary_rows = vec![
        field("Task ID", &report.task_id),
        field("Account", &report.account_id),
        field("State", nuke_state_label(report.state)),
        field(
            "Mode",
            if report.force_close_all {
                "Force Close All"
            } else {
                "Conservative (Velo-only)"
            },
        ),
        field("Account Latched", report.latched),
        field("Owner Epoch", report.owner_epoch),
        field("Canceled Orders", report.canceled_orders.len()),
        field("Reconciled Fills", report.reconciled_fills.len()),
        field("Close Attempts", report.close_attempts.len()),
        field(
            "External Orders Untouched",
            report.external_orders_untouched.len(),
        ),
        field("Residual Positions", report.residual_positions.len()),
        field("Pending Intents", report.pending_intents.len()),
    ];
    if let Some(verified_ms) = report.verified_at_ms {
        summary_rows.push(field("Verified At (ms)", verified_ms));
    }
    if report.state.is_in_progress() {
        summary_rows.push(field(
            "Next Step",
            format!(
                "Continuing in background; track task {} with `query status`",
                report.task_id
            ),
        ));
    }
    table(
        output,
        "Emergency Nuke Report",
        ["Field", "Value"],
        summary_rows,
        "",
    )?;

    if !report.frozen_participants.is_empty() {
        table(
            output,
            "Frozen Participants",
            ["Participant", "Frozen", "Pending Canceled", "IDs", "Errors"],
            report.frozen_participants.iter().map(|p| {
                [
                    p.participant.clone(),
                    p.frozen_count.to_string(),
                    p.canceled_pending_count.to_string(),
                    if p.frozen_ids.is_empty() {
                        "-".into()
                    } else {
                        p.frozen_ids.join(", ")
                    },
                    if p.errors.is_empty() {
                        "-".into()
                    } else {
                        p.errors.join("; ")
                    },
                ]
            }),
            "",
        )?;
    }

    if !report.canceled_orders.is_empty() {
        table(
            output,
            "Canceled Orders",
            [
                "Instrument",
                "Client Order ID",
                "Order ID",
                "Side",
                "Qty",
                "Filled",
                "Status",
                "Message",
            ],
            report.canceled_orders.iter().map(|o| {
                [
                    o.instrument.clone(),
                    optional(o.client_order_id.as_deref()),
                    optional(o.venue_order_id.as_deref()),
                    o.side.clone(),
                    o.quantity.to_string(),
                    o.filled_qty.to_string(),
                    o.status.clone(),
                    optional(o.message.as_deref()),
                ]
            }),
            "",
        )?;
    }

    if !report.reconciled_fills.is_empty() {
        table(
            output,
            "Reconciled Fills",
            [
                "Instrument",
                "Client Order ID",
                "Order ID",
                "Side",
                "Filled Qty",
                "Order Qty",
            ],
            report.reconciled_fills.iter().map(|f| {
                [
                    f.instrument.clone(),
                    f.client_order_id.clone(),
                    optional(f.venue_order_id.as_deref()),
                    f.side.clone(),
                    f.filled_qty.to_string(),
                    f.total_qty.to_string(),
                ]
            }),
            "",
        )?;
    }

    if !report.close_attempts.is_empty() {
        table(
            output,
            "Reduce-Only Close Attempts",
            [
                "Instrument",
                "Action ID",
                "Side",
                "Requested",
                "Filled",
                "Status",
                "Order ID",
                "Message",
            ],
            report.close_attempts.iter().map(|c| {
                [
                    c.instrument.clone(),
                    c.action_id.clone(),
                    c.side.clone(),
                    c.requested_qty.to_string(),
                    c.filled_qty.to_string(),
                    c.status.clone(),
                    optional(c.venue_order_id.as_deref()),
                    optional(c.message.as_deref()),
                ]
            }),
            "",
        )?;
    }

    if !report.external_orders_untouched.is_empty() {
        table(
            output,
            "External Orders Untouched",
            [
                "Instrument",
                "Client Order ID",
                "Order ID",
                "Side",
                "Qty",
                "Filled",
                "Status",
                "Note",
            ],
            report.external_orders_untouched.iter().map(|o| {
                [
                    o.instrument.clone(),
                    optional(o.client_order_id.as_deref()),
                    optional(o.venue_order_id.as_deref()),
                    o.side.clone(),
                    o.quantity.to_string(),
                    o.filled_qty.to_string(),
                    o.status.clone(),
                    optional(o.message.as_deref()),
                ]
            }),
            "",
        )?;
    }

    if !report.residual_positions.is_empty() {
        table(
            output,
            "Residual Positions",
            ["Instrument", "Side", "Quantity", "Attribution"],
            report.residual_positions.iter().map(|p| {
                [
                    p.instrument.clone(),
                    p.side.clone(),
                    p.quantity.to_string(),
                    if p.unattributed {
                        "Unattributed / External".into()
                    } else {
                        "Velo".into()
                    },
                ]
            }),
            "",
        )?;
    }

    if !report.pending_intents.is_empty() {
        table(
            output,
            "Pending / Unknown Intents",
            ["Request ID", "CLOID", "Instrument", "Intent"],
            report.pending_intents.iter().map(|p| {
                [
                    p.request_id.clone(),
                    optional(p.cloid.as_deref()),
                    optional(p.instrument.as_deref()),
                    p.intent.clone(),
                ]
            }),
            "",
        )?;
    }

    if !report.failure_reasons.is_empty() {
        writeln!(output, "  Manual Review / Failure Reasons:")?;
        for reason in &report.failure_reasons {
            writeln!(output, "    - {reason}")?;
        }
    }
    if report.latched {
        writeln!(
            output,
            "  Account remains LATCHED (opening orders blocked). Run 'query status' and explicit 'resume' when ready."
        )?;
    }
    Ok(())
}

fn order_status_and_size(order: &OrderStatusReport) -> (String, String, String) {
    if order.cancel_reason.as_deref() == Some(velo_command::protocol::ORIGINAL_QUANTITY_UNKNOWN) {
        return ("UNKNOWN".into(), "UNKNOWN".into(), "UNKNOWN".into());
    }
    (
        order.order_status.to_string(),
        order.quantity.to_string(),
        (order.quantity - order.filled_qty.min(order.quantity)).to_string(),
    )
}

fn write_orders(
    output: &mut impl Write,
    title: &str,
    orders: &[OrderStatusReport],
    empty: &str,
) -> io::Result<()> {
    table(
        output,
        title,
        [
            "Instrument",
            "Order ID",
            "CLOID",
            "Side",
            "Type",
            "TIF",
            "Status",
            "Qty",
            "Filled",
            "Limit",
            "Trigger",
            "Reduce",
            "Updated (ns)",
        ],
        orders.iter().map(|order| {
            let (status, quantity, _) = order_status_and_size(order);
            [
                order.instrument_id.to_string(),
                order.venue_order_id.to_string(),
                optional(order.client_order_id),
                optional(order.order_side),
                order.order_type.to_string(),
                time_in_force(order),
                status,
                quantity,
                order.filled_qty.to_string(),
                optional(order.price),
                optional(order.trigger_price),
                order.reduce_only.to_string(),
                order.ts_last.to_string(),
            ]
        }),
        empty,
    )
}

fn time_in_force(order: &OrderStatusReport) -> String {
    if order.post_only {
        "ALO".into()
    } else {
        order.time_in_force.to_string()
    }
}

fn write_scale(output: &mut impl Write, result: &ScaleResult) -> io::Result<()> {
    table(
        output,
        &format!("Scale Order Results ({})", result.instrument),
        [
            "Limit Price",
            "Quantity",
            "CLOID",
            "Order ID",
            "Status",
            "Filled",
            "Message",
        ],
        result.orders.iter().map(|order| {
            let (id, status, filled, message) = match &order.outcome {
                ScaleOrderOutcome::Accepted(report) => (
                    report.venue_order_id.to_string(),
                    report.order_status.to_string(),
                    report.filled_qty.to_string(),
                    "-",
                ),
                ScaleOrderOutcome::Rejected(error) => (
                    "-".into(),
                    "REJECTED".into(),
                    "-".into(),
                    error.message.as_str(),
                ),
                ScaleOrderOutcome::Unknown(error) => (
                    "-".into(),
                    "UNKNOWN".into(),
                    "-".into(),
                    error.message.as_str(),
                ),
            };
            [
                order.price.to_string(),
                order.quantity.to_string(),
                order.cloid.clone(),
                id,
                status,
                filled,
                message.into(),
            ]
        }),
        "No order results",
    )
}

fn write_twap_history(output: &mut impl Write, history: &[TwapHistoryRow]) -> io::Result<()> {
    table(
        output,
        "TWAP History",
        [
            "TWAP ID",
            "Instrument",
            "Side",
            "Size",
            "Executed",
            "Executed Notional",
            "Minutes",
            "Reduce",
            "Randomize",
            "Status",
            "Time (ms)",
            "Message",
        ],
        history.iter().map(|row| {
            [
                optional(row.twap_id),
                row.instrument.to_string(),
                row.side.to_string(),
                row.size.to_string(),
                row.executed_size.to_string(),
                row.executed_notional.to_string(),
                row.minutes.to_string(),
                row.reduce_only.to_string(),
                row.randomize.to_string(),
                row.status.clone(),
                row.ts_ms.to_string(),
                optional(
                    (!row.status_description.is_empty()).then_some(row.status_description.as_str()),
                ),
            ]
        }),
        "No TWAP history",
    )
}

fn write_order(output: &mut impl Write, title: &str, order: &OrderStatusReport) -> io::Result<()> {
    let (status, quantity, remaining) = order_status_and_size(order);
    table(
        output,
        title,
        ["Field", "Value"],
        [
            field("Order ID", order.venue_order_id),
            field("Client Order ID", optional(order.client_order_id)),
            field("Instrument", order.instrument_id),
            field("Side", optional(order.order_side)),
            field("Type", order.order_type),
            field("Status", status),
            field("Quantity", quantity),
            field("Filled Quantity", order.filled_qty),
            field("Remaining Quantity", remaining),
            field("Average Fill Price", optional(order.avg_px)),
            field("Limit Price", optional(order.price)),
            field("Trigger Price", optional(order.trigger_price)),
            field("Time in Force", time_in_force(order)),
            field("Reduce Only", order.reduce_only),
            field("Updated (ns)", order.ts_last),
        ]
        .into_iter()
        .chain(
            order
                .cancel_reason
                .as_deref()
                .map(|reason| field("Reason", reason)),
        ),
        "",
    )
}

fn write_account(output: &mut impl Write, account: &AccountState) -> io::Result<()> {
    table(
        output,
        "Balances",
        ["Currency", "Total", "Free", "Locked"],
        account.balances.iter().map(|balance| {
            [
                balance.currency.to_string(),
                amount(balance.total),
                amount(balance.free),
                amount(balance.locked),
            ]
        }),
        "No balances",
    )?;
    table(
        output,
        "Margins",
        ["Instrument", "Currency", "Initial", "Maintenance"],
        account.margins.iter().map(|margin| {
            [
                margin
                    .instrument_id
                    .map_or_else(|| "Account".into(), |id| id.to_string()),
                margin.currency.to_string(),
                amount(margin.initial),
                amount(margin.maintenance),
            ]
        }),
        "No margins",
    )
}

fn field(name: &str, value: impl Display) -> [String; 2] {
    [name.into(), value.to_string()]
}

fn optional(value: Option<impl Display>) -> String {
    value.map_or_else(|| "-".into(), |value| value.to_string())
}

fn amount(value: Money) -> String {
    let displayed = value.to_string();
    displayed
        .split_once(' ')
        .map_or(displayed.as_str(), |(amount, _)| amount)
        .into()
}

fn table<const N: usize>(
    output: &mut impl Write,
    title: &str,
    headers: [&str; N],
    rows: impl IntoIterator<Item = [String; N]>,
    empty_message: &str,
) -> io::Result<()> {
    writeln!(output, "  {title}")?;
    let rows: Vec<_> = rows
        .into_iter()
        .map(|row| row.map(|cell| cell.replace(char::is_control, " ")))
        .collect();
    if rows.is_empty() {
        return writeln!(output, "  {empty_message}");
    }
    let widths = std::array::from_fn(|column| {
        rows.iter().fold(headers[column].len(), |width, row| {
            width.max(row[column].chars().count())
        })
    });
    line(output, headers, widths, " | ")?;
    let separator = widths.map(|width| "-".repeat(width));
    line(
        output,
        separator.each_ref().map(String::as_str),
        widths,
        "-+-",
    )?;
    for row in &rows {
        line(output, row.each_ref().map(String::as_str), widths, " | ")?;
    }
    Ok(())
}

fn line<const N: usize>(
    output: &mut impl Write,
    cells: [&str; N],
    widths: [usize; N],
    separator: &str,
) -> io::Result<()> {
    write!(output, "  ")?;
    for (index, (cell, width)) in cells.into_iter().zip(widths).enumerate() {
        if index > 0 {
            write!(output, "{separator}")?;
        }
        let width = if index + 1 < N { width } else { 0 };
        write!(output, "{cell:<width$}")?;
    }
    writeln!(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        enums::{AccountType, LiquiditySide, OrderSide, OrderStatus, OrderType, TimeInForce},
        identifiers::{AccountId, InstrumentId, TradeId, VenueOrderId},
        reports::FillReport,
        types::{AccountBalance, MarginBalance, Price, Quantity},
    };
    use velo_command::protocol::{
        AmendResult, AttachedProtectionLeg, CancelBatchItem, CancelResult, CloseBatchItem,
        CommandError, InstrumentPage, PendingOrder, PendingOrders, ProtectionLegResult,
        RecoveryStatus, RiskStatus, ScaleOrderResult, TrailingStopPlacedResult, TwapCancelResult,
        TwapPlacedResult,
    };
    use velo_command::strategy::StrategyState;

    #[test]
    fn shows_strategy_status_and_sanitizes_worker_messages() {
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::StrategyRuns(vec![StrategyStatus {
                instrument_id: Some(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")),
                name: "observe_btc".into(),
                run_id: "run-1".into(),
                version: "v1".into(),
                state: StrategyState::Faulted,
                quotes_processed: 3,
                trades_processed: 2,
                book_updates_processed: 5,
                bars_processed: 1,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: Some("5m".into()),
                recent_logs: vec!["received\nquote".into()],
                last_error: Some("on_quote failed".into()),
                param_version: 1,
                params: std::collections::BTreeMap::new(),
                param_schema: std::collections::BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            }]),
        )
        .unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "observe_btc",
                "BTC-USD-PERP.HYPERLIQUID",
                "run-1",
                "v1",
                "faulted",
                "3",
                "2",
                "5",
                "1",
                "5m",
                "0",
            ],
        ));
        assert!(has_row(
            &rendered,
            &["observe_btc", "run-1", "Last Error", "on_quote failed"],
        ));
        assert!(has_row(
            &rendered,
            &["observe_btc", "run-1", "Log", "received quote"],
        ));
    }

    #[test]
    fn shows_strategy_drop_counts_and_backpressure_warning() {
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::StrategyRuns(vec![StrategyStatus {
                instrument_id: Some(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")),
                name: "candle_perf".into(),
                run_id: "run-2".into(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 343,
                market_events_dropped: 12,
                bars_dropped: 7,
                candle_interval: Some("1m".into()),
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: std::collections::BTreeMap::new(),
                param_schema: std::collections::BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            }]),
        )
        .unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "candle_perf",
                "BTC-USD-PERP.HYPERLIQUID",
                "run-2",
                "v1",
                "running",
                "0",
                "0",
                "0",
                "343",
                "1m",
                "12 (7 bars)",
            ],
        ));
        assert!(has_row(
            &rendered,
            &[
                "candle_perf",
                "run-2",
                "Warning",
                "Dropped 12 market events (7 closed bars) due to strategy backpressure",
            ],
        ));
    }

    #[test]
    fn shows_trading_pause_and_configured_risk_limits() {
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::RiskStatus(RiskStatus {
                paused: true,
                max_order_notional: Some("125.50".parse().unwrap()),
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: Some(500),
                max_spread_bps: Some(200),
            }),
        )
        .unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(&rendered, &["Trading Pause", "On"]));
        assert!(has_row(
            &rendered,
            &["Limit Currency", "Instrument quote currency"],
        ));
        assert!(has_row(&rendered, &["Max Order Notional", "125.50"]));
        assert!(has_row(
            &rendered,
            &["Max Market Exposure", "Not configured"]
        ));
    }

    #[test]
    fn shows_recovery_state_and_unconfirmed_submissions() {
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::RecoveryStatus(RecoveryStatus {
                state: RecoveryState::WaitingForReconciliation,
                pending_count: 2,
                native_unconfirmed_count: 1,
                orphan_open_order_count: 0,
                account_configured: true,
                execution_connected: false,
                last_error: Some("Venue unavailable".into()),
                db: None,
                nuke_task: None,
            }),
        )
        .unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &["Recovery State", "Waiting for reconciliation"],
        ));
        assert!(has_row(&rendered, &["Execution Connected", "false"]));
        assert!(has_row(&rendered, &["Unconfirmed Orders", "2"]));
        assert!(has_row(&rendered, &["Unconfirmed Native Orders", "1"]));
        assert!(has_row(
            &rendered,
            &["Last Recovery Error", "Venue unavailable"],
        ));

        let mut output = Vec::new();
        let cloid = "0x00112233445566778899aabbccddeeff";
        write_exchange(
            &mut output,
            &ExchangeResult::PendingOrders(PendingOrders {
                total: 3,
                orders: vec![
                    PendingOrder {
                        request_id: "r1".into(),
                        cloid: Some(cloid.into()),
                        instrument: None,
                        intent: "buy 0.01".into(),
                    },
                    PendingOrder {
                        request_id: "r2".into(),
                        cloid: None,
                        instrument: Some("BTC-USD-PERP.HYPERLIQUID".into()),
                        intent: "twap buy 150$ over 10".into(),
                    },
                ],
            }),
        )
        .unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(rendered.contains("Pending Orders (2 of 3 shown)"));
        assert!(has_row(&rendered, &["r1", cloid, "-", "buy 0.01"]));
        assert!(has_row(
            &rendered,
            &[
                "r2",
                "-",
                "BTC-USD-PERP.HYPERLIQUID",
                "twap buy 150$ over 10"
            ],
        ));
        assert!(rendered.contains("'query twap' in its market"));
        assert!(rendered.contains("'query history for <symbol>'"));
    }

    #[test]
    fn instrument_list_shows_venue_symbol_and_pagination() {
        let result = ExchangeResult::Instruments(InstrumentPage {
            instruments: vec![InstrumentInfo {
                symbol: "ETH".into(),
                instrument: InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
                product: MarketProduct::Perpetual,
                price_increment: Price::from("0.1"),
                size_increment: Quantity::from("0.001"),
            }],
            page: 2,
            page_size: 50,
            total: 51,
        });
        let mut output = Vec::new();
        write_exchange(&mut output, &result).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(rendered.contains("Instruments (page 2 of 2, 51 total)"));
        assert!(has_row(
            &rendered,
            &[
                "ETH",
                "ETH-USD-PERP.HYPERLIQUID",
                "Perpetual",
                "0.1",
                "0.001"
            ]
        ));
    }

    #[test]
    fn cancellation_receipt_lists_the_confirmed_order() {
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::Cancel(CancelResult {
                order_id: "0x00112233445566778899aabbccddeeff".into(),
            }),
        )
        .unwrap();
        assert!(has_row(
            &String::from_utf8(output).unwrap(),
            &["0x00112233445566778899aabbccddeeff", "CANCELED"],
        ));
    }

    #[test]
    fn batch_cancel_shows_outcomes_and_omitted_rows() {
        let result = ExchangeResult::CancelBatch(CancelBatchResult {
            canceled: 3,
            rejected: 1,
            unknown: 1,
            not_sent: 1,
            omitted: 0,
            items: vec![
                CancelBatchItem {
                    order_id: "987654".into(),
                    status: CancelBatchStatus::Canceled,
                    message: None,
                },
                CancelBatchItem {
                    order_id: "987655".into(),
                    status: CancelBatchStatus::Unknown,
                    message: Some("Response timed out".into()),
                },
                CancelBatchItem {
                    order_id: "987656".into(),
                    status: CancelBatchStatus::NotSent,
                    message: None,
                },
            ],
        });
        let mut output = Vec::new();
        write_exchange(&mut output, &result).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(&rendered, &["6", "3", "1", "1", "1", "3"]));
        assert!(has_row(&rendered, &["987654", "CANCELED", "-"]));
        assert!(has_row(
            &rendered,
            &["987655", "UNKNOWN", "Response timed out"]
        ));
        assert!(has_row(&rendered, &["987656", "NOT SENT", "-"]));
        assert!(crate::incomplete_exchange(Some(&result)).is_some());
    }

    #[test]
    fn close_batch_displays_partial_fills_and_unknown_orders() {
        let bitcoin = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let ether = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let report = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            bitcoin,
            None,
            VenueOrderId::new("123456"),
            Some(OrderSide::Sell),
            OrderType::Market,
            TimeInForce::Ioc,
            OrderStatus::Canceled,
            Quantity::from("0.010"),
            Quantity::from("0.003"),
            1.into(),
            2.into(),
            3.into(),
            None,
        );
        let partial = ExchangeResult::CloseBatch(CloseBatchResult {
            items: vec![CloseBatchItem {
                instrument: bitcoin,
                outcome: CloseBatchOutcome::Submitted(report.clone()),
            }],
            omitted: 0,
            summary: None,
        });
        assert!(crate::incomplete_exchange(Some(&partial)).is_some());

        let batch = ExchangeResult::CloseBatch(CloseBatchResult {
            items: vec![
                CloseBatchItem {
                    instrument: bitcoin,
                    outcome: CloseBatchOutcome::Submitted(report),
                },
                CloseBatchItem {
                    instrument: ether,
                    outcome: CloseBatchOutcome::Unknown(CommandError::new(
                        "order_outcome_unknown",
                        "Look up the order by CLOID",
                    )),
                },
            ],
            omitted: 2,
            summary: None,
        });
        let mut output = Vec::new();
        write_exchange(&mut output, &batch).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "BTC-USD-PERP.HYPERLIQUID",
                "INCOMPLETE",
                "123456",
                "CANCELED",
                "0.010",
                "0.003",
                "-",
            ]
        ));
        assert!(has_row(
            &rendered,
            &[
                "ETH-USD-PERP.HYPERLIQUID",
                "UNKNOWN",
                "-",
                "-",
                "-",
                "-",
                "order_outcome_unknown: Look up the order by CLOID",
            ]
        ));
        assert!(rendered.contains("2 additional results omitted"));
        assert!(crate::incomplete_exchange(Some(&batch)).is_some());
    }

    #[test]
    fn amend_receipt_keeps_the_original_order_id_and_new_client_id() {
        let cloid = "0x00112233445566778899aabbccddeeff";
        let result = ExchangeResult::Amend(AmendResult {
            order_id: "9007199254740993".into(),
            cloid: cloid.into(),
            limit_price: Price::from("50000.5"),
            quantity: Some(Quantity::from("0.003")),
        });
        let mut output = Vec::new();
        write_exchange(&mut output, &result).unwrap();
        assert!(has_row(
            &String::from_utf8(output).unwrap(),
            &["9007199254740993", cloid, "50000.5", "0.003"]
        ));
    }

    #[test]
    fn scale_receipt_lists_each_order_and_identifies_unconfirmed_orders() {
        let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let quantity = Quantity::from("0.010");
        let accepted = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            instrument,
            None,
            VenueOrderId::new("123456"),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Accepted,
            quantity,
            Quantity::zero(3),
            1.into(),
            2.into(),
            3.into(),
            None,
        );
        let order = |price, cloid: &str, outcome| ScaleOrderResult {
            price: Price::from(price),
            quantity,
            cloid: cloid.into(),
            outcome,
        };
        let first_cloid = "0x00112233445566778899aabbccddeeff";
        let second_cloid = "0x11112233445566778899aabbccddeeff";
        let third_cloid = "0x22112233445566778899aabbccddeeff";
        let result = ExchangeResult::Scale(ScaleResult {
            instrument,
            orders: vec![
                order("40000", first_cloid, ScaleOrderOutcome::Accepted(accepted)),
                order(
                    "41000",
                    second_cloid,
                    ScaleOrderOutcome::Rejected(CommandError::new(
                        "order_rejected",
                        "Insufficient margin",
                    )),
                ),
                order(
                    "42000",
                    third_cloid,
                    ScaleOrderOutcome::Unknown(CommandError::new(
                        "order_outcome_unknown",
                        "Response timed out",
                    )),
                ),
            ],
        });
        let frame = serde_json::to_vec(&result).unwrap();
        let mut result: ExchangeResult = serde_json::from_slice(&frame).unwrap();
        let mut output = Vec::new();
        write_exchange(&mut output, &result).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(rendered.contains("Scale Order Results (BTC-USD-PERP.HYPERLIQUID)"));
        for row in [
            [
                "40000",
                "0.010",
                first_cloid,
                "123456",
                "ACCEPTED",
                "0.000",
                "-",
            ],
            [
                "41000",
                "0.010",
                second_cloid,
                "-",
                "REJECTED",
                "-",
                "Insufficient margin",
            ],
            [
                "42000",
                "0.010",
                third_cloid,
                "-",
                "UNKNOWN",
                "-",
                "Response timed out",
            ],
        ] {
            assert!(has_row(&rendered, &row));
        }
        assert!(
            crate::incomplete_exchange(Some(&result))
                .unwrap()
                .contains("query order <CLOID>")
        );

        let ExchangeResult::Scale(scale) = &mut result else {
            unreachable!();
        };
        scale.orders.truncate(2);
        assert_eq!(
            crate::incomplete_exchange(Some(&result)),
            Some("Some scale orders were rejected")
        );
    }

    #[test]
    fn twap_tables_show_history_status_and_the_confirmed_cancel_id() {
        let twap_id = 9_007_199_254_740_993;
        let instrument = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::TwapHistory(vec![TwapHistoryRow {
                twap_id: Some(twap_id),
                instrument,
                side: OrderSide::Buy,
                size: "0.10".parse().unwrap(),
                executed_size: "0.01".parse().unwrap(),
                executed_notional: "38.00".parse().unwrap(),
                minutes: 10,
                reduce_only: false,
                randomize: true,
                status: "activated".into(),
                status_description: String::new(),
                ts_ms: 1_700_000_000_000,
            }]),
        )
        .unwrap();
        write_exchange(&mut output, &ExchangeResult::TwapHistory(vec![])).unwrap();
        write_exchange(
            &mut output,
            &ExchangeResult::TwapCancel(TwapCancelResult { twap_id }),
        )
        .unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(rendered.contains("No TWAP history"));
        assert!(has_row(
            &rendered,
            &[
                "9007199254740993",
                "ETH-USD-PERP.HYPERLIQUID",
                "BUY",
                "0.10",
                "0.01",
                "38.00",
                "10",
                "false",
                "true",
                "activated",
                "1700000000000",
                "-"
            ]
        ));
        assert!(has_row(&rendered, &["9007199254740993", "CANCELED"]));
    }

    #[test]
    fn native_order_receipts_keep_venue_ids_and_retracement_units() {
        let venue_id = 9_007_199_254_740_993;
        let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let quantity = Quantity::from("0.010");
        let mut output = Vec::new();
        let twap = ExchangeResult::TwapPlaced(TwapPlacedResult {
            price_protection: velo_command::protocol::NATIVE_TWAP_PRICE_NOTICE.into(),
            instrument,
            side: OrderSide::Buy,
            quantity,
            twap_id: venue_id,
            minutes: 15,
            randomize: true,
            reduce_only: false,
        });
        write_exchange(&mut output, &twap).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(&rendered, &["TWAP ID", "9007199254740993"]));
        assert!(has_row(&rendered, &["Minutes", "15"]));
        assert!(has_row(&rendered, &["Randomize", "true"]));
        assert!(has_row(&rendered, &["Status", "RUNNING"]));
        assert!(rendered.contains(velo_command::protocol::NATIVE_TWAP_PRICE_NOTICE));

        for (percent, distance, activation_price, expected_retracement, expected_activation) in [
            (Some("1.25".parse().unwrap()), None, None, "1.25%", "-"),
            (
                None,
                Some(Price::from("500")),
                Some(Price::from("52000")),
                "500",
                "52000",
            ),
        ] {
            let trailing = ExchangeResult::TrailingStopPlaced(TrailingStopPlacedResult {
                instrument,
                side: OrderSide::Sell,
                quantity,
                order_id: venue_id,
                retracement_percent: percent,
                retracement_price: distance,
                activation_price,
                reduce_only: true,
            });
            let wire = serde_json::to_vec(&trailing).unwrap();
            let trailing = serde_json::from_slice(&wire).unwrap();
            let mut output = Vec::new();
            write_exchange(&mut output, &trailing).unwrap();
            let rendered = String::from_utf8(output).unwrap();
            assert!(has_row(&rendered, &["Order ID", "9007199254740993"]));
            assert!(has_row(&rendered, &["Retracement", expected_retracement]));
            assert!(has_row(
                &rendered,
                &["Activation Price", expected_activation]
            ));
            assert!(has_row(&rendered, &["Reduce Only", "true"]));
        }
    }

    #[test]
    fn protection_table_preserves_both_legs_when_one_outcome_is_unknown() {
        let stop = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            None,
            VenueOrderId::new("123456"),
            Some(OrderSide::Sell),
            OrderType::StopMarket,
            TimeInForce::Gtc,
            OrderStatus::Accepted,
            Quantity::from("0.010"),
            Quantity::zero(3),
            1.into(),
            2.into(),
            3.into(),
            None,
        )
        .with_trigger_price(Price::from("49000"));
        let stop_cloid = "0x00112233445566778899aabbccddeeff";
        let take_cloid = "0x1234567890abcdef1234567890abcdef";
        let result = ExchangeResult::Protection(vec![
            ProtectionLegResult {
                kind: ProtectionKind::StopLoss,
                cloid: stop_cloid.into(),
                trigger_price: None,
                order: Some(stop),
                error: None,
            },
            ProtectionLegResult {
                kind: ProtectionKind::TakeProfit,
                cloid: take_cloid.into(),
                trigger_price: Some(Price::from("53000")),
                order: None,
                error: Some(CommandError::new(
                    "order_outcome_unknown",
                    "Response timed out",
                )),
            },
        ]);
        let mut output = Vec::new();
        write_exchange(&mut output, &result).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "Stop Loss",
                stop_cloid,
                "123456",
                "ACCEPTED",
                "49000",
                "0.010",
                "-"
            ]
        ));
        assert!(has_row(
            &rendered,
            &[
                "Take Profit",
                take_cloid,
                "-",
                "order_outcome_unknown",
                "53000",
                "-",
                "Response timed out"
            ]
        ));
        assert!(crate::incomplete_exchange(Some(&result)).is_some());
    }

    #[test]
    fn attached_protection_distinguishes_waiting_armed_finished_and_unknown() {
        let entry = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            None,
            VenueOrderId::new("123456"),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Accepted,
            Quantity::from("0.010"),
            Quantity::zero(3),
            1.into(),
            2.into(),
            3.into(),
            None,
        );
        let mut result = ExchangeResult::ProtectedEntry(ProtectedEntryResult {
            entry_cloid: "entry-cloid".into(),
            entry: Some(entry),
            entry_error: None,
            legs: vec![
                AttachedProtectionLeg {
                    kind: ProtectionKind::StopLoss,
                    cloid: "stop-cloid".into(),
                    state: AttachedProtectionState::WaitingForFill,
                    trigger_price: Some(Price::from("49000")),
                    order: None,
                    error: None,
                },
                AttachedProtectionLeg {
                    kind: ProtectionKind::TakeProfit,
                    cloid: "take-cloid".into(),
                    state: AttachedProtectionState::WaitingForTrigger,
                    trigger_price: Some(Price::from("53000")),
                    order: None,
                    error: None,
                },
            ],
        });
        let mut output = Vec::new();
        write_exchange(&mut output, &result).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "entry-cloid",
                "123456",
                "ACCEPTED",
                "0.010",
                "0.000",
                "-",
                "-"
            ]
        ));
        assert!(has_row(
            &rendered,
            &[
                "Stop Loss",
                "stop-cloid",
                "-",
                "WAITING FOR FILL",
                "49000",
                "-",
                "-"
            ]
        ));
        assert!(has_row(
            &rendered,
            &["Take Profit", "take-cloid", "-", "ARMED", "53000", "-", "-"]
        ));
        assert!(crate::incomplete_exchange(Some(&result)).is_none());

        let ExchangeResult::ProtectedEntry(entry) = &mut result else {
            unreachable!()
        };
        entry.legs[1].state = AttachedProtectionState::Unknown;
        assert!(crate::incomplete_exchange(Some(&result)).is_some());

        let ExchangeResult::ProtectedEntry(entry) = &mut result else {
            unreachable!()
        };
        let mut report = entry.entry.as_ref().unwrap().clone();
        report.venue_order_id = VenueOrderId::new("123457");
        report.order_status = OrderStatus::Filled;
        report.trigger_price = Some(Price::from("53000"));
        entry.legs[1].state = AttachedProtectionState::Finished;
        entry.legs[1].order = Some(report);
        let mut output = Vec::new();
        write_exchange(&mut output, &result).unwrap();
        assert!(has_row(
            &String::from_utf8(output).unwrap(),
            &[
                "Take Profit",
                "take-cloid",
                "123457",
                "FILLED",
                "53000",
                "0.010",
                "-"
            ]
        ));
        assert!(crate::incomplete_exchange(Some(&result)).is_none());
    }

    #[test]
    fn fills_list_preserves_trade_ids_quantity_and_signed_fees() {
        let fill = FillReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            VenueOrderId::new("9007199254740993"),
            TradeId::new("9007199254740994"),
            OrderSide::Buy,
            Quantity::from("0.01000"),
            Price::from("50000.0"),
            "-0.00010000 USDC".parse().unwrap(),
            LiquiditySide::Maker,
            None,
            None,
            123.into(),
            456.into(),
            None,
        );
        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::Fills(vec![fill])).unwrap();
        assert!(has_row(
            &String::from_utf8(output).unwrap(),
            &[
                "BTC-USD-PERP.HYPERLIQUID",
                "9007199254740993",
                "9007199254740994",
                "BUY",
                "0.01000",
                "50000.0",
                "-0.00010000 USDC",
                "123",
            ],
        ));

        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::Fills(vec![])).unwrap();
        assert!(String::from_utf8(output).unwrap().contains("No fills"));
    }

    #[test]
    fn account_table_distinguishes_free_and_locked_from_margin() {
        let balances = vec![AccountBalance::new(
            "1000 USDC".parse().unwrap(),
            "230 USDC".parse().unwrap(),
            "770 USDC".parse().unwrap(),
        )];
        let margins = vec![MarginBalance::new(
            "42 USDC".parse().unwrap(),
            "12 USDC".parse().unwrap(),
            None,
        )];
        let account = AccountState::new(
            AccountId::new("HYPERLIQUID-001"),
            AccountType::Margin,
            balances,
            margins,
            true,
            "12345678-9abc-42ef-8012-abcdef012345".parse().unwrap(),
            0.into(),
            0.into(),
            None,
        );
        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::Account(account)).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &["USDC", "1000.00000000", "770.00000000", "230.00000000"]
        ));
        assert!(has_row(
            &rendered,
            &["Account", "USDC", "42.00000000", "12.00000000"]
        ));
    }

    #[test]
    fn venue_only_ioc_does_not_advertise_a_full_close() {
        let status = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            None,
            VenueOrderId::new("8979"),
            Some(OrderSide::Sell),
            OrderType::Limit,
            TimeInForce::Ioc,
            OrderStatus::Canceled,
            Quantity::from("0.00321"),
            Quantity::from("0.00321"),
            123.into(),
            124.into(),
            124.into(),
            None,
        )
        .with_reduce_only(true)
        .with_cancel_reason("original_quantity_unknown".into());
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::OrderStatus(Some(status.clone())),
        )
        .unwrap();
        let rendered = String::from_utf8(output).unwrap();
        for field in ["Quantity", "Remaining Quantity", "Status"] {
            assert!(has_row(&rendered, &[field, "UNKNOWN"]));
        }
        assert!(has_row(&rendered, &["Filled Quantity", "0.00321"]));
        let mut history = Vec::new();
        write_exchange(&mut history, &ExchangeResult::OrderHistory(vec![status])).unwrap();
        let history = String::from_utf8(history).unwrap();
        assert!(history.lines().any(|line| {
            line.split('|')
                .map(str::trim)
                .skip(6)
                .take(3)
                .eq(["UNKNOWN", "UNKNOWN", "0.00321"])
        }));
    }

    #[test]
    fn order_lookup_preserves_venue_id_and_remaining_quantity() {
        let status = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            None,
            VenueOrderId::new("9007199254740993"),
            Some(OrderSide::Sell),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Canceled,
            Quantity::from("0.01000"),
            Quantity::from("0.00400"),
            123.into(),
            124.into(),
            124.into(),
            None,
        );
        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::OrderStatus(Some(status))).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(&rendered, &["Order ID", "9007199254740993"]));
        assert!(has_row(&rendered, &["Side", "SELL"]));
        assert!(has_row(&rendered, &["Status", "CANCELED"]));
        assert!(has_row(&rendered, &["Quantity", "0.01000"]));
        assert!(has_row(&rendered, &["Remaining Quantity", "0.00600"]));
    }

    #[test]
    fn daemon_and_service_status_render_db_health_rows_when_present() {
        let db = DbHealthSummary {
            schema_version: 2,
            expected_schema_version: 2,
            integrity_ok: true,
            writable: true,
            owner_epoch: 4,
            restored_requires_reconcile: true,
            last_backup_ms: Some(1_700_000_000_789),
            db_path: "/tmp/velo-testnet.sqlite3".into(),
        };
        let info = DaemonInfo {
            pid: 999,
            environment: velo_command::protocol::Environment::Testnet,
            execute_enabled: true,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: Some("/tmp/velod-testnet.log".into()),
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: None,
            db_health: Some(db.clone()),
        };
        let mut daemon_out = Vec::new();
        write_daemon_status(&mut daemon_out, &info).unwrap();
        let daemon_rendered = String::from_utf8(daemon_out).unwrap();
        assert!(has_row(&daemon_rendered, &["DB Schema", "v2/v2"]));
        assert!(has_row(&daemon_rendered, &["DB Owner Epoch", "4"]));
        assert!(has_row(&daemon_rendered, &["DB Integrity", "ok"]));
        assert!(has_row(&daemon_rendered, &["DB Writable", "true"]));
        assert!(has_row(
            &daemon_rendered,
            &["DB Restored Reconcile", "required"],
        ));
        assert!(has_row(
            &daemon_rendered,
            &["DB Last Backup (ms)", "1700000000789"],
        ));

        let mut service_out = Vec::new();
        write_exchange(
            &mut service_out,
            &ExchangeResult::RecoveryStatus(RecoveryStatus {
                state: RecoveryState::Ready,
                pending_count: 0,
                native_unconfirmed_count: 0,
                orphan_open_order_count: 0,
                account_configured: true,
                execution_connected: true,
                last_error: None,
                db: Some(db),
                nuke_task: None,
            }),
        )
        .unwrap();
        let service_rendered = String::from_utf8(service_out).unwrap();
        assert!(has_row(&service_rendered, &["Recovery State", "Ready"]));
        assert!(has_row(&service_rendered, &["DB Schema", "v2/v2"]));
        assert!(has_row(&service_rendered, &["DB Owner Epoch", "4"]));
        assert!(has_row(
            &service_rendered,
            &["DB Restored Reconcile", "required"],
        ));
    }

    #[test]
    fn account_connection_renders_connected_and_disconnected_tables() {
        let db = DbHealthSummary {
            schema_version: 2,
            expected_schema_version: 2,
            integrity_ok: true,
            writable: true,
            owner_epoch: 2,
            restored_requires_reconcile: false,
            last_backup_ms: None,
            db_path: "/tmp/velo-testnet.sqlite3".into(),
        };
        let mut out = Vec::new();
        write_exchange(
            &mut out,
            &ExchangeResult::AccountConnection(AccountConnectionStatus {
                environment: velo_command::protocol::Environment::Testnet,
                connected: true,
                already_in_state: false,
                account_id: Some("HYPERLIQUID-001".into()),
                max_order_notional: Some("1000".parse().unwrap()),
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: Some(500),
                max_spread_bps: Some(200),
                ws_action_inflight: Some(64),
                db: Some(db),
            }),
        )
        .unwrap();
        let rendered = String::from_utf8(out).unwrap();
        assert!(has_row(&rendered, &["Environment", "testnet"]));
        assert!(has_row(&rendered, &["Mode", "LIVE"]));
        assert!(has_row(&rendered, &["State", "Connected"]));
        assert!(has_row(&rendered, &["Account ID", "HYPERLIQUID-001"]));
        assert!(has_row(&rendered, &["WS Action Inflight", "64"]));
        assert!(has_row(&rendered, &["Max Order Notional", "1000"]));
        assert!(has_row(
            &rendered,
            &["Max Market Exposure", "Not configured"]
        ));
        assert!(has_row(&rendered, &["DB Schema", "v2/v2"]));

        let mut disc_out = Vec::new();
        write_exchange(
            &mut disc_out,
            &ExchangeResult::AccountConnection(AccountConnectionStatus {
                environment: velo_command::protocol::Environment::Testnet,
                connected: false,
                already_in_state: true,
                account_id: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                ws_action_inflight: None,
                db: None,
            }),
        )
        .unwrap();
        let disc_rendered = String::from_utf8(disc_out).unwrap();
        assert!(has_row(&disc_rendered, &["Mode", "read-only"]));
        assert!(has_row(&disc_rendered, &["State", "Already read-only"]));
    }

    #[test]
    fn daemon_status_renders_simulated_paper_without_live_or_ws_inflight() {
        let paper = DaemonInfo {
            pid: 777,
            environment: velo_command::protocol::Environment::Paper,
            execute_enabled: false,
            offline: true,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            ws_action_inflight: None,
            db_health: None,
        };
        let mut out = Vec::new();
        write_daemon_status(&mut out, &paper).unwrap();
        let rendered = String::from_utf8(out).unwrap();
        assert!(
            has_row(&rendered, &["Execution", "simulated"]),
            "{rendered}"
        );
        assert!(!rendered.contains("LIVE"), "{rendered}");
        assert!(!rendered.contains("enabled"), "{rendered}");
        assert!(!rendered.contains("WS Action Inflight"), "{rendered}");

        let testnet_live = DaemonInfo {
            environment: velo_command::protocol::Environment::Testnet,
            execute_enabled: true,
            offline: false,
            ws_action_inflight: Some(24),
            ..paper.clone()
        };
        let mut live_out = Vec::new();
        write_daemon_status(&mut live_out, &testnet_live).unwrap();
        let live_rendered = String::from_utf8(live_out).unwrap();
        assert!(
            has_row(&live_rendered, &["Execution", "LIVE"]),
            "{live_rendered}"
        );
        assert!(
            has_row(&live_rendered, &["WS Action Inflight", "24"]),
            "{live_rendered}"
        );

        let testnet_ro = DaemonInfo {
            execute_enabled: false,
            ..testnet_live
        };
        let mut ro_out = Vec::new();
        write_daemon_status(&mut ro_out, &testnet_ro).unwrap();
        let ro_rendered = String::from_utf8(ro_out).unwrap();
        assert!(
            has_row(&ro_rendered, &["Execution", "read-only"]),
            "{ro_rendered}"
        );
    }

    #[test]
    fn renders_nuke_report_and_recovery_status_nuke_summary() {
        use velo_command::protocol::{
            NukeCloseAttempt, NukeOrderSummary, NukeParticipantSummary, NukeReconciledFill,
            NukeResidualPosition,
        };

        let report = NukeReport {
            task_id: "nuke-1700000000000-01020304".into(),
            account_id: "HYPERLIQUID-001".into(),
            state: NukeTaskState::HaltedForManualReview,
            force_close_all: false,
            latched: true,
            owner_epoch: 2,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_500,
            verified_at_ms: None,
            scope: velo_command::protocol::NukeScope::All,
            instrument_scope: None,
            attributed_instruments: vec![],
            attributed_positions: std::collections::BTreeMap::new(),
            frozen_participants: vec![NukeParticipantSummary {
                participant: "strategy_supervisor".into(),
                frozen_count: 1,
                canceled_pending_count: 0,
                frozen_ids: vec!["run-1".into()],
                errors: vec![],
            }],
            canceled_orders: vec![NukeOrderSummary {
                instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                client_order_id: Some("VELO-LMT-1".into()),
                venue_order_id: Some("90001".into()),
                cloid: None,
                side: "BUY".into(),
                quantity: "0.005".parse().unwrap(),
                filled_qty: "0.001".parse().unwrap(),
                status: "CANCELED".into(),
                message: None,
            }],
            reconciled_fills: vec![NukeReconciledFill {
                instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                client_order_id: "VELO-LMT-1".into(),
                venue_order_id: Some("90001".into()),
                side: "BUY".into(),
                filled_qty: "0.001".parse().unwrap(),
                total_qty: "0.005".parse().unwrap(),
            }],
            close_attempts: vec![NukeCloseAttempt {
                instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                action_id: "nuke-close-1".into(),
                side: "SELL".into(),
                requested_qty: "0.005".parse().unwrap(),
                filled_qty: "0.003".parse().unwrap(),
                status: "CANCELED".into(),
                venue_order_id: Some("90099".into()),
                message: Some("Partial IOC fill".into()),
            }],
            external_orders_untouched: vec![NukeOrderSummary {
                instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                client_order_id: Some("O-EXT-1".into()),
                venue_order_id: Some("90002".into()),
                cloid: None,
                side: "SELL".into(),
                quantity: "0.02".parse().unwrap(),
                filled_qty: "0".parse().unwrap(),
                status: "ACCEPTED".into(),
                message: Some("Untouched in conservative mode".into()),
            }],
            residual_positions: vec![NukeResidualPosition {
                instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                side: "LONG".into(),
                quantity: "0.002".parse().unwrap(),
                unattributed: true,
            }],
            pending_intents: vec![],
            failure_reasons: vec!["External order detected".into()],
        };

        let mut nuke_out = Vec::new();
        write_exchange(&mut nuke_out, &ExchangeResult::Nuke(report.clone())).unwrap();
        let nuke_text = String::from_utf8(nuke_out).unwrap();
        assert!(has_row(&nuke_text, &["State", "Halted for Manual Review"]));
        assert!(has_row(&nuke_text, &["Mode", "Conservative (Velo-only)"]));
        assert!(has_row(&nuke_text, &["Account Latched", "true"]));
        assert!(
            nuke_text.contains("External Orders Untouched"),
            "{nuke_text}"
        );
        assert!(nuke_text.contains("Residual Positions"), "{nuke_text}");
        assert!(nuke_text.contains("Unattributed / External"), "{nuke_text}");
        assert!(nuke_text.contains("External order detected"), "{nuke_text}");

        let mut status_out = Vec::new();
        write_exchange(
            &mut status_out,
            &ExchangeResult::RecoveryStatus(RecoveryStatus {
                state: RecoveryState::Ready,
                pending_count: 0,
                native_unconfirmed_count: 0,
                orphan_open_order_count: 0,
                account_configured: true,
                execution_connected: true,
                last_error: None,
                db: None,
                nuke_task: Some(report.to_status_summary(true)),
            }),
        )
        .unwrap();
        let status_text = String::from_utf8(status_out).unwrap();
        assert!(has_row(
            &status_text,
            &["Nuke State", "Halted for Manual Review"],
        ));
        assert!(has_row(&status_text, &["Nuke Latched", "true"]));
        assert!(has_row(&status_text, &["Nuke External Orders", "1"]));
        assert!(has_row(&status_text, &["Nuke Residual Positions", "1"]));
    }

    #[test]
    fn renders_in_progress_nuke_report_with_task_id_and_query_status_guidance() {
        let report = NukeReport {
            task_id: "nuke-1700000009000-bg55aa11".into(),
            account_id: "HYPERLIQUID-001".into(),
            state: NukeTaskState::ReconcilingFills,
            force_close_all: true,
            latched: true,
            owner_epoch: 5,
            created_at_ms: 1_700_000_009_000,
            updated_at_ms: 1_700_000_010_000,
            verified_at_ms: None,
            scope: velo_command::protocol::NukeScope::All,
            instrument_scope: None,
            attributed_instruments: vec![],
            attributed_positions: std::collections::BTreeMap::new(),
            frozen_participants: vec![],
            canceled_orders: vec![],
            reconciled_fills: vec![],
            close_attempts: vec![],
            external_orders_untouched: vec![],
            residual_positions: vec![],
            pending_intents: vec![],
            failure_reasons: vec![],
        };
        assert!(report.state.is_in_progress());

        let mut out = Vec::new();
        write_exchange(&mut out, &ExchangeResult::Nuke(report)).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(has_row(&text, &["Task ID", "nuke-1700000009000-bg55aa11"]));
        assert!(has_row(&text, &["State", "Reconciling Fills"]));
        assert!(has_row(&text, &["Account Latched", "true"]));
        assert!(has_row(
            &text,
            &[
                "Next Step",
                "Continuing in background; track task nuke-1700000009000-bg55aa11 with `query status`",
            ],
        ));
    }

    #[test]
    fn close_batch_distinguishes_submitted_incomplete_unknown_and_unsubmitted() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let sol = InstrumentId::from("SOL-USD-PERP.HYPERLIQUID");
        let filled = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            btc,
            None,
            VenueOrderId::new("90001"),
            Some(OrderSide::Sell),
            OrderType::Market,
            TimeInForce::Ioc,
            OrderStatus::Filled,
            Quantity::from("0.010"),
            Quantity::from("0.010"),
            1.into(),
            2.into(),
            3.into(),
            None,
        );
        let batch = ExchangeResult::CloseBatch(CloseBatchResult::from_items(vec![
            CloseBatchItem {
                instrument: btc,
                outcome: CloseBatchOutcome::Submitted(filled),
            },
            CloseBatchItem {
                instrument: eth,
                outcome: CloseBatchOutcome::Unknown(CommandError::new(
                    "order_outcome_unknown",
                    "Close order CLS-ETH timed out awaiting confirmation",
                )),
            },
            CloseBatchItem {
                instrument: sol,
                outcome: CloseBatchOutcome::unsubmitted(CommandError::new(
                    velo_command::protocol::CLOSE_UNSUBMITTED_DEADLINE_CODE,
                    "Close batch deadline reached before submission; order was not submitted",
                )),
            },
        ]));
        let mut out = Vec::new();
        write_exchange(&mut out, &batch).unwrap();
        let rendered = String::from_utf8(out).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "BTC-USD-PERP.HYPERLIQUID",
                "SUBMITTED",
                "90001",
                "FILLED",
                "0.010",
                "0.010",
                "-",
            ]
        ));
        assert!(has_row(
            &rendered,
            &[
                "ETH-USD-PERP.HYPERLIQUID",
                "UNKNOWN",
                "-",
                "-",
                "-",
                "-",
                "order_outcome_unknown: Close order CLS-ETH timed out awaiting confirmation",
            ]
        ));
        assert!(has_row(
            &rendered,
            &[
                "SOL-USD-PERP.HYPERLIQUID",
                "UNSUBMITTED",
                "-",
                "-",
                "-",
                "-",
                "close_deadline_exceeded: Close batch deadline reached before submission; order was not submitted",
            ]
        ));
        assert!(crate::incomplete_exchange(Some(&batch)).is_some());
    }

    #[test]
    fn close_batch_counts_only_positions_and_distinguishes_missing_details_from_empty() {
        use velo_command::protocol::{CLOSE_RESPONSE_TRUNCATED_CODE, CloseBatchSummary};

        let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let filled = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            instrument,
            None,
            VenueOrderId::new("90001"),
            Some(OrderSide::Sell),
            OrderType::Market,
            TimeInForce::Ioc,
            OrderStatus::Filled,
            Quantity::from("1"),
            Quantity::from("1"),
            1.into(),
            2.into(),
            3.into(),
            None,
        );
        let journal = "logs/velod-testnet.close-batches.jsonl";
        for (total, omitted, hint, legacy) in [
            (0, 0, false, false),
            (10, 0, false, false),
            (10, 3, true, false),
            (120, 49, true, false),
            (321, 222, true, false),
            (2, 2, true, false),
            (1, 1, true, false),
            (1, 1, false, false), // Older daemon dropped even the hint.
            (2, 2, true, true),   // No summary on the wire.
        ] {
            let mut items: Vec<_> = (omitted..total)
                .map(|_| CloseBatchItem {
                    instrument,
                    outcome: CloseBatchOutcome::Submitted(filled.clone()),
                })
                .collect();
            if hint {
                items.push(CloseBatchItem {
                    instrument,
                    outcome: CloseBatchOutcome::Failed(CommandError::new(
                        CLOSE_RESPONSE_TRUNCATED_CODE,
                        journal,
                    )),
                });
            }
            let result = ExchangeResult::CloseBatch(CloseBatchResult {
                items,
                omitted,
                summary: (!legacy).then_some(CloseBatchSummary {
                    total,
                    submitted: total,
                    filled: total,
                    ..CloseBatchSummary::default()
                }),
            });
            let mut out = Vec::new();
            write_exchange(&mut out, &result).unwrap();
            let text = String::from_utf8(out).unwrap();
            assert_eq!(text.contains("No open perpetual positions"), total == 0);
            assert_eq!(text.contains(journal), hint);
            assert_eq!(text.contains("OMITTED"), hint);
            assert_eq!(
                crate::incomplete_exchange(Some(&result)).is_some(),
                omitted > 0
            );
            if total > 0 {
                let submitted = if legacy {
                    "0".into()
                } else {
                    total.to_string()
                };
                assert!(
                    has_row(
                        &text,
                        &[
                            &total.to_string(),
                            &submitted,
                            &submitted,
                            "0",
                            "0",
                            "0",
                            "0",
                            &omitted.to_string(),
                        ]
                    ),
                    "{text}"
                );
            }
        }
    }

    #[test]
    fn close_batch_renders_response_budget_unsubmitted_and_omitted_indicator_as_incomplete() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let sol = InstrumentId::from("SOL-USD-PERP.HYPERLIQUID");
        let budget_batch = ExchangeResult::CloseBatch(CloseBatchResult::from_items(vec![
            CloseBatchItem {
                instrument: sol,
                outcome: CloseBatchOutcome::unsubmitted(CommandError::new(
                    velo_command::protocol::CLOSE_UNSUBMITTED_RESPONSE_BUDGET_CODE,
                    "Close batch IPC response frame budget reached before submission; order was not submitted",
                )),
            },
        ]));
        let mut out = Vec::new();
        write_exchange(&mut out, &budget_batch).unwrap();
        let rendered = String::from_utf8(out).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "SOL-USD-PERP.HYPERLIQUID",
                "UNSUBMITTED",
                "-",
                "-",
                "-",
                "-",
                "close_response_budget_exceeded: Close batch IPC response frame budget reached before submission; order was not submitted",
            ]
        ));
        assert!(crate::incomplete_exchange(Some(&budget_batch)).is_some());

        let truncated_batch = ExchangeResult::CloseBatch(CloseBatchResult {
            items: vec![CloseBatchItem {
                instrument: btc,
                outcome: CloseBatchOutcome::Failed(CommandError::new(
                    velo_command::protocol::CLOSE_RESPONSE_TRUNCATED_CODE,
                    "10 close receipts omitted from 64 KiB IPC frame; check velod output log for full order IDs",
                )),
            }],
            omitted: 10,
            summary: Some(velo_command::protocol::CloseBatchSummary {
                total: 10,
                flat: 0,
                submitted: 10,
                filled: 10,
                incomplete: 0,
                unknown: 0,
                failed: 0,
                unsubmitted: 0,
            }),
        });
        let mut out = Vec::new();
        write_exchange(&mut out, &truncated_batch).unwrap();
        let rendered = String::from_utf8(out).unwrap();
        assert!(has_row(
            &rendered,
            &[
                "BTC-USD-PERP.HYPERLIQUID",
                "OMITTED",
                "-",
                "-",
                "-",
                "-",
                "close_response_truncated: 10 close receipts omitted from 64 KiB IPC frame; check velod output log for full order IDs",
            ]
        ));
        assert!(rendered.contains(
            "10 additional results omitted (10 submitted, 0 unknown, 0 failed, 0 unsubmitted total)."
        ));
        assert!(crate::incomplete_exchange(Some(&truncated_batch)).is_some());
    }

    fn has_row(output: &str, cells: &[&str]) -> bool {
        output
            .lines()
            .any(|line| line.split('|').map(str::trim).eq(cells.iter().copied()))
    }
}
