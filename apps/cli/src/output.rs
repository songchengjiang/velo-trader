use std::io::{self, Write};

use nautilus_model::{
    data::QuoteTick,
    events::AccountState,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
};
use velo_command::{
    protocol::{
        BookSnapshotResult, CancelBatchResult, CancelBatchStatus, CloseBatchOutcome,
        CloseBatchResult, CommandResult, DaemonExecutionMode, DaemonInfo, ExchangeResult,
        FundingPayment, InstrumentInfo, InstrumentPage, LimitResult, MarginSettings,
        MarketEstimate, MarketProduct, NukeReport, OrderBatchOutcome, OrderBatchResult,
        PositionDetails, RecoveryStatus, ReplayStatus, RiskStatus,
    },
    strategy::StrategyStatus,
};

pub fn write_daemon_status(out: &mut impl Write, info: &DaemonInfo) -> io::Result<()> {
    let mode = if info.offline {
        "offline"
    } else {
        match info.execution_mode() {
            DaemonExecutionMode::Live => "live",
            DaemonExecutionMode::ReadOnly => "read-only",
            DaemonExecutionMode::Simulated => "simulated",
        }
    };
    writeln!(
        out,
        "velod: running | env={} | mode={mode} | pid={} | book_feed={}",
        info.environment, info.pid, info.book_feed
    )?;
    if let Some(log) = &info.log_path {
        writeln!(out, "  log: {log}")?;
    }
    if let Some(n) = info.max_order_notional {
        writeln!(out, "  max_order_notional: {n}")?;
    }
    if let Some(n) = info.max_market_exposure {
        writeln!(out, "  max_market_exposure: {n}")?;
    }
    if let Some(n) = info.max_account_exposure {
        writeln!(out, "  max_account_exposure: {n}")?;
    }
    if let Some(bps) = info.max_adverse_price_bps {
        writeln!(out, "  max_adverse_price_bps: {bps}")?;
    }
    if let Some(bps) = info.max_spread_bps {
        writeln!(out, "  max_spread_bps: {bps}")?;
    }
    if let Some(rate) = &info.max_order_submit_rate {
        writeln!(out, "  max_order_submit_rate: {rate}")?;
    }
    if let Some(rate) = &info.max_order_modify_rate {
        writeln!(out, "  max_order_modify_rate: {rate}")?;
    }
    if let Some(limit) = info.ws_action_inflight {
        writeln!(out, "  ws_action_inflight: {limit}")?;
    }
    Ok(())
}

pub fn write_result(out: &mut impl Write, result: &CommandResult) -> io::Result<()> {
    if let Some(quote) = &result.quote {
        write_quote(out, quote)?;
    }
    if let Some(limit) = &result.limit {
        write_limit(out, limit)?;
    }
    if let Some(est) = &result.market_estimate {
        write_market_estimate(out, est)?;
    }
    if let Some(exchange) = &result.exchange {
        write_exchange(out, exchange)?;
    }
    Ok(())
}

fn write_quote(out: &mut impl Write, q: &QuoteTick) -> io::Result<()> {
    writeln!(
        out,
        "quote {} | bid={} ({}) | ask={} ({})",
        q.instrument_id, q.bid_price, q.bid_size, q.ask_price, q.ask_size
    )
}

fn write_limit(out: &mut impl Write, l: &LimitResult) -> io::Result<()> {
    writeln!(
        out,
        "limit {} | qty={} @ {} | notional={}",
        l.instrument, l.quantity, l.limit_price, l.notional
    )
}

fn write_market_estimate(out: &mut impl Write, e: &MarketEstimate) -> io::Result<()> {
    writeln!(
        out,
        "market_estimate | ref_price={} | qty={} | notional={}",
        e.reference_price, e.quantity, e.notional
    )
}

fn write_exchange(out: &mut impl Write, ex: &ExchangeResult) -> io::Result<()> {
    match ex {
        ExchangeResult::Instrument(info) => write_instrument(out, info),
        ExchangeResult::Instruments(page) => write_instruments(out, page),
        ExchangeResult::Book(book) => write_book(out, book),
        ExchangeResult::Account(acc) => write_account(out, acc),
        ExchangeResult::Positions(positions) => write_positions(out, positions),
        ExchangeResult::PositionDetails(details) => write_position_details(out, details),
        ExchangeResult::Orders(orders) => write_orders(out, orders),
        ExchangeResult::Order(order) => write_order(out, order),
        ExchangeResult::OrderStatus(Some(order)) => write_order(out, order),
        ExchangeResult::OrderStatus(None) => writeln!(out, "Order not found."),
        ExchangeResult::OrderBatch(batch) => write_order_batch(out, batch),
        ExchangeResult::Amend(amend) => writeln!(
            out,
            "amended order_id={} | price={:?} | qty={:?}",
            amend.order_id, amend.limit_price, amend.quantity
        ),
        ExchangeResult::Cancel(cancel) => writeln!(out, "canceled order_id={}", cancel.order_id),
        ExchangeResult::CancelBatch(batch) => write_cancel_batch(out, batch),
        ExchangeResult::CloseBatch(batch) => write_close_batch(out, batch),
        ExchangeResult::Fills(fills) => write_fills(out, fills),
        ExchangeResult::Funding(rows) => write_funding(out, rows),
        ExchangeResult::MarginSettings(ms) => write_margin_settings(out, ms),
        ExchangeResult::MarginSettingsChange(chg) => {
            write_margin_settings(out, &chg.requested)?;
            if let Some(obs) = &chg.observed {
                write!(out, "  observed: ")?;
                write_margin_settings(out, obs)?;
            }
            Ok(())
        }
        ExchangeResult::RecoveryStatus(rec) => write_recovery_status(out, rec),
        ExchangeResult::RiskStatus(risk) => write_risk_status(out, risk),
        ExchangeResult::Nuke(report) => write_nuke_report(out, report),
        ExchangeResult::ReplayStatus(replay) => write_replay_status(out, replay),
        ExchangeResult::StrategyRuns(runs) => write_strategy_runs(out, runs),
    }
}

fn write_instrument(out: &mut impl Write, i: &InstrumentInfo) -> io::Result<()> {
    let prod = match i.product {
        MarketProduct::Perpetual => "perp",
        MarketProduct::Hip3 => "hip3",
        MarketProduct::Spot => "spot",
        MarketProduct::Outcome => "outcome",
    };
    writeln!(
        out,
        "{} ({prod}) | id={} | tick={} | step={}",
        i.symbol, i.instrument, i.price_increment, i.size_increment
    )
}

fn write_instruments(out: &mut impl Write, page: &InstrumentPage) -> io::Result<()> {
    writeln!(
        out,
        "instruments (page {} | showing {}/{})",
        page.page,
        page.instruments.len(),
        page.total
    )?;
    for info in &page.instruments {
        write!(out, "  ")?;
        write_instrument(out, info)?;
    }
    Ok(())
}

fn write_book(out: &mut impl Write, book: &BookSnapshotResult) -> io::Result<()> {
    writeln!(out, "book {} (ts_ns={})", book.instrument, book.ts_event)?;
    writeln!(out, "  {:>14} {:>12} | {:<14} {:<12}", "BID_PX", "BID_SZ", "ASK_PX", "ASK_SZ")?;
    let rows = book.bids.len().max(book.asks.len());
    for i in 0..rows {
        let (bp, bs) = book
            .bids
            .get(i)
            .map_or(("-".to_owned(), "-".to_owned()), |l| (l.price.to_string(), l.size.to_string()));
        let (ap, a_s) = book
            .asks
            .get(i)
            .map_or(("-".to_owned(), "-".to_owned()), |l| (l.price.to_string(), l.size.to_string()));
        writeln!(out, "  {bp:>14} {bs:>12} | {ap:<14} {a_s:<12}")?;
    }
    Ok(())
}

fn write_account(out: &mut impl Write, acc: &AccountState) -> io::Result<()> {
    writeln!(out, "account {}", acc.account_id)?;
    for bal in &acc.balances {
        writeln!(
            out,
            "  {} | total={} | free={} | locked={}",
            bal.currency, bal.total, bal.free, bal.locked
        )?;
    }
    Ok(())
}

fn write_positions(out: &mut impl Write, positions: &[PositionStatusReport]) -> io::Result<()> {
    if positions.is_empty() {
        return writeln!(out, "No open positions.");
    }
    for p in positions {
        let avg = p
            .avg_px_open
            .map_or_else(|| "-".to_owned(), |d| d.normalize().to_string());
        writeln!(
            out,
            "  {} | {:?} | qty={} | avg_px={avg}",
            p.instrument_id, p.position_side, p.quantity
        )?;
    }
    Ok(())
}

fn write_position_details(out: &mut impl Write, details: &[PositionDetails]) -> io::Result<()> {
    if details.is_empty() {
        return writeln!(out, "No open positions.");
    }
    for d in details {
        let p = &d.position;
        let mark = d.mark_price.map_or_else(|| "-".to_owned(), |m| m.to_string());
        let upnl = d
            .unrealized_pnl
            .map_or_else(|| "-".to_owned(), |m| m.to_string());
        let lev = d.leverage.map_or_else(|| "-".to_owned(), |l| format!("{l}x"));
        writeln!(
            out,
            "  {} | {:?} | qty={} | mark={mark} | upnl={upnl} | lev={lev}",
            p.instrument_id, p.position_side, p.quantity
        )?;
    }
    Ok(())
}

fn write_order(out: &mut impl Write, o: &OrderStatusReport) -> io::Result<()> {
    let cid = o
        .client_order_id
        .map_or_else(|| "-".to_owned(), |c| c.to_string());
    let px = o.price.map_or_else(|| "MKT".to_owned(), |p| p.to_string());
    writeln!(
        out,
        "  {} | cid={cid} | vid={} | {:?} {:?} qty={} filled={} @ {px} | {:?}",
        o.instrument_id,
        o.venue_order_id,
        o.order_side,
        o.order_type,
        o.quantity,
        o.filled_qty,
        o.order_status
    )
}

fn write_orders(out: &mut impl Write, orders: &[OrderStatusReport]) -> io::Result<()> {
    if orders.is_empty() {
        return writeln!(out, "No orders.");
    }
    for o in orders {
        write_order(out, o)?;
    }
    Ok(())
}

fn write_order_batch(out: &mut impl Write, b: &OrderBatchResult) -> io::Result<()> {
    writeln!(
        out,
        "batch {} | accepted={} filled={} canceled={} denied={} rejected={} unknown={}",
        b.instrument, b.accepted, b.filled, b.canceled, b.denied, b.rejected, b.unknown
    )?;
    for item in &b.orders {
        match &item.outcome {
            OrderBatchOutcome::Accepted(r)
            | OrderBatchOutcome::Filled(r)
            | OrderBatchOutcome::Canceled(r) => write_order(out, r)?,
            OrderBatchOutcome::Denied(e)
            | OrderBatchOutcome::Rejected(e)
            | OrderBatchOutcome::Unknown(e) => {
                writeln!(out, "  {} | error [{}]: {}", item.client_order_id, e.code, e.message)?;
            }
        }
    }
    Ok(())
}

fn write_cancel_batch(out: &mut impl Write, b: &CancelBatchResult) -> io::Result<()> {
    writeln!(
        out,
        "cancel_batch | canceled={} rejected={} unknown={} not_sent={}",
        b.canceled, b.rejected, b.unknown, b.not_sent
    )?;
    for item in &b.items {
        let tag = match item.status {
            CancelBatchStatus::Canceled => "canceled",
            CancelBatchStatus::Rejected => "rejected",
            CancelBatchStatus::Unknown => "unknown",
            CancelBatchStatus::NotSent => "not_sent",
        };
        match &item.message {
            Some(msg) => writeln!(out, "  {} | {tag} | {msg}", item.order_id)?,
            None => writeln!(out, "  {} | {tag}", item.order_id)?,
        }
    }
    if b.omitted > 0 {
        writeln!(out, "  Omitted: {}", b.omitted)?;
    }
    Ok(())
}

fn write_close_batch(out: &mut impl Write, b: &CloseBatchResult) -> io::Result<()> {
    let s = b.effective_summary();
    writeln!(
        out,
        "close_batch | submitted={} filled={} failed={} unknown={} unsubmitted={}",
        s.submitted, s.filled, s.failed, s.unknown, s.unsubmitted
    )?;
    for item in &b.items {
        match &item.outcome {
            CloseBatchOutcome::Flat => writeln!(out, "  {} | flat", item.instrument)?,
            CloseBatchOutcome::Submitted(r) => write_order(out, r)?,
            CloseBatchOutcome::Failed(e) | CloseBatchOutcome::Unknown(e) => {
                writeln!(out, "  {} | [{}]: {}", item.instrument, e.code, e.message)?;
            }
        }
    }
    Ok(())
}

fn write_fills(out: &mut impl Write, fills: &[FillReport]) -> io::Result<()> {
    if fills.is_empty() {
        return writeln!(out, "No fills.");
    }
    for f in fills {
        writeln!(
            out,
            "  {} | {:?} qty={} @ {} | fee={} | vid={}",
            f.instrument_id, f.order_side, f.last_qty, f.last_px, f.commission, f.venue_order_id
        )?;
    }
    Ok(())
}

fn write_funding(out: &mut impl Write, rows: &[FundingPayment]) -> io::Result<()> {
    if rows.is_empty() {
        return writeln!(out, "No funding payments.");
    }
    for r in rows {
        writeln!(
            out,
            "  ts_ms={} | amount={} | pos={} | rate={}",
            r.ts_ms, r.amount, r.position_size, r.funding_rate
        )?;
    }
    Ok(())
}

fn write_margin_settings(out: &mut impl Write, ms: &MarginSettings) -> io::Result<()> {
    writeln!(out, "margin | leverage={}x | mode={}", ms.leverage, ms.mode)
}

fn write_recovery_status(out: &mut impl Write, r: &RecoveryStatus) -> io::Result<()> {
    writeln!(
        out,
        "status | state={:?} | account_configured={} | execution_connected={}",
        r.state, r.account_configured, r.execution_connected
    )?;
    if let Some(err) = &r.last_error {
        writeln!(out, "  last_error: {err}")?;
    }
    if let Some(nuke) = &r.nuke_task {
        writeln!(
            out,
            "  last_nuke: {} | state={:?} | latched={}",
            nuke.task_id, nuke.state, nuke.latched
        )?;
    }
    Ok(())
}

fn write_risk_status(out: &mut impl Write, r: &RiskStatus) -> io::Result<()> {
    writeln!(
        out,
        "risk | paused={} | open_orders={}",
        r.paused, r.open_orders_count
    )?;
    if let Some(v) = r.max_order_notional {
        writeln!(out, "  max_order_notional: {v}")?;
    }
    if let Some(v) = r.max_market_exposure {
        writeln!(out, "  max_market_exposure: {v}")?;
    }
    if let Some(v) = r.max_account_exposure {
        writeln!(out, "  max_account_exposure: {v}")?;
    }
    if let Some(v) = r.max_adverse_price_bps {
        writeln!(out, "  max_adverse_price_bps: {v}")?;
    }
    if let Some(v) = r.max_spread_bps {
        writeln!(out, "  max_spread_bps: {v}")?;
    }
    if let Some(v) = r.max_daily_loss {
        writeln!(out, "  max_daily_loss: {v}")?;
    }
    if let Some(v) = r.max_drawdown_pct {
        writeln!(out, "  max_drawdown_pct: {v}%")?;
    }
    if let Some(v) = r.max_open_orders {
        writeln!(out, "  max_open_orders: {v}")?;
    }
    if let Some(v) = &r.max_order_submit_rate {
        writeln!(out, "  max_order_submit_rate: {v}")?;
    }
    if let Some(v) = &r.max_cancel_rate {
        writeln!(out, "  max_cancel_rate: {v}")?;
    }
    if let Some(v) = r.current_equity {
        writeln!(out, "  current_equity: {v}")?;
    }
    if let Some(v) = r.peak_equity {
        writeln!(out, "  peak_equity: {v}")?;
    }
    if let Some(v) = r.day_start_equity {
        writeln!(out, "  day_start_equity: {v}")?;
    }
    if !r.total_open_notional.is_zero() {
        writeln!(out, "  total_open_notional: {}", r.total_open_notional)?;
    }
    for (sid, s) in &r.per_strategy {
        writeln!(
            out,
            "  strategy {sid} | paused={} | open_notional={} | max_order={:?} | max_exposure={:?} | max_open={:?}",
            s.paused, s.open_notional, s.max_order_notional, s.max_market_exposure, s.max_open_orders
        )?;
    }
    Ok(())
}

fn write_nuke_report(out: &mut impl Write, r: &NukeReport) -> io::Result<()> {
    writeln!(
        out,
        "nuke {} | state={:?} | latched={} | canceled={} | closed={} | residuals={}",
        r.task_id,
        r.state,
        r.latched,
        r.canceled_orders.len(),
        r.close_attempts.len(),
        r.residual_positions.len()
    )?;
    for p in &r.frozen_participants {
        writeln!(
            out,
            "  frozen {}: {} runs",
            p.participant, p.frozen_count
        )?;
    }
    for reason in &r.failure_reasons {
        writeln!(out, "  error: {reason}")?;
    }
    Ok(())
}

fn write_replay_status(out: &mut impl Write, r: &ReplayStatus) -> io::Result<()> {
    writeln!(
        out,
        "replay | state={:?} | job_id={:?} | frames={} | time_ms={:?}",
        r.state, r.job_id, r.frames, r.time_ms
    )?;
    if let Some(err) = &r.error {
        writeln!(out, "  error: {err}")?;
    }
    Ok(())
}

fn write_strategy_runs(out: &mut impl Write, runs: &[StrategyStatus]) -> io::Result<()> {
    if runs.is_empty() {
        return writeln!(out, "No strategies running.");
    }
    for s in runs {
        let inst = s
            .instrument_id
            .map_or_else(|| "-".to_owned(), |id| id.to_string());
        let dropped_text = if s.bars_dropped > 0 {
            format!("{} ({} bars)", s.market_events_dropped, s.bars_dropped)
        } else {
            s.market_events_dropped.to_string()
        };
        writeln!(
            out,
            "  {} ({}) | state={} | inst={inst} | quotes={} trades={} bars={} | dropped={dropped_text}",
            s.name,
            s.run_id,
            s.state.as_str(),
            s.quotes_processed,
            s.trades_processed,
            s.bars_processed,
        )?;
        if let Some(err) = &s.last_error {
            writeln!(out, "    error: {err}")?;
        }
    }
    Ok(())
}
