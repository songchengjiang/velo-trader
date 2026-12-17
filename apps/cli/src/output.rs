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

macro_rules! opt_ln {
    ($out:expr, $label:expr, $val:expr) => {
        if let Some(v) = $val {
            writeln!($out, "  {}: {v}", $label)?;
        }
    };
}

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
    opt_ln!(out, "log", &info.log_path);
    opt_ln!(out, "max_order_notional", info.max_order_notional);
    opt_ln!(out, "max_market_exposure", info.max_market_exposure);
    opt_ln!(out, "max_account_exposure", info.max_account_exposure);
    opt_ln!(out, "max_adverse_price_bps", info.max_adverse_price_bps);
    opt_ln!(out, "max_spread_bps", info.max_spread_bps);
    opt_ln!(out, "max_order_submit_rate", &info.max_order_submit_rate);
    opt_ln!(out, "max_order_modify_rate", &info.max_order_modify_rate);
    opt_ln!(out, "ws_action_inflight", info.ws_action_inflight);
    opt_ln!(out, "dms_timeout_secs", info.dms_timeout_secs);
    Ok(())
}

pub fn write_result(out: &mut impl Write, result: &CommandResult) -> io::Result<()> {
    if let Some(q) = &result.quote {
        write_quote(out, q)?;
    }
    if let Some(l) = &result.limit {
        write_limit(out, l)?;
    }
    if let Some(e) = &result.market_estimate {
        write_market_estimate(out, e)?;
    }
    if let Some(ex) = &result.exchange {
        write_exchange(out, ex)?;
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
        ExchangeResult::Instrument(i) => write_instrument(out, i),
        ExchangeResult::Instruments(p) => write_instruments(out, p),
        ExchangeResult::Book(b) => write_book(out, b),
        ExchangeResult::Account(a) => write_account(out, a),
        ExchangeResult::Positions(p) => write_positions(out, p),
        ExchangeResult::PositionDetails(d) => write_position_details(out, d),
        ExchangeResult::Orders(o) => write_orders(out, o),
        ExchangeResult::Order(o) | ExchangeResult::OrderStatus(Some(o)) => write_order(out, o),
        ExchangeResult::OrderStatus(None) => writeln!(out, "Order not found."),
        ExchangeResult::OrderBatch(b) => write_order_batch(out, b),
        ExchangeResult::Amend(a) => writeln!(
            out,
            "amended order_id={} | price={:?} | qty={:?}",
            a.order_id, a.limit_price, a.quantity
        ),
        ExchangeResult::Cancel(c) => writeln!(out, "canceled order_id={}", c.order_id),
        ExchangeResult::CancelBatch(b) => write_cancel_batch(out, b),
        ExchangeResult::CloseBatch(b) => write_close_batch(out, b),
        ExchangeResult::Fills(f) => write_fills(out, f),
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
        ExchangeResult::RecoveryStatus(r) => write_recovery_status(out, r),
        ExchangeResult::RiskStatus(r) => write_risk_status(out, r),
        ExchangeResult::Nuke(r) => write_nuke_report(out, r),
        ExchangeResult::ReplayStatus(r) => write_replay_status(out, r),
        ExchangeResult::StrategyRuns(r) => write_strategy_runs(out, r),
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
    writeln!(
        out,
        "  {:>14} {:>12} | {:<14} {:<12}",
        "BID_PX", "BID_SZ", "ASK_PX", "ASK_SZ"
    )?;
    for i in 0..book.bids.len().max(book.asks.len()) {
        let (bp, bs) = book
            .bids
            .get(i)
            .map_or(("-".to_owned(), "-".to_owned()), |l| {
                (l.price.to_string(), l.size.to_string())
            });
        let (ap, a_s) = book
            .asks
            .get(i)
            .map_or(("-".to_owned(), "-".to_owned()), |l| {
                (l.price.to_string(), l.size.to_string())
            });
        writeln!(out, "  {bp:>14} {bs:>12} | {ap:<14} {a_s:<12}")?;
    }
    Ok(())
}

fn write_account(out: &mut impl Write, acc: &AccountState) -> io::Result<()> {
    writeln!(out, "account {}", acc.account_id)?;
    for b in &acc.balances {
        writeln!(
            out,
            "  {} | total={} | free={} | locked={}",
            b.currency, b.total, b.free, b.locked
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
        let mark = d
            .mark_price
            .map_or_else(|| "-".to_owned(), |m| m.to_string());
        let upnl = d
            .unrealized_pnl
            .map_or_else(|| "-".to_owned(), |m| m.to_string());
        let lev = d
            .leverage
            .map_or_else(|| "-".to_owned(), |l| format!("{l}x"));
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
            | OrderBatchOutcome::Unknown(e) => writeln!(
                out,
                "  {} | error [{}]: {}",
                item.client_order_id, e.code, e.message
            )?,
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
                writeln!(out, "  {} | [{}]: {}", item.instrument, e.code, e.message)?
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
    opt_ln!(out, "last_error", &r.last_error);
    if r.funding_unsettled {
        writeln!(out, "  funding=unsettled (no settlement source)")?;
    }
    if let Some(n) = &r.nuke_task {
        writeln!(
            out,
            "  last_nuke: {} | state={:?} | latched={}",
            n.task_id, n.state, n.latched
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
    opt_ln!(out, "max_order_notional", r.max_order_notional);
    opt_ln!(out, "max_market_exposure", r.max_market_exposure);
    opt_ln!(out, "max_account_exposure", r.max_account_exposure);
    opt_ln!(out, "max_adverse_price_bps", r.max_adverse_price_bps);
    opt_ln!(out, "max_spread_bps", r.max_spread_bps);
    opt_ln!(out, "max_daily_loss", r.max_daily_loss);
    if let Some(v) = r.max_drawdown_pct {
        writeln!(out, "  max_drawdown_pct: {v}%")?;
    }
    opt_ln!(out, "max_open_orders", r.max_open_orders);
    opt_ln!(out, "max_order_submit_rate", &r.max_order_submit_rate);
    opt_ln!(out, "max_cancel_rate", &r.max_cancel_rate);
    opt_ln!(out, "current_equity", r.current_equity);
    opt_ln!(out, "peak_equity", r.peak_equity);
    opt_ln!(out, "day_start_equity", r.day_start_equity);
    if r.audit_dropped > 0 {
        writeln!(out, "  audit_dropped: {}", r.audit_dropped)?;
    }
    if !r.total_open_notional.is_zero() {
        writeln!(out, "  total_open_notional: {}", r.total_open_notional)?;
    }
    for (sid, s) in &r.per_strategy {
        writeln!(
            out,
            "  strategy {sid} | paused={} | open_notional={} | max_order={:?} | max_exposure={:?} | max_open={:?}",
            s.paused,
            s.open_notional,
            s.max_order_notional,
            s.max_market_exposure,
            s.max_open_orders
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
        writeln!(out, "  frozen {}: {} runs", p.participant, p.frozen_count)?;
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
    opt_ln!(out, "error", &r.error);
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
        let dropped = if s.bars_dropped > 0 {
            format!("{} ({} bars)", s.market_events_dropped, s.bars_dropped)
        } else {
            s.market_events_dropped.to_string()
        };
        writeln!(
            out,
            "  {} ({}) | state={} | inst={inst} | quotes={} trades={} bars={} | dropped={dropped}",
            s.name,
            s.run_id,
            s.state.as_str(),
            s.quotes_processed,
            s.trades_processed,
            s.bars_processed
        )?;
        if let Some(err) = &s.last_error {
            writeln!(out, "    error: {err}")?;
        }
    }
    Ok(())
}
