use std::io::{self, Write};

use velo_command::{
    protocol::{
        AccountSummary, BookSnapshotResult, CancelBatchResult, CancelBatchStatus,
        CloseBatchOutcome, CloseBatchResult, CommandResult, DaemonExecutionMode, DaemonInfo,
        ExchangeResult, FillRecord, FundingPayment, InstrumentInfo, InstrumentPage, LimitResult,
        MarginSettings, MarketEstimate, MarketProduct, NukeReport, OrderBatchOutcome,
        OrderBatchResult, OrderReport, PositionDetails, PositionReport, QuoteSnapshot,
        RecoveryStatus, RiskStatus, TwapHistoryEntry,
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
    let name = if info.daemon_kind == velo_command::protocol::DaemonKind::Velot {
        "velot"
    } else {
        crate::daemon::daemon_name(info.environment)
    };
    let mode = if info.offline || info.environment == velo_command::protocol::Environment::Backtest
    {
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
        "{name}: running | env={} | mode={mode} | pid={} | book_feed={}",
        info.environment, info.pid, info.book_feed
    )?;
    opt_ln!(out, "active_jobs", info.active_jobs);
    opt_ln!(out, "log", &info.log_path);
    opt_ln!(out, "max_order_notional", info.max_order_notional);
    opt_ln!(out, "max_market_exposure", info.max_market_exposure);
    opt_ln!(out, "max_account_exposure", info.max_account_exposure);
    opt_ln!(out, "max_adverse_price_bps", info.max_adverse_price_bps);
    opt_ln!(out, "max_spread_bps", info.max_spread_bps);
    opt_ln!(out, "max_order_submit_rate", &info.max_order_submit_rate);
    opt_ln!(out, "max_order_modify_rate", &info.max_order_modify_rate);
    opt_ln!(out, "ws_action_inflight", info.ws_action_inflight);
    if let Some(dexes) = &info.perp_dexes {
        let scope = velo_command::dex_scope::PerpDexScope::Explicit {
            dexes: dexes.clone(),
        };
        writeln!(out, "perp_dexes: {}", scope.dex_scope_summary())?;
    }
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

fn write_quote(out: &mut impl Write, q: &QuoteSnapshot) -> io::Result<()> {
    writeln!(
        out,
        "quote {} | bid={} ({}) | ask={} ({})",
        q.instrument_id, q.bid_price, q.bid_size, q.ask_price, q.ask_size
    )
}
fn write_limit(out: &mut impl Write, l: &LimitResult) -> io::Result<()> {
    writeln!(
        out,
        "limit {} | qty={} @ {} | notional={} {}",
        l.instrument, l.quantity, l.limit_price, l.notional, l.currency
    )
}
fn write_market_estimate(out: &mut impl Write, e: &MarketEstimate) -> io::Result<()> {
    writeln!(
        out,
        "market_estimate | ref_price={} | qty={} | notional={} {}",
        e.reference_price, e.quantity, e.notional, e.currency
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
        ExchangeResult::TwapPlaced(t) => writeln!(
            out,
            "accepted twap_id={} | {} {} qty={} | minutes={} randomize={} reduce_only={}",
            t.twap_id, t.instrument, t.side, t.size, t.minutes, t.randomize, t.reduce_only
        ),
        ExchangeResult::TwapCancel(t) => {
            writeln!(
                out,
                "cancel acknowledged twap_id={} | {}",
                t.twap_id, t.instrument
            )
        }
        ExchangeResult::TwapHistory(rows) => write_twap_history(out, rows),
        ExchangeResult::OrderBatch(b) => write_order_batch(out, b),
        ExchangeResult::Amend(a) => writeln!(
            out,
            "amended order_id={} | price={} | qty={}",
            a.order_id,
            a.limit_price,
            a.quantity.map_or_else(|| "-".into(), |q| q.to_string())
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
        ExchangeResult::StrategyDeployed(a) => writeln!(
            out,
            "Deployed {} ({} bytes, verified: {})",
            a.artifact_id, a.bundle_bytes, a.verified
        ),
        ExchangeResult::AuditLogs(p) => crate::audit_logs::print(out, p),
        ExchangeResult::StrategyLogs(p) => crate::strategy_logs::print(out, p),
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
    writeln!(out, "book {} (ts_ms={})", book.instrument, book.ts_event_ms)?;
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

fn write_account(out: &mut impl Write, acc: &AccountSummary) -> io::Result<()> {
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

fn write_positions(out: &mut impl Write, positions: &[PositionReport]) -> io::Result<()> {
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
            p.instrument_id, p.side, p.quantity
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
            .map_or_else(|| "-".to_owned(), |m| format!("{m} {}", d.currency));
        let lev = d
            .leverage
            .map_or_else(|| "-".to_owned(), |l| format!("{l}x"));
        writeln!(
            out,
            "  {} | {:?} | qty={} | mark={mark} | upnl={upnl} | lev={lev}",
            p.instrument_id, p.side, p.quantity
        )?;
    }
    Ok(())
}

fn write_order(out: &mut impl Write, o: &OrderReport) -> io::Result<()> {
    let cid = o.client_order_id.as_deref().unwrap_or("-");
    let px = o.price.map_or_else(|| "MKT".to_owned(), |p| p.to_string());
    writeln!(
        out,
        "  {} | cid={cid} | vid={} | {:?} {:?} qty={} filled={} @ {px} | {:?}",
        o.instrument_id, o.venue_order_id, o.side, o.order_type, o.quantity, o.filled_qty, o.status
    )
}

fn write_orders(out: &mut impl Write, orders: &[OrderReport]) -> io::Result<()> {
    if orders.is_empty() {
        return writeln!(out, "No orders.");
    }
    for o in orders {
        write_order(out, o)?;
    }
    Ok(())
}

fn write_twap_history(out: &mut impl Write, rows: &[TwapHistoryEntry]) -> io::Result<()> {
    if rows.is_empty() {
        return writeln!(out, "No matching TWAP history.");
    }
    for t in rows {
        writeln!(
            out,
            "  twap_id={} | {} {} | {} | filled={}/{} notional={} | minutes={} randomize={} reduce_only={} | ts_ms={}",
            t.twap_id,
            t.coin,
            t.side,
            t.status,
            t.executed_size,
            t.size,
            t.executed_notional,
            t.minutes,
            t.randomize,
            t.reduce_only,
            t.ts_ms
        )?;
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

fn write_fills(out: &mut impl Write, fills: &[FillRecord]) -> io::Result<()> {
    if fills.is_empty() {
        return writeln!(out, "No fills.");
    }
    for f in fills {
        writeln!(
            out,
            "  {} | {:?} qty={} @ {} | fee={} {} | vid={}",
            f.instrument_id,
            f.side,
            f.last_qty,
            f.last_px,
            f.commission,
            f.commission_currency,
            f.venue_order_id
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
            "  ts_ms={} | amount={} {} | pos={} | rate={}",
            r.ts_ms, r.amount, r.currency, r.position_size, r.funding_rate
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
    opt_ln!(out, "execution_health", &r.execution_health);
    if r.native_unconfirmed_count > 0 {
        writeln!(
            out,
            "  native_unconfirmed={} | check query twap and query positions before retrying",
            r.native_unconfirmed_count
        )?;
    }
    if r.funding_unsettled {
        writeln!(out, "  funding=unsettled (no settlement source)")?;
    }
    if let Some(n) = &r.nuke_task {
        writeln!(out, "  position_verification={:?}", n.position_verification)?;
        if n.force_close_all
            && matches!(
                n.position_verification,
                velo_command::protocol::NukePositionVerification::Unverified
                    | velo_command::protocol::NukePositionVerification::NotApplicable
            )
        {
            writeln!(
                out,
                "  Unverified positions. 残仓尚未核实，交易所可能仍有持仓。"
            )?;
        }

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
    if r.recovering {
        writeln!(out, "  recovering=true")?;
    }
    opt_ln!(out, "halt_reason", &r.halt_reason);
    opt_ln!(out, "max_order_notional", r.max_order_notional);
    opt_ln!(out, "max_market_exposure", r.max_market_exposure);
    opt_ln!(out, "max_account_exposure", r.max_account_exposure);
    opt_ln!(out, "max_adverse_price_bps", r.max_adverse_price_bps);
    opt_ln!(out, "max_spread_bps", r.max_spread_bps);
    opt_ln!(
        out,
        "min_liquidation_buffer_bps",
        r.min_liquidation_buffer_bps
    );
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
        opt_ln!(out, "halt_reason", &s.halt_reason);
        if s.max_daily_loss.is_some() || s.max_consecutive_rejections.is_some() {
            writeln!(
                out,
                "    daily_pnl={} max_daily_loss={:?} consecutive_rejections={} max_consecutive_rejections={:?}",
                s.daily_pnl,
                s.max_daily_loss,
                s.consecutive_rejections,
                s.max_consecutive_rejections
            )?;
        }
    }
    Ok(())
}

fn write_nuke_report(out: &mut impl Write, r: &NukeReport) -> io::Result<()> {
    let canceled = r
        .canceled_orders
        .iter()
        .filter(|o| o.status == "canceled")
        .count();
    let closed = r
        .close_attempts
        .iter()
        .filter(|a| a.status == "filled" && a.filled_qty == a.requested_qty)
        .count();
    writeln!(
        out,
        "nuke {} | state={:?} | latched={} | canceled={}/{} | closed={}/{} | reported_residuals={}",
        r.task_id,
        r.state,
        r.latched,
        canceled,
        r.canceled_orders.len(),
        closed,
        r.close_attempts.len(),
        r.residual_positions.len()
    )?;

    writeln!(out, "  position_verification={:?}", r.position_verification)?;
    if r.force_close_all
        && matches!(
            r.position_verification,
            velo_command::protocol::NukePositionVerification::Unverified
                | velo_command::protocol::NukePositionVerification::NotApplicable
        )
    {
        writeln!(
            out,
            "  Unverified positions. 残仓尚未核实，交易所可能仍有持仓。"
        )?;
    }
    for p in &r.frozen_participants {
        writeln!(out, "  frozen {}: {} runs", p.participant, p.frozen_count)?;
    }
    for p in &r.residual_positions {
        writeln!(
            out,
            "  residual {} {} qty={} unattributed={}",
            p.instrument, p.side, p.quantity, p.unattributed
        )?;
    }
    if r.verified_at_ms.is_none() {
        writeln!(
            out,
            "  Unverified. Check query status, query orders, query twap and query positions before resuming."
        )?;
    }
    for reason in &r.failure_reasons {
        writeln!(out, "  error: {reason}")?;
    }
    Ok(())
}

fn write_strategy_runs(out: &mut impl Write, runs: &[StrategyStatus]) -> io::Result<()> {
    if runs.is_empty() {
        return writeln!(out, "No strategies running.");
    }
    for s in runs {
        let inst = s.instrument_id.as_deref().unwrap_or("-");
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
        if let Some(m) = &s.metrics {
            writeln!(
                out,
                "    queue_peak={} query_conflicts={} timeouts={} snapshot_hits={} denied={} rejected={} pending_acks={} untracked={}",
                m.queue_high_water,
                m.query_conflicts,
                m.query_timeouts,
                m.snapshot_hits,
                m.local_denials,
                m.rejections,
                m.pending_acks,
                m.untracked
            )?;
            for (stage, h) in &m.latency {
                if h.count != 0 {
                    writeln!(
                        out,
                        "    {stage} (us) n={} p50={} p95={} p99={} max={}",
                        h.count, h.p50_us, h.p95_us, h.p99_us, h.max_us
                    )?;
                }
            }
        }
        if let Some(err) = &s.last_error {
            writeln!(out, "    error: {err}")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;
    use velo_command::{
        command::Side,
        protocol::{TwapCancel, TwapPlaced},
    };

    use super::*;

    #[test]
    fn nuke_does_not_count_unconfirmed_actions_as_successes() {
        let report: NukeReport = serde_json::from_value(serde_json::json!({
            "task_id":"t", "account_id":"a", "state":"halted_for_manual_review",
            "force_close_all":true, "latched":true, "created_at_ms":1, "updated_at_ms":2,
            "scope":{"kind":"all"},
            "canceled_orders":[{"instrument":"BTC","side":"buy","quantity":"1","filled_qty":"0","status":"cancel_sent"}],
            "close_attempts":[{"instrument":"BTC","action_id":"c","side":"buy","requested_qty":"1","filled_qty":"0","status":"failed"}],
            "residual_positions":[{"instrument":"BTC","side":"buy","quantity":"1","unattributed":true}]
        })).unwrap();
        let mut out = Vec::new();
        write_nuke_report(&mut out, &report).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("canceled=0/1 | closed=0/1"));
        assert!(out.contains("residual BTC buy qty=1 unattributed=true"));
        assert!(out.contains("Unverified"));
    }

    #[test]
    fn amendment_prints_plain_decimals_or_a_dash() {
        for (quantity, expected) in [(Some(Decimal::new(25, 2)), "0.25"), (None, "-")] {
            let mut text = Vec::new();
            write_exchange(
                &mut text,
                &ExchangeResult::Amend(velo_command::protocol::AmendResult {
                    order_id: "42".into(),
                    cloid: "c1".into(),
                    limit_price: Decimal::new(12345, 2),
                    quantity,
                }),
            )
            .unwrap();
            assert_eq!(
                String::from_utf8(text).unwrap().trim_end(),
                format!("amended order_id=42 | price=123.45 | qty={expected}")
            );
        }
    }

    #[test]
    fn twap_output_distinguishes_acknowledgments_from_execution() {
        let render = |reply| {
            let mut text = Vec::new();
            write_exchange(&mut text, &reply).unwrap();
            String::from_utf8(text).unwrap()
        };
        let instrument = String::from("BTC-USD-PERP.HYPERLIQUID");
        let placed = render(ExchangeResult::TwapPlaced(TwapPlaced {
            twap_id: 42,
            instrument: instrument.clone(),
            side: Side::Sell,
            size: Decimal::ONE,
            minutes: 5,
            randomize: false,
            reduce_only: true,
        }));
        assert!(placed.contains("accepted twap_id=42"));
        assert!(placed.contains("sell qty=1"));
        assert!(placed.contains("reduce_only=true"));
        let canceled = render(ExchangeResult::TwapCancel(TwapCancel {
            twap_id: 42,
            instrument,
        }));
        assert!(canceled.contains("cancel acknowledged twap_id=42"));
        let history = render(ExchangeResult::TwapHistory(vec![TwapHistoryEntry {
            twap_id: 42,
            coin: "BTC".into(),
            side: Side::Sell,
            size: Decimal::ONE,
            executed_size: Decimal::new(25, 2),
            executed_notional: Decimal::from(10000),
            minutes: 5,
            randomize: false,
            reduce_only: true,
            status: "terminated".into(),
            ts_ms: 1000,
        }]));
        assert!(history.contains("twap_id=42 | BTC sell | terminated | filled=0.25/1"));
        assert!(history.contains("notional=10000"));
        assert!(render(ExchangeResult::TwapHistory(vec![])).contains("No matching TWAP"));
    }
}
