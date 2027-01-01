// SPDX-License-Identifier: LGPL-3.0-or-later
//! Job-local analytics. Monetary values keep the same decimal precision as the ledger.
use crate::{execution::host::BacktestReturnStats, replay::ExecutionFeed};
use nautilus_common::cache::Cache;
use nautilus_model::{
    enums::{LiquiditySide, OrderSide},
    identifiers::{ClientOrderId, InstrumentId},
    position::Position,
    reports::FillReport,
};
use rust_decimal::Decimal as D;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use velo_command::protocol::BacktestSummary;

#[derive(Debug, Clone, Serialize)]
pub struct Cycle {
    pub cycle_id: usize,
    pub instrument: InstrumentId,
    pub side: OrderSide,
    pub ts_opened_ms: u64,
    pub ts_closed_ms: u64,
    pub duration_ms: u64,
    pub peak_qty: D,
    pub avg_px_open: D,
    pub avg_px_close: Option<D>,
    pub gross_pnl: D,
    pub commission: D,
    pub net_pnl: D,
    pub return_bps: Option<D>,
}
impl Cycle {
    pub(crate) fn new(p: &Position) -> Self {
        let commission: D = p
            .events
            .iter()
            .filter_map(|e| e.commission)
            .map(|m| m.as_decimal())
            .sum();
        let net_pnl = p.realized_pnl.map_or(D::ZERO, |m| m.as_decimal());
        let peak_qty = p.peak_qty.as_decimal();
        let return_bps = p
            .avg_px_open
            .checked_mul(peak_qty)
            .and_then(|n| net_pnl.checked_div(n))
            .and_then(|r| r.checked_mul(D::from(10000)));
        Self {
            cycle_id: 0,
            instrument: p.instrument_id,
            side: p.entry,
            ts_opened_ms: p.ts_opened.as_millis(),
            ts_closed_ms: p.ts_closed.unwrap_or(p.ts_last).as_millis(),
            duration_ms: p.duration_ns.as_u64() / 1_000_000,
            peak_qty,
            avg_px_open: p.avg_px_open,
            avg_px_close: p.avg_px_close,
            gross_pnl: net_pnl + commission,
            commission,
            net_pnl,
            return_bps,
        }
    }
}

fn ratio(x: D, y: D) -> Option<D> {
    x.checked_div(y).map(|v| v.normalize())
}

pub(crate) fn trading(cycles: &[Cycle], open: usize, unrealized: D) -> Value {
    let mut times = Vec::with_capacity(cycles.len());
    let (mut wins, mut losses, mut run_w, mut run_l, mut max_w, mut max_l) =
        (0usize, 0usize, 0, 0, 0, 0);
    let (mut profit, mut loss) = (D::ZERO, D::ZERO);
    for c in cycles {
        times.push(c.duration_ms);
        let p = c.net_pnl;
        if p > D::ZERO {
            wins += 1;
            profit += p;
            run_w += 1;
            max_w = max_w.max(run_w)
        } else {
            run_w = 0
        }
        if p < D::ZERO {
            losses += 1;
            loss -= p;
            run_l += 1;
            max_l = max_l.max(run_l)
        } else {
            run_l = 0
        }
    }
    times.sort_unstable();
    let n = times.len();
    let rank = |pct: usize| (pct * n).div_ceil(100).checked_sub(1).map(|i| times[i]);
    let aw = ratio(profit, wins.into());
    let al = ratio(loss, losses.into());
    let no_win = (wins == 0).then_some("no_winning_trades");
    let no_loss = (losses == 0).then_some("no_losing_trades");
    let empty = (n == 0).then_some("no_closed_trades");
    json!({
        "closed_position_count": n,
        "open_position_count": open,
        "unrealized_pnl": unrealized,
        "wins": wins,
        "losses": losses,
        "breakeven": n-wins-losses,
        "win_rate": ratio(wins.into(),n.into()),
        "win_rate_unavailable_reason": empty,
        "avg_win": aw,
        "avg_win_unavailable_reason": no_win,
        "avg_loss": al,
        "avg_loss_unavailable_reason": no_loss,
        "payoff_ratio": aw.zip(al).and_then(|(w,l)|ratio(w,l)),
        "payoff_ratio_unavailable_reason": no_win.or(no_loss),
        "profit_factor": ratio(profit,loss),
        "profit_factor_unavailable_reason": no_loss,
        "expectancy": ratio(profit-loss,n.into()),
        "expectancy_unavailable_reason": empty,
        "max_consecutive_wins": max_w,
        "max_consecutive_losses": max_l,
        "largest_win": cycles.iter().map(|c|c.net_pnl).filter(|p|*p>D::ZERO).max(),
        "largest_win_unavailable_reason": no_win,
        "largest_loss": cycles.iter().map(|c|c.net_pnl).filter(|p|*p<D::ZERO).min(),
        "largest_loss_unavailable_reason": no_loss,
        "avg_hold_ms": ratio(times.iter().copied().map(D::from).sum(),n.into()),
        "median_hold_ms": rank(50),
        "p95_hold_ms": rank(95),
        "min_hold_ms": times.first(),
        "max_hold_ms": times.last(),
        "hold_ms_unavailable_reason": empty,
        "unavailable_reason": empty
    })
}

#[derive(Default, Clone, Debug, Serialize)]
pub(crate) struct Drawdown {
    pub max_drawdown_abs: D,
    pub max_drawdown_pct: D,
    max_drawdown_peak_ts_ms: Option<u64>,
    max_drawdown_trough_ts_ms: Option<u64>,
    max_drawdown_recovery_ts_ms: Option<u64>,
    max_drawdown_recovered: bool,
    max_drawdown_duration_ms: u64,
    underwater_pct: Option<D>,
    #[serde(skip)]
    peak: D,
    #[serde(skip)]
    peak_ts: Option<u64>,
    #[serde(skip)]
    below: Option<u64>,
    #[serde(skip)]
    underwater: u64,
}
impl Drawdown {
    pub fn new(initial: D) -> Self {
        Self {
            peak: initial,
            ..Self::default()
        }
    }
    pub fn record(&mut self, ts: u64, eq: D) -> (D, D) {
        self.peak_ts.get_or_insert(ts);
        if eq >= self.peak {
            if let Some(start) = self.below.take() {
                let duration = ts.saturating_sub(start);
                self.max_drawdown_duration_ms = self.max_drawdown_duration_ms.max(duration);
                self.underwater += duration;
                if self.max_drawdown_trough_ts_ms.is_some() && !self.max_drawdown_recovered {
                    self.max_drawdown_recovery_ts_ms = Some(ts);
                    self.max_drawdown_recovered = true;
                }
            }
            self.peak = eq;
            self.peak_ts = Some(ts);
            return (D::ZERO, D::ZERO);
        }
        self.below.get_or_insert(ts);
        let abs = self.peak - eq;
        let pct = ratio(abs, self.peak)
            .and_then(|x| x.checked_mul(D::ONE_HUNDRED))
            .unwrap_or_default()
            .normalize();
        self.max_drawdown_abs = self.max_drawdown_abs.max(abs);
        if pct > self.max_drawdown_pct {
            self.max_drawdown_pct = pct;
            self.max_drawdown_peak_ts_ms = self.peak_ts;
            self.max_drawdown_trough_ts_ms = Some(ts);
            self.max_drawdown_recovery_ts_ms = None;
            self.max_drawdown_recovered = false;
        }
        (abs, pct)
    }
    pub fn finish(&mut self, start: u64, end: u64) {
        let pending = self.below.map_or(0, |ts| end.saturating_sub(ts));
        self.max_drawdown_duration_ms = self.max_drawdown_duration_ms.max(pending);
        self.underwater_pct = ratio(
            D::from(self.underwater + pending) * D::ONE_HUNDRED,
            D::from(end.saturating_sub(start)),
        );
    }
}

pub(crate) fn performance(
    s: &BacktestSummary,
    stats: &BacktestReturnStats,
    downside: f64,
    invalid: bool,
    dd: D,
) -> Value {
    let span = s
        .end_time_ms
        .unwrap_or_default()
        .saturating_sub(s.start_time_ms.unwrap_or_default());
    let initial = s.initial_balance.unwrap_or_default();
    let net = s.final_equity.map(|m| m - initial);
    let total = net
        .and_then(|p| ratio(p, initial))
        .and_then(|x| x.checked_mul(D::ONE_HUNDRED));
    let annual = total
        .and_then(|p| p.checked_mul(D::from(31_536_000_000u64)))
        .and_then(|p| ratio(p, span.into()));
    let calmar = annual.and_then(|p| ratio(p, dd));
    let n = stats.sample_count;
    let reason = if invalid {
        Some("non_positive_equity")
    } else if n < 2 {
        Some("insufficient_return_samples")
    } else if downside == 0.0 {
        Some("zero_downside_deviation")
    } else {
        None
    };
    let sortino = stats
        .mean_return
        .filter(|_| reason.is_none())
        .map(|m| m / (downside / n as f64).sqrt() * stats.annualization_periods_per_year.sqrt())
        .filter(|x| x.is_finite());
    let mut out = json!(stats);
    let extra = json!({
        "net_pnl": net,
        "total_return_pct": total,
        "annualized_return_pct": annual,
        "annualized_unreliable": span<86_400_000,
        "annualized_return_pct_unavailable_reason": annual.is_none().then_some(if span==0{"zero_duration"}else{"invalid_equity"
    }),
 "sortino":sortino,"sortino_unavailable_reason":reason.or_else(||sortino.is_none().then_some("non_finite_return")),
 "calmar":calmar,"calmar_unavailable_reason":calmar.is_none().then_some(if dd.is_zero(){"zero_drawdown"}else{"annualized_return_unavailable"})});
    out.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    out
}

#[derive(Clone, Copy)]
pub(crate) struct ArrivalRef {
    touch_px: D,
    mid_px: D,
    ts_submit_ms: u64,
    basis: &'static str,
}
pub(crate) type Arrivals = HashMap<ClientOrderId, ArrivalRef>;
impl ArrivalRef {
    pub fn capture(
        cache: &Cache,
        id: InstrumentId,
        side: OrderSide,
        ts_submit_ms: u64,
        feed: Option<ExecutionFeed>,
    ) -> Option<Self> {
        let (touch_px, mid_px, basis) = match feed {
            Some(ExecutionFeed::Trades) => {
                let px = cache.trade(&id)?.price.as_decimal();
                (px, px, "last_px")
            }
            Some(ExecutionFeed::LastBar(bt)) => {
                let px = cache.bar(&bt)?.close.as_decimal();
                (px, px, "bar.close")
            }
            _ => {
                let (bid, ask) = if feed != Some(ExecutionFeed::Quotes)
                    && let Some(book) = cache.order_book(&id)
                    && let (Some(b), Some(a)) = (book.best_bid_price(), book.best_ask_price())
                {
                    (b, a)
                } else {
                    let q = cache.quote(&id)?;
                    (q.bid_price, q.ask_price)
                };
                let touch = if side == OrderSide::Buy { ask } else { bid };
                (
                    touch.as_decimal(),
                    (bid.as_decimal() + ask.as_decimal()) / D::TWO,
                    "arrival_bbo_touch_vs_fill_px",
                )
            }
        };
        (touch_px > D::ZERO).then_some(Self {
            touch_px,
            mid_px,
            ts_submit_ms,
            basis,
        })
    }
}

pub(crate) fn costs(
    s: &BacktestSummary,
    fills: &[FillReport],
    refs: &Arrivals,
    ledger: &[Value],
    cycles: &[Cycle],
) -> Value {
    let (mut maker, mut taker, mut slip, mut impact, mut improvement, mut weighted, mut volume) = (
        D::ZERO,
        D::ZERO,
        D::ZERO,
        D::ZERO,
        D::ZERO,
        D::ZERO,
        D::ZERO,
    );
    let (mut missing_m, mut missing_t) = (false, false);
    let mut bases = BTreeSet::new();
    for f in fills {
        let is_maker = f.liquidity_side == LiquiditySide::Maker;
        if is_maker {
            maker += f.commission.as_decimal()
        } else {
            taker += f.commission.as_decimal()
        }
        let Some(r) = f
            .client_order_id
            .and_then(|k| refs.get(&k))
            .filter(|r| r.ts_submit_ms <= f.ts_event.as_millis())
        else {
            if is_maker {
                missing_m = true
            } else {
                missing_t = true
            }
            continue;
        };
        bases.insert(r.basis);
        let px = f.last_px.as_decimal();
        let qty = f.last_qty.as_decimal();
        let signed = if f.order_side == OrderSide::Buy {
            qty
        } else {
            -qty
        };
        let delta = (px - r.touch_px) * signed;
        if is_maker {
            improvement -= delta
        } else {
            slip += delta;
            impact += (px - r.mid_px) * signed;
            // Notional weight is fill price times quantity. The signed
            // price difference already includes the quantity.
            weighted += delta / r.touch_px * px;
            volume += qty * px;
        }
    }
    let mut paid = D::ZERO;
    let mut received = D::ZERO;
    for flow in ledger
        .iter()
        .filter_map(|v| v.get("cashflow"))
        .filter_map(|v| serde_json::from_value::<D>(v.clone()).ok())
    {
        if flow < D::ZERO {
            paid -= flow
        } else {
            received += flow
        }
    }
    let gross_profit: D = cycles.iter().map(|c| c.gross_pnl.max(D::ZERO)).sum();
    let basis = match bases.len() {
        0 => None,
        1 => bases.first().copied(),
        _ => Some("mixed"),
    };
    let bps = ratio(weighted, volume).and_then(|x| x.checked_mul(D::from(10000)));
    json!({
        "maker_fees": maker.normalize(),
        "taker_fees": taker.normalize(),
        "total_fees": s.total_fees,
        "funding_cashflow": s.funding_cashflow,
        "funding_paid": paid,
        "funding_received": received,
        "funding_disabled": s.funding_disabled,
        "fee_to_gross_profit_ratio": ratio(s.total_fees,gross_profit),
        "fee_to_gross_profit_ratio_unavailable_reason": gross_profit.is_zero().then_some("no_gross_profit"),
        "slippage_basis": basis,
        "slippage_bases": bases,
        "slippage_unavailable_reason": (missing_m||missing_t).then_some("missing_arrival_reference"),
        "taker_slippage_usdc": (!missing_t).then_some(slip),
        "taker_avg_slippage_bps": (!missing_t).then_some(bps),
        "taker_avg_slippage_bps_unavailable_reason": if missing_t{Some("missing_arrival_reference")}else{volume.is_zero().then_some("no_taker_fills")},
        "taker_half_spread_and_slippage_usdc": (!missing_t).then_some(impact),
        "maker_price_improvement_usdc": (!missing_m).then_some(improvement),
        "total_cost_drag_usdc": (!missing_t).then_some(maker+taker+slip-s.funding_cashflow)
    })
}

#[derive(Clone, Copy, Default, Debug, Serialize)]
pub struct Point {
    pub ts_ms: u64,
    pub equity: D,
    pub balance: D,
    pub unrealized_pnl: D,
    pub realized_pnl: D,
    pub cum_fees: D,
    pub cum_funding: D,
    pub drawdown_abs: D,
    pub drawdown_pct: D,
    pub gross_exposure: D,
    pub open_positions: usize,
}
pub(crate) const LIMIT: usize = 100_000;
#[cfg(any(feature = "ts", test))]
pub(crate) fn sample_step(duration: u64) -> u64 {
    [1000, 5000, 10000, 30000, 60000, 300000, 900000, 3600000]
        .into_iter()
        .find(|&ms| ms >= duration.div_ceil(10_000))
        .unwrap_or(3600000)
}
struct Bucket {
    low: Point,
    high: Point,
    last: Point,
    extreme: bool,
}
/// Lock both drawdown pairs independently. A lower trough *before* a new
/// peak in the same bucket cannot be used to reconstruct its drawdown.
pub(crate) struct Curve {
    step: u64,
    points: Vec<Point>,
    bucket: Option<Bucket>,
    peak: Point,
    absolute: (Point, Point),
    relative: (Point, Point),
}
impl Curve {
    pub fn new(step: u64, initial: Point) -> Self {
        let mut points = Vec::with_capacity(LIMIT);
        points.push(initial);
        Self {
            step,
            points,
            bucket: None,
            peak: initial,
            absolute: (initial, initial),
            relative: (initial, initial),
        }
    }
    pub fn record(&mut self, p: Point) {
        if self
            .bucket
            .as_ref()
            .is_some_and(|b| b.last.ts_ms / self.step != p.ts_ms / self.step)
        {
            self.flush()
        }
        let b = self.bucket.get_or_insert(Bucket {
            low: p,
            high: p,
            last: p,
            extreme: false,
        });
        if p.equity > b.high.equity {
            b.high = p
        }
        if p.equity < b.low.equity {
            b.low = p
        }
        b.last = p;
        if p.equity >= self.peak.equity {
            b.extreme |= p.equity > self.peak.equity;
            self.peak = p
        }
        if p.drawdown_abs > self.absolute.1.drawdown_abs {
            self.absolute = (self.peak, p);
            b.extreme = true
        }
        if p.drawdown_pct > self.relative.1.drawdown_pct {
            self.relative = (self.peak, p);
            b.extreme = true
        }
    }
    fn flush(&mut self) {
        let Some(b) = self.bucket.take() else { return };
        if self.points.len() + 9 > LIMIT {
            // Compact existing samples in place. The locked pairs and peak
            // are independent of the buffer, even across repeated compactions.
            self.step = self.step.saturating_mul(2);
            let mut written = 0;
            for start in (0..self.points.len()).step_by(8) {
                let end = (start + 8).min(self.points.len());
                let mut lo = start;
                let mut hi = start;
                for i in start + 1..end {
                    if self.points[i].equity < self.points[lo].equity {
                        lo = i;
                    }
                    if self.points[i].equity > self.points[hi].equity {
                        hi = i;
                    }
                }
                let mut indices = [start, lo, hi, end - 1];
                indices.sort_unstable();
                for (j, &idx) in indices.iter().enumerate() {
                    if j == 0 || indices[j - 1] != idx {
                        self.points[written] = self.points[idx];
                        written += 1;
                    }
                }
            }
            self.points.truncate(written);
        }
        if b.extreme || b.high.equity - b.low.equity > b.high.equity.abs() / D::from(1000) {
            let mut pair = [b.low, b.high];
            pair.sort_unstable_by_key(|p| p.ts_ms);
            for a in pair {
                if a.ts_ms != b.last.ts_ms
                    && self.points.last().is_none_or(|prev| prev.ts_ms != a.ts_ms)
                {
                    self.points.push(a)
                }
            }
        }
        // Replace a synthetic opening balance with the actual first mark.
        if self.points.len() == 1
            && self.points[0].ts_ms == b.last.ts_ms
            && self.points[0].equity == b.last.equity
        {
            self.points[0] = b.last;
        } else {
            self.points.push(b.last)
        }
    }
    pub fn finish(mut self) -> Vec<Point> {
        self.flush();
        for lock in [
            self.peak,
            self.absolute.0,
            self.absolute.1,
            self.relative.0,
            self.relative.1,
        ] {
            if self.points.first().is_none_or(|p| p.ts_ms != lock.ts_ms) {
                self.points.push(lock)
            }
        }
        self.points.sort_unstable_by_key(|p| p.ts_ms);
        self.points.dedup_by_key(|p| p.ts_ms);
        self.points
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::types::{Money, Price, Quantity};
    fn synth(values: &[i64]) -> Vec<Cycle> {
        values
            .iter()
            .enumerate()
            .map(|(i, &p)| Cycle {
                cycle_id: i + 1,
                instrument: InstrumentId::from("BTC.HYPERLIQUID"),
                side: OrderSide::Buy,
                ts_opened_ms: 0,
                ts_closed_ms: (i + 1) as u64 * 10,
                duration_ms: (i + 1) as u64 * 10,
                peak_qty: D::ONE,
                avg_px_open: D::ONE,
                avg_px_close: None,
                gross_pnl: p.into(),
                commission: D::ZERO,
                net_pnl: p.into(),
                return_bps: None,
            })
            .collect()
    }
    #[test]
    fn mixed_cycles_golden() {
        let a = trading(&synth(&[8, 4, -1, -3]), 0, D::ZERO);
        for (key, val) in [
            ("win_rate", "0.5"),
            ("avg_win", "6"),
            ("avg_loss", "2"),
            ("profit_factor", "3"),
            ("payoff_ratio", "3"),
            ("expectancy", "2"),
            ("largest_win", "8"),
            ("largest_loss", "-3"),
            ("avg_hold_ms", "25"),
        ] {
            assert_eq!(a[key], val, "{key}")
        }
        for (key, val) in [
            ("median_hold_ms", 20),
            ("p95_hold_ms", 40),
            ("min_hold_ms", 10),
            ("max_hold_ms", 40),
            ("max_consecutive_wins", 2),
            ("max_consecutive_losses", 2),
        ] {
            assert_eq!(a[key], val, "{key}")
        }
    }
    #[test]
    fn no_closed_cycles() {
        let a = trading(&[], 0, D::ZERO);
        for key in [
            "win_rate",
            "avg_win",
            "avg_loss",
            "profit_factor",
            "expectancy",
            "median_hold_ms",
            "avg_hold_ms",
            "payoff_ratio",
        ] {
            assert!(a[key].is_null())
        }
        assert_eq!(a["win_rate_unavailable_reason"], "no_closed_trades");
        assert_eq!(a["max_consecutive_losses"], 0);
    }
    #[test]
    fn all_wins() {
        let a = trading(&synth(&[1, 2]), 0, D::ZERO);
        assert_eq!(a["win_rate"], "1");
        assert!(a["profit_factor"].is_null());
        assert_eq!(a["payoff_ratio_unavailable_reason"], "no_losing_trades");
        assert_eq!(a["profit_factor_unavailable_reason"], "no_losing_trades");
    }
    #[test]
    fn all_losses() {
        let a = trading(&synth(&[-1, -2]), 0, D::ZERO);
        assert_eq!(a["win_rate"], "0");
        assert_eq!(a["profit_factor"], "0");
        assert_eq!(a["payoff_ratio_unavailable_reason"], "no_winning_trades");
        assert_eq!(a["avg_loss"], "1.5");
    }
    #[test]
    fn flat_breaks_streaks() {
        let a = trading(&synth(&[1, 0, 1, -3, 0, -3]), 0, D::ZERO);
        assert_eq!(a["breakeven"], 2);
        assert_eq!(a["max_consecutive_wins"], 1);
        assert_eq!(a["max_consecutive_losses"], 1);
    }
    #[test]
    fn open_and_unrecovered() {
        let a = trading(&synth(&[3]), 1, (-5).into());
        assert_eq!(a["win_rate"], "1");
        assert_eq!(a["open_position_count"], 1);
        assert_eq!(a["unrealized_pnl"], "-5");
        let mut d = Drawdown::new(100.into());
        for (ts, v) in [
            (0, 100),
            (10, 80),
            (20, 100),
            (30, 200),
            (40, 150),
            (50, 175),
        ] {
            d.record(ts, v.into());
        }
        d.finish(0, 80);
        assert_eq!(d.max_drawdown_abs, D::from(50));
        assert_eq!(d.max_drawdown_pct, D::from(25));
        assert_eq!(d.max_drawdown_peak_ts_ms, Some(30));
        assert_eq!(d.max_drawdown_trough_ts_ms, Some(40));
        assert_eq!(d.max_drawdown_recovery_ts_ms, None);
        assert!(!d.max_drawdown_recovered);
        assert_eq!(d.max_drawdown_duration_ms, 40);
        assert_eq!(d.underwater_pct, Some(D::new(625, 1)));
        d.record(90, 200.into());
        assert_eq!(d.max_drawdown_recovery_ts_ms, Some(90));
        assert!(d.max_drawdown_recovered);
    }
    #[test]
    fn maker_rebate_and_weighted_arrival_cost() {
        let mut refs = Arrivals::new();
        let mut fills = vec![];
        for (id, side, liquidity, price, fee) in [
            ("A", OrderSide::Buy, LiquiditySide::Taker, 101, "0.1 USDC"),
            ("B", OrderSide::Sell, LiquiditySide::Taker, 98, "0.1 USDC"),
            (
                "C",
                OrderSide::Sell,
                LiquiditySide::Maker,
                104,
                "-0.05 USDC",
            ),
        ] {
            let key = ClientOrderId::from(id);
            refs.insert(
                key,
                ArrivalRef {
                    touch_px: 100.into(),
                    mid_px: if side == OrderSide::Buy {
                        99.into()
                    } else {
                        101.into()
                    },
                    basis: "arrival_bbo_touch_vs_fill_px",
                    ts_submit_ms: 0,
                },
            );
            fills.push(FillReport::new(
                "TEST-001".into(),
                "BTC.HYPERLIQUID".into(),
                id.into(),
                id.into(),
                side,
                Quantity::from("1"),
                Price::new(price as f64, 0),
                Money::from(fee),
                liquidity,
                Some(key),
                None,
                0.into(),
                0.into(),
                None,
            ));
        }
        let s = BacktestSummary {
            total_fees: D::new(15, 2),
            funding_cashflow: D::ONE,
            ..Default::default()
        };
        let a = costs(
            &s,
            &fills,
            &refs,
            &[json!({"cashflow":"3"}), json!({"cashflow":"-2"})],
            &synth(&[3]),
        );
        for (k, v) in [
            ("maker_fees", "-0.05"),
            ("taker_fees", "0.2"),
            ("taker_slippage_usdc", "3"),
            ("taker_half_spread_and_slippage_usdc", "5"),
            ("maker_price_improvement_usdc", "4"),
            ("total_cost_drag_usdc", "2.15"),
            ("funding_paid", "2"),
            ("funding_received", "3"),
            ("fee_to_gross_profit_ratio", "0.05"),
        ] {
            assert_eq!(
                serde_json::from_value::<D>(a[k].clone()).unwrap(),
                v.parse::<D>().unwrap(),
                "{k}"
            );
        }
        assert!(
            (a["taker_avg_slippage_bps"]
                .as_str()
                .unwrap()
                .parse::<f64>()
                .unwrap()
                - 29700. / 199.)
                .abs()
                < 1e-10
        );
        refs.remove(&ClientOrderId::from("B"));
        assert!(costs(&s, &fills, &refs, &[], &[])["taker_slippage_usdc"].is_null());
    }
    #[test]
    fn same_bucket_spike_and_compaction_preserve_two_distinct_pairs() {
        assert_eq!(sample_step(10001 * 1000), 5000);
        let mut d = Drawdown::new(100.into());
        let mut curve = Curve::new(
            5,
            Point {
                equity: 100.into(),
                ..Default::default()
            },
        );
        for ts_ms in 1..550_000 {
            let equity = match ts_ms {
                1 => 60,
                2 => 110,
                3 => 55,
                4 => 500,
                5 => 350,
                _ => 499,
            }
            .into();
            let (drawdown_abs, drawdown_pct) = d.record(ts_ms, equity);
            curve.record(Point {
                ts_ms,
                equity,
                drawdown_abs,
                drawdown_pct,
                ..Default::default()
            })
        }
        let points = curve.finish();
        assert!(points.len() <= LIMIT);
        assert!(points.windows(2).all(|w| w[0].ts_ms < w[1].ts_ms));
        for i in [2, 3, 4, 5, 549999] {
            assert!(points.iter().any(|p| p.ts_ms == i))
        }
        assert_eq!(d.max_drawdown_abs, D::from(150));
        assert_eq!(d.max_drawdown_pct, D::from(50));
    }
}
