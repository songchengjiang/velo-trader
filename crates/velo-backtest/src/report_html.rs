//! Standalone report. Only data crosses the template boundary, never executable text.
use crate::{analytics::Point, backtest_cli::Package};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, write::GzEncoder};
use nautilus_model::{enums::OrderSide, reports::FillReport};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde_json::{Value, json};
use std::io::{self, Write};
use velo_command::strategy::StrategyStatus;

const TEMPLATE: &str = include_str!("report.html");
const MAX_BYTES: usize = 500 * 1024;
const ROWS: usize = 5000;

fn m4(points: &[Point], buckets: usize) -> Vec<usize> {
    let Some(first) = points.first() else {
        return vec![];
    };
    let span = u128::from(points.last().unwrap().ts_ms - first.ts_ms) + 1;
    let bucket = |p: &Point| u128::from(p.ts_ms - first.ts_ms) * buckets as u128 / span;
    let mut result = Vec::with_capacity(buckets * 4 + 4);
    let (mut i, mut top, mut trough, mut absolute, mut peak, mut peak_abs) = (0, 0, 0, 0, 0, 0);
    while i < points.len() {
        let (mut lo, mut hi, mut j) = (i, i, i);
        while j < points.len() && bucket(&points[j]) == bucket(&points[i]) {
            let p = points[j];
            if p.equity > points[hi].equity {
                hi = j
            }
            if p.equity < points[lo].equity {
                lo = j
            }
            if p.equity >= points[top].equity {
                top = j
            }
            if p.drawdown_pct > points[trough].drawdown_pct {
                trough = j;
                peak = top
            }
            if p.drawdown_abs > points[absolute].drawdown_abs {
                absolute = j;
                peak_abs = top
            }
            j += 1
        }
        result.extend([i, lo, hi, j - 1]);
        i = j
    }
    result.extend([trough, absolute, peak, peak_abs]);
    result.sort_unstable();
    result.dedup();
    result
}

fn curve(points: &[Point], fills: &[FillReport], buckets: usize) -> Vec<Value> {
    let mut remaining = fills;
    m4(points, buckets)
        .into_iter()
        .map(|i| {
            let p = points[i];
            let n = remaining.partition_point(|f| f.ts_event.as_millis() <= p.ts_ms);
            let buys = remaining[..n]
                .iter()
                .filter(|f| f.order_side == OrderSide::Buy)
                .count();
            remaining = &remaining[n..];
            json!([p.ts_ms, p.equity, p.drawdown_pct, buys, n - buys])
        })
        .collect()
}

fn periodic(points: &[Point], initial: Decimal) -> Value {
    let span = points
        .first()
        .zip(points.last())
        .map_or(0, |(a, b)| b.ts_ms - a.ts_ms);
    let period = if span > 7 * 86_400_000 {
        86_400_000
    } else {
        3_600_000
    };
    let mut prev = initial;
    let mut rows = vec![];
    for bucket in points.chunk_by(|a, b| a.ts_ms / period == b.ts_ms / period) {
        let last = bucket.last().unwrap();
        let change = (last.equity - prev)
            .checked_div(prev)
            .and_then(|x| x.to_f64())
            .map(|x| x * 100.);
        rows.push((last.ts_ms / period * period, change));
        prev = last.equity
    }
    json!({"period_ms":period,"returns":rows})
}

fn tables(bundle: &Package<'_>, fills: &[FillReport], count: usize) -> io::Result<String> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(b"[")?;
    let cycles = bundle.series.closed_positions;
    serde_json::to_writer(&mut encoder, &cycles[..cycles.len().min(count)])?;
    encoder.write_all(b",[")?;
    for (i, f) in fills.iter().take(count).enumerate() {
        if i > 0 {
            encoder.write_all(b",")?;
        }
        serde_json::to_writer(
            &mut encoder,
            &json!({
                "trade_id": f.trade_id,
                "ts_event_ms": f.ts_event.as_millis(),
                "instrument": f.instrument_id,
                "side": f.order_side,
                "liquidity_side": f.liquidity_side,
                "qty": f.last_qty,
                "price": f.last_px,
                "commission": f.commission.as_decimal(),
                "client_order_id": f.client_order_id,
                "venue_order_id": f.venue_order_id
            }),
        )?;
    }
    encoder.write_all(b"]]")?;
    Ok(STANDARD.encode(encoder.finish()?))
}

fn safe_json(data: &Value) -> String {
    data.to_string()
        .replace('&', r"\u0026")
        .replace('<', r"\u003c")
        .replace('>', r"\u003e")
        .replace('\u{2028}', r"\u2028")
        .replace('\u{2029}', r"\u2029")
        .replace("://", r":\u002f\u002f")
}

pub(crate) fn write(
    out: &mut dyn Write,
    bundle: &Package<'_>,
    fills: &[FillReport],
    strategies: &[StrategyStatus],
) -> io::Result<()> {
    let points = bundle.series.equity_curve;
    let cycles = bundle.series.closed_positions;
    let initial = bundle
        .summary
        .initial_balance
        .map_or(Decimal::ZERO, |m| m.as_decimal());
    let mut histogram = [0u64; 21];
    let extent = cycles
        .iter()
        .filter_map(|c| c.net_pnl.abs().to_f64())
        .fold(0f64, f64::max);
    for c in cycles {
        let bin = if extent == 0. {
            10
        } else {
            (10. * c.net_pnl.to_f64().unwrap() / extent).round() as isize + 10
        };
        histogram[bin as usize] += 1;
    }
    let diagnostics: Vec<_> = strategies
        .iter()
        .map(|s| {
            json!({
                "strategy": s.name,
                "state": s.state,
                "market_events_dropped": s.market_events_dropped,
                "bars_dropped": s.bars_dropped,
                "conflated_quotes": s.conflated_quotes,
                "last_error": s.last_error,
                "recent_logs": s.recent_logs
            })
        })
        .collect();
    let mut data = json!({
        "provenance": bundle.provenance,
        "summary": bundle.summary,
        "analytics": bundle.analytics,
        "diagnostics": diagnostics,
        "histogram": histogram,
        "extent": extent,
        "periodic": periodic(points,initial),
        "counts": [cycles.len(),fills.len()]
    });
    let mut rows = ROWS;
    let mut buckets = 499;
    data["tables_gzip"] = json!(tables(bundle, fills, rows)?);
    loop {
        data["equity_curve"] = json!(curve(points, fills, buckets));
        let payload = safe_json(&data);
        if TEMPLATE.len() + payload.len() <= MAX_BYTES {
            let (before, after) = TEMPLATE.split_once("@VELO_DATA@").unwrap();
            return write!(out, "{before}{payload}{after}");
        }
        if buckets > 32 {
            buckets /= 2
        } else if rows > 1 {
            // Arbitrarily long unique trade identifiers can exhaust the byte budget.
            // Keep exact totals and show the actual embedded count alongside CSV names.
            rows /= 2;
            data["tables_gzip"] = json!(tables(bundle, fills, rows)?);
        } else {
            return Err(io::Error::other("report provenance exceeds 500 KiB"));
        }
    }
}

#[test]
fn offline_report_retains_spikes_and_escapes_embedded_data() {
    use crate::backtest_cli::Series;
    use velo_command::protocol::BacktestSummary;
    let points: Vec<_> = (0..100_000)
        .map(|ts_ms| {
            let equity = Decimal::from(match ts_ms {
                55002 => 250,
                55003 => 55,
                55004 => 300,
                _ => 100 + ts_ms % 32,
            });
            let drawdown_pct = if ts_ms == 55003 {
                Decimal::from(78)
            } else {
                Decimal::ZERO
            };
            Point {
                ts_ms,
                equity,
                drawdown_pct,
                ..Default::default()
            }
        })
        .collect();
    let attack = "</script><img onerror=alert(1)>&\u{2028}\u{2029}";
    let provenance = json!({
        "strategy": attack,
        "params": {"text":attack},
        "bundle_sha256": "a".repeat(64),
        "source_tree_sha256": "b".repeat(64),
        "catalog_sha256": "c".repeat(64),
        "seed": 42,
        "funding_disabled": true
    });
    let mut html = Vec::new();
    write(
        &mut html,
        &Package {
            analytics_version: 1,
            provenance: provenance.clone(),
            summary: &BacktestSummary::default(),
            analytics: &json!({}),
            series: Series {
                equity_curve: &points,
                closed_positions: &[],
            },
        },
        &[],
        &[],
    )
    .unwrap();
    assert!(html.len() <= MAX_BYTES);
    let source = String::from_utf8(html).unwrap();
    assert!(source.contains(r#"<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:;">"#));
    for pat in ["http://", "https://", "<img onerror", "innerHTML"] {
        assert!(!source.contains(pat))
    }
    let payload = source
        .split_once(r#"<script type="application/json" id="velo-report-data">"#)
        .unwrap()
        .1
        .split_once("</script>")
        .unwrap()
        .0;
    assert!(!payload.contains(['<', '>', '&', '\u{2028}', '\u{2029}']));
    let data: Value = serde_json::from_str(payload).unwrap();
    assert_eq!(data["provenance"], provenance);
    let series = data["equity_curve"].as_array().unwrap();
    assert!(series.len() <= 2000);
    for ts in [55002, 55003, 55004] {
        assert!(series.iter().any(|p| p[0] == ts))
    }
}
