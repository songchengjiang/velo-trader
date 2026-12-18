use super::market_fixture::{opt, setup, write_stream};
use super::*;

#[test]
fn native_execution_waits_for_the_next_eligible_bar_trade_or_quote_in_run_and_opt() {
    for (source, hook, expected_ms, expected_price) in [
        ("bars", "bar", 120200u64, 50010.0),
        ("trades", "trade", 120000, 50010.0),
        // Buying at the next BBO consumes the ask, never the bid or midpoint.
        ("quotes", "quote", 120000, 50012.0),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let stream = write_stream(
            root,
            source,
            &[60000, 120000, 180000, 240000, 300000],
            &[60200, 120200, 180200, 240200, 300200],
        );
        let strategy = SOURCE
            .replace("on_quote", &format!("on_{hook}"))
            .replace("own:\"+q.instrument_id", "own:\"+ctx.params.qty");
        setup(root, &[stream], &strategy);
        let file = root.join("run.json");
        let args = ["--manifest", file.to_str().unwrap()];
        let run = run_headless_backtest_json(&[&args[..], &["--chunk-frames", "1"]].concat());
        let other = run_headless_backtest_json(&args);
        assert_eq!(run["ledger"], other["ledger"]);
        assert_eq!(
            run["manifest"]["execution_data"],
            run["manifest"]["market_data"]
        );
        assert_eq!(run["summary"]["fill_count"], 1, "{source} {run}");
        for (counter, feed) in [
            ("quotes_processed", "quotes"),
            ("trades_processed", "trades"),
            ("bars_processed", "bars"),
            ("book_updates_processed", "l2"),
        ] {
            assert_eq!(
                run["strategies"][0][counter],
                if source == feed { 5 } else { 0 },
                "{source} {counter} {run}"
            );
        }
        let fill = run["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e.get("fill").is_some())
            .unwrap();
        assert_eq!(fill["time_ns"], expected_ms * 1_000_000, "{run}");
        assert_eq!(
            fill["fill"][2].as_str().unwrap().parse::<f64>().unwrap(),
            expected_price
        );
        let trials = opt(&args, "2");
        for trial in trials.as_array().unwrap() {
            assert_eq!(trial["train"]["trades"], 1, "{trials}");
        }
    }
}

#[test]
fn delayed_signal_cannot_trade_a_close_which_already_happened() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run = |prior_visible| {
        let minute = write_stream(
            root,
            "bars",
            &[60000, 120000, 180000, 240000, 300000],
            &[60200, prior_visible, 180400, 240200, 300200],
        );
        let three = write_stream(root, "bars", &[180000], &[180300]);
        setup(
            root,
            &[minute, three],
            r#"
            export default {
                on_bar(ctx, bar) {
                    if (bar.bar_type.includes("-3-MINUTE-"))
                        ctx.trade.market({side:"BUY", amount:"0.01"});
                },
                on_order_event(ctx, event) {
                    if (event.type === "OrderDenied") ctx.log(event.reason);
                }
            };
        "#,
        );
        run_headless_backtest_json(&["--manifest", root.join("run.json").to_str().unwrap()])
    };
    // An older reference must still fail the normal price freshness check.
    let stale = run(120200);
    assert_eq!(stale["summary"]["fill_count"], 0);
    assert!(
        stale["strategies"][0]["recent_logs"][0]
            .as_str()
            .unwrap()
            .contains("quote_stale")
    );
    // A fresh reference permits admission. The bar published at 180400
    // already closed at 180000, before the decision at 180300.
    let result = run(179900);
    assert_eq!(result["strategies"][0]["bars_processed"], 6, "{result}");
    assert_eq!(
        result["manifest"]["execution_data"]["BTC-USD-PERP.HYPERLIQUID"],
        json!(["bar:1m"])
    );
    assert_eq!(result["summary"]["fill_count"], 1, "{result}");
    let fill = result["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e.get("fill").is_some())
        .unwrap();
    assert_eq!(fill["time_ns"], 240200000000u64, "{result}");
}

#[test]
fn bar_warmup_updates_indicators_without_replaying_callbacks_or_backdating_orders() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let bars = write_stream(
        root,
        "bars",
        &[60000, 120000, 180000, 240000, 300000],
        &[60200, 120200, 180200, 240200, 300200],
    );
    setup(
        root,
        &[bars],
        r#"
        import { Indicators } from "@velo/strategy-sdk";
        let n = 0;
        export default {
            indicators: { avg: Indicators.ema({period:2,input:"bar",timeframe:"1m"}) },
            on_quote() { throw new Error("unexpected quote"); },
            on_bar(ctx) {
                ctx.log("avg:"+ctx.indicators.avg.read()?.value);
                if (++n === 4) ctx.trade.market({side:"BUY",amount:"0.01"});
            }
        };
    "#,
    );
    let result = run_headless_backtest_json(&[
        "--data-dir",
        root.to_str().unwrap(),
        "--strategy",
        root.join("alpha.ts").to_str().unwrap(),
        "--symbols",
        "BTC",
        "--from",
        "120001",
        "--warmup-ms",
        "120000",
    ]);
    assert_eq!(
        result["strategies"][0]["recent_logs"],
        json!(["avg:50005", "avg:50015", "avg:50025", "avg:50035"])
    );
    assert_eq!(result["summary"]["fill_count"], 0);
    assert_eq!(result["summary"]["pending_unsubmitted_commands"], 1);
}
