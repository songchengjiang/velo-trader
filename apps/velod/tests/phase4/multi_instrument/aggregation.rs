use super::market_fixture::{opt, setup, write_stream};
use super::*;

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const BAR_LOG: &str = r#"
export default {
  on_bar(ctx, b) {
    if (b.ts_init < b.ts_event) throw Error("bar visible before close");
    ctx.log([b.bar_type, b.ts_event, b.close].join("/"));
  }
};
"#;

fn run(root: &Path, args: &[&str]) -> Value {
    let strategy = root.join("alpha.ts");
    let base = [
        "--data-dir",
        root.to_str().unwrap(),
        "--symbols",
        "BTC",
        "--strategy",
        strategy.to_str().unwrap(),
    ];
    run_headless_backtest_json(&[&base[..], args].concat())
}

#[test]
fn trade_bars_do_not_duplicate_execution_or_leak_into_neighboring_intervals() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    // The fifth minute is empty. The final tick belongs to the bar closing
    // exactly at the exclusive end, so neither minute should emit a bar.
    let tape = write_stream(
        root,
        "trades",
        &[1, 10000, 59500, 60900, 65000, 121000, 185000, 355000],
        &[],
    );
    setup(
        root,
        &[tape],
        r#"
        let sent = false;
        export default {
          params: {qty: {type:"decimal",default:"0.01",min:"0.001",max:"0.05"}},
          on_bar(ctx, b) {
            ctx.log([b.ts_event,b.open,b.high,b.low,b.close,b.volume].join("/"));
            if (!sent) {
              sent = true;
              ctx.trade.market({side:"BUY", amount:ctx.params.qty});
            }
          }
        };
    "#,
    );
    let path = root.join("alpha.ts");
    let args = [
        "--data-dir",
        root.to_str().unwrap(),
        "--symbols",
        "BTC",
        "--strategy",
        path.to_str().unwrap(),
        "--data",
        "trades",
        "--from",
        "1",
        "--to",
        "360000",
        "--bars",
        "1m",
        "--bar-source",
        "internal",
    ];
    let report = run_headless_backtest_json(&args);
    let chunked = run_headless_backtest_json(&[&args[..], &["--chunk-frames", "1"]].concat());
    for field in ["manifest", "strategies", "ledger", "summary"] {
        assert_eq!(report[field], chunked[field], "{field}");
    }
    let status = &report["strategies"][0];
    assert_eq!(
        status["recent_logs"],
        json!([
            "60000/50000/50020/50000/50020/3",
            "120000/50030/50040/50030/50040/2",
            "180000/50050/50050/50050/50050/1",
            "240000/50060/50060/50060/50060/1"
        ]),
        "{report}"
    );
    assert_eq!(status["trades_processed"], 0);
    assert_eq!(
        report["manifest"]["bar_plan"][BTC],
        json!([format!("{BTC}-1-MINUTE-LAST-INTERNAL")])
    );
    assert_eq!(report["manifest"]["execution_data"][BTC], json!(["trades"]));
    assert_eq!(report["summary"]["fill_count"], 1, "{report}");
    let fill = report["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e.get("fill").is_some())
        .unwrap();
    assert_eq!(fill["time_ns"], 60_900_000_000u64);
    assert_eq!(
        fill["fill"][2].as_str().unwrap().parse::<f64>().unwrap(),
        50030.0
    );

    // Reuse the raw tape with a manifest, including when optimization runs
    // two trials concurrently. No trial should inherit another's accumulator.
    let file = root.join("run.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    manifest["market_data"] = json!(["trades"]);
    manifest["bars"] = json!(["1m"]);
    manifest["bar_source"] = json!("internal");
    fs::write(&file, manifest.to_string()).unwrap();
    let trials = opt(&args, "1");
    assert_eq!(trials, opt(&["--manifest", file.to_str().unwrap()], "2"));
    for trial in trials.as_array().unwrap() {
        assert_eq!(trial["train"]["trades"], 1, "{trial}");
        assert_eq!(
            trial["train"]["manifest"]["bar_plan"],
            report["manifest"]["bar_plan"]
        );
    }
}

#[test]
fn auto_prefers_matching_external_bars_and_resolves_other_periods_independently() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let tape = write_stream(
        root,
        "trades",
        &[1, 10000, 70000, 130000, 190000, 250000],
        &[],
    );
    let bars = write_stream(
        root,
        "bars",
        &[60000, 120000, 180000, 240000, 300000],
        &[60200, 120200, 180200, 240200, 300200],
    );
    setup(root, &[tape, bars], BAR_LOG);
    let external = format!("{BTC}-1-MINUTE-LAST-EXTERNAL");
    let internal = format!("{BTC}-1-MINUTE-LAST-INTERNAL");
    for (source, kind, first_close) in [
        ("auto", &external, 50000),
        ("external", &external, 50000),
        ("internal", &internal, 50010),
    ] {
        let report = run(
            root,
            &[
                "--data",
                "trades,bar:1m",
                "--bars",
                "1m",
                "--bar-source",
                source,
            ],
        );
        let status = &report["strategies"][0];
        assert_eq!(
            report["manifest"]["bar_plan"][BTC],
            json!([kind]),
            "{report}"
        );
        assert_eq!(status["bars_processed"], 5, "{source} {report}");
        assert_eq!(
            status["recent_logs"][0],
            format!("{kind}/60000/{first_close}")
        );
    }
    // The other source is available in the directory but outside the raw
    // selection. Auto must derive from prints, with no extra external delivery.
    let selected = run(root, &["--data", "trades", "--bars", "1m"]);
    assert_eq!(selected["manifest"]["bar_plan"][BTC], json!([internal]));
    let mixed = run(root, &["--bars", "1m,3m:last"]);
    let three = format!("{BTC}-3-MINUTE-LAST-INTERNAL");
    let plan = mixed["manifest"]["bar_plan"][BTC].as_array().unwrap();
    assert_eq!(plan.len(), 2);
    assert!(plan.contains(&json!(external)) && plan.contains(&json!(three)));
    let logs = mixed["strategies"][0]["recent_logs"].as_array().unwrap();
    assert_eq!(logs.len(), 6, "{mixed}");
    assert!(logs.contains(&json!(format!("{three}/180000/50030"))));
}

#[test]
fn quote_bars_use_the_requested_price_and_require_prints_for_last() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let quotes = write_stream(root, "quotes", &[1, 10000, 70000], &[]);
    setup(root, &[quotes], BAR_LOG);
    for (request, price_type, offset) in
        [("1m", "MID", 1), ("1m:bid", "BID", 0), ("1m:ask", "ASK", 2)]
    {
        let report = run(root, &["--data", "quotes", "--bars", request]);
        let kind = format!("{BTC}-1-MINUTE-{price_type}-INTERNAL");
        // The second bar has to close even though no tick arrives after 70s.
        assert_eq!(
            report["strategies"][0]["recent_logs"],
            json!([
                format!("{kind}/60000/{}", 50010 + offset),
                format!("{kind}/120000/{}", 50020 + offset),
            ]),
            "{report}"
        );
    }
    for (request, source) in [
        ("1m:last", "auto"),
        ("1m:last", "internal"),
        ("1m", "external"),
    ] {
        let out = backtest_command()
            .args(["run", "--data-dir"])
            .arg(root)
            .args(["--symbols", "BTC", "--strategy"])
            .arg(root.join("alpha.ts"))
            .args([
                "--data",
                "quotes",
                "--bars",
                request,
                "--bar-source",
                source,
            ])
            .output()
            .unwrap();
        assert!(!out.status.success(), "{request} {source}");
        let message = String::from_utf8_lossy(&out.stderr).to_ascii_lowercase();
        assert!(
            message.contains("bar") || message.contains("trade"),
            "{message}"
        );
    }
}

#[test]
fn mixed_ticks_emit_raw_callbacks_and_only_the_requested_bars() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let quotes = write_stream(root, "quotes", &[1, 70000], &[]);
    let trades = write_stream(root, "trades", &[10000, 73000], &[]);
    setup(
        root,
        &[quotes, trades],
        r#"
        export default {
            on_quote(ctx,q) {ctx.log("quote/"+q.ts_event);},
            on_book_deltas() {throw Error("independent quotes have no depth");},
            on_trade(ctx,t) {ctx.log("trade/"+t.ts_event);},
            on_bar(ctx,b) {ctx.log([b.bar_type,b.ts_event,b.close].join("/"));}
        };
    "#,
    );
    let quotes_only = run(root, &["--data", "quotes"]);
    assert_eq!(
        quotes_only["strategies"][0]["recent_logs"],
        json!(["quote/1", "quote/70000"])
    );
    let combined = run(
        root,
        &[
            "--data",
            "quotes,trades",
            "--bars",
            "1m:last,3m:mid",
            "--chunk-frames",
            "1",
        ],
    );
    assert_eq!(
        combined["strategies"][0]["recent_logs"],
        json!([
            "quote/1",
            "trade/10000",
            format!("{BTC}-1-MINUTE-LAST-INTERNAL/60000/50000"),
            "quote/70000",
            "trade/73000",
            format!("{BTC}-1-MINUTE-LAST-INTERNAL/120000/50010"),
            format!("{BTC}-3-MINUTE-MID-INTERNAL/180000/50011")
        ]),
        "{combined}"
    );
}

#[test]
fn single_file_and_catalog_l2_share_the_same_derived_mid_bars() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let file = root.join("book.parquet");
    write_l2_parquet(
        &file,
        &[
            (1, "49999", "50001"),
            (10000, "50003", "50005"),
            (70000, "50008", "50010"),
        ],
    );
    let hash = format!("{:x}", Sha256::digest(fs::read(&file).unwrap()));
    let shard = json!({"source":"l2_book","path":"book.parquet","time_unit":"ms","from":1,"to":360000,"sha256":hash});
    // A separate BBO is also available. Default selection must use the paired
    // L2 quotes once, without mixing independent quotes into the OHLC.
    let quotes = write_stream(root, "quotes", &[1, 11000, 71000], &[]);
    setup(root, &[shard, quotes], BAR_LOG);
    let catalog = run(root, &["--data", "l2", "--bars", "1m"]);
    let default = run(root, &["--bars", "1m:mid"]);
    assert_eq!(default["manifest"]["market_data"][BTC], json!(["l2"]));
    let single = run_headless_backtest_json(&[
        "--parquet",
        file.to_str().unwrap(),
        "--from",
        "1",
        "--to",
        "360000",
        "--strategy",
        root.join("alpha.ts").to_str().unwrap(),
        "--bars",
        "1m:mid",
        "--chunk-frames",
        "1",
    ]);
    let kind = format!("{BTC}-1-MINUTE-MID-INTERNAL");
    for report in [catalog, single, default] {
        let status = &report["strategies"][0];
        assert_eq!(report["manifest"]["bar_plan"][BTC], json!([kind]));
        assert_eq!(
            status["recent_logs"],
            json!([
                format!("{kind}/60000/50004"),
                format!("{kind}/120000/50009"),
            ]),
            "{report}"
        );
        for counter in [
            "quotes_processed",
            "book_updates_processed",
            "trades_processed",
        ] {
            assert_eq!(status[counter], 0, "{counter} {report}");
        }
    }
}

#[test]
fn single_file_keeps_both_closing_quotes_before_bar_and_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("minute.parquet");
    let strategy = dir.path().join("minute.ts");
    write_l2_parquet(
        &file,
        &[
            (59000, "49999", "50001"),
            (59500, "50001", "50003"),
            (60000, "50003", "50005"),
            (60000, "50009", "50011"),
            (60500, "50011", "50013"),
            (61000, "48998", "49000"),
        ],
    );
    fs::write(
        &strategy,
        r#"
        export default {
            timer_ms: 500,
            on_timer(ctx, now) { ctx.log("timer/" + now); },
            on_quote(ctx,q) {
                if (q.ts_event === 59000)
                    ctx.trade.limit({side:"BUY", price:"49000", amount:"0.01", tif:"gtc"});
                if (q.ts_event === 59500)
                    ctx.trade.market({side:"BUY", amount:"0.01"});
                if (q.ts_event === 60000) ctx.log("bid/" + q.bid_price);
            },
            on_bar(ctx,b) {
                ctx.log("bar/" + b.ts_event + "/" + b.close);
                ctx.trade.cancelAll({all_owned:true});
            },
            on_order_event(ctx,ev) {
                if (ev.type === "OrderFilled") ctx.log("fill/" + Number(ev.last_px));
                if (ev.type === "OrderCanceled") ctx.log("canceled");
            }
        };
    "#,
    )
    .unwrap();
    let run = |chunk| {
        run_headless_backtest_json(&[
            "--parquet",
            file.to_str().unwrap(),
            "--strategy",
            strategy.to_str().unwrap(),
            "--from",
            "59000",
            "--to",
            "62000",
            "--bars",
            "1m:mid",
            "--chunk-frames",
            chunk,
        ])
    };
    let a = run("1");
    let b = run("128");
    for key in ["strategies", "ledger", "summary"] {
        assert_eq!(a[key], b[key], "{key}");
    }
    assert_eq!(a["summary"]["fill_count"], 1, "{a}");
    assert_eq!(a["summary"]["cancel_count"], 1, "{a}");
    assert_eq!(a["strategies"][0]["bars_processed"], 1);
    let logs = a["strategies"][0]["recent_logs"].as_array().unwrap();
    assert_eq!(
        logs.iter()
            .filter(|s| s.as_str().unwrap().starts_with("timer/"))
            .count(),
        5
    );
    let market: Vec<_> = logs
        .iter()
        .filter_map(Value::as_str)
        .filter(|s| s.starts_with("bid/") || s.starts_with("bar/"))
        .collect();
    assert_eq!(market, ["bid/50003", "bid/50009", "bar/60000/50010"]);
    assert!(logs.iter().any(|s| s == "canceled"));
    assert!(logs.iter().any(|s| {
        s.as_str()
            .is_some_and(|v| v.starts_with("fill/") && v != "fill/NaN")
    }));
}

#[test]
fn warmup_keeps_the_open_bucket_and_feeds_the_closed_bar_only_to_indicators() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let tape = write_stream(root, "trades", &[1, 70000, 130000, 190000, 250000], &[]);
    setup(
        root,
        &[tape],
        r#"
        import { Indicators } from "@velo/strategy-sdk";
        export default {
            indicators: {avg: Indicators.ema({period:2,input:"bar",timeframe:"1m"})},
            on_bar(ctx,b) {ctx.log(b.ts_event+"/"+ctx.indicators.avg.read()?.value);}
        };
    "#,
    );
    // The first close only warms up the EMA. The trade at 70s belongs to
    // the next bar, delivered after strategy start even with no more ticks in it.
    let report = run(
        root,
        &[
            "--from",
            "90001",
            "--warmup-ms",
            "90000",
            "--bars",
            "1m",
            "--chunk-frames",
            "1",
        ],
    );
    assert_eq!(
        report["strategies"][0]["recent_logs"],
        json!([
            "120000/50005",
            "180000/50015",
            "240000/50025",
            "300000/50035"
        ]),
        "{report}"
    );
}

#[test]
fn ticks_at_the_close_belong_to_the_closing_bar_and_the_next_tick_cannot_leak() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let trades = write_stream(
        root,
        "trades",
        &[1, 59000, 60000, 60000, 60001, 120000],
        &[],
    );
    setup(root, &[trades], BAR_LOG);
    let result = run(root, &["--bars", "1m", "--chunk-frames", "1"]);
    let kind = format!("{BTC}-1-MINUTE-LAST-INTERNAL");
    assert_eq!(
        result["strategies"][0]["recent_logs"],
        json!([
            format!("{kind}/60000/50030"),
            format!("{kind}/120000/50050")
        ])
    );
}

#[test]
fn implicit_indicator_period_closes_inside_an_idle_active_window() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let trades = write_stream(root, "trades", &[1, 70000], &[]);
    setup(
        root,
        &[trades],
        r#"
        import { Indicators } from "@velo/strategy-sdk";
        export default {
            indicators: {avg: Indicators.ema({period:2,input:"bar",timeframe:"1m"})},
            on_bar(ctx,b) {ctx.log(b.ts_event+"/"+ctx.indicators.avg.read()?.value);}
        };
    "#,
    );
    let result = run(root, &["--from", "90001", "--warmup-ms", "90000"]);
    assert_eq!(
        result["manifest"]["bar_plan"][BTC],
        json!([format!("{BTC}-1-MINUTE-LAST-INTERNAL")])
    );
    assert_eq!(
        result["strategies"][0]["recent_logs"],
        json!(["120000/50005"])
    );
}
