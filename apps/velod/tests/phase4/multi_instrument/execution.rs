use super::market_fixture::{opt, setup, write_stream};
use super::*;

#[test]
fn cross_seed_repeated_runs() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let ts = (0..18).map(|i| 60_000 + i * 1000).collect::<Vec<i64>>();
    let shard = write_stream(root, "quotes", &ts, &[]);
    setup(
        root,
        &[shard],
        r#"
    let n=0;
    export default {
        on_quote(ctx, q) {
            if(++n<=16)ctx.trade.market({side:(n%2)?"BUY":"SELL",amount:"0.001"});
        },
        on_order_event(ctx,e){ if(e.type==="OrderFilled")ctx.log("fill/"+Number(e.last_px)); }
    };
    "#,
    );
    for seed in ["17", "0"] {
        let mut variants = std::collections::BTreeSet::new();
        for _ in 0..4 {
            let r = run_headless_backtest_json(&[
                "--data-dir",
                root.to_str().unwrap(),
                "--strategy",
                root.join("alpha").to_str().unwrap(),
                "--symbols",
                "BTC",
                "--from",
                "59000",
                "--to",
                "79000",
                "--seed",
                seed,
                "--prob-slippage",
                "0.5",
            ]);
            assert_eq!(r["summary"]["fill_count"], 16);
            variants.insert(r["strategies"][0]["recent_logs"].to_string());
        }
        assert_eq!(variants.len(), 1, "seed={seed} {variants:?}");
    }
}

#[test]
fn seeded_run_and_opt_replay_the_same_fills_and_reports() {
    use rust_decimal::Decimal;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    // First exercise market slippage. Then touch each resting sell at its
    // limit before the next, higher print can sweep through it.
    let quotes = quote_shard(root, &[("49998", "50002"); 36]);
    let times: Vec<_> = (0..16).map(|i| 77_500 + i * 1000).collect();
    let trades = write_stream(root, "trades", &times, &[]);
    setup(
        root,
        &[quotes, trades],
        r#"
        let n = 0;
        export default {
            params: { qty: {type:"decimal", default:"0.001", min:"0.001", max:"0.05"} },
            on_quote(ctx) {
                if (++n === 1) ctx.log("random/" + Math.random());
                if (n <= 16) ctx.trade.market({side:n%2 ? "BUY":"SELL", amount:ctx.params.qty});
                else if (n <= 32) ctx.trade.limit({side:"SELL", amount:ctx.params.qty,
                    price:String(50000 + (n - 17) * 10), tif:"gtc"});
            },
            on_trade() {}
        };
    "#,
    );
    let path = root.join("run.json");
    let strategy = root.join("alpha");
    let execute = |args: &[&str]| {
        let args = [
            args,
            &["--prob-fill-on-limit", "0.5", "--prob-slippage", "0.5"],
        ]
        .concat();
        let run = run_headless_backtest_json(&args);
        let out = backtest_command()
            .arg("opt")
            .args(&args)
            .args(["--jobs", "1", "--param", "qty=0.001", "--json"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let opt: Value = velo_command::test_project::bt_report(&out);
        assert_eq!(opt["completed_trials"], 1);
        (run, opt)
    };
    let fills = |ledger: &Value| {
        ledger
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| e.get("fill").map(|f| json!([e["time_ns"], f])))
            .collect::<Vec<_>>()
    };
    let mut default = None;
    for seed in [None, Some(0), Some(42)] {
        let mut args = vec![
            "--data-dir",
            root.to_str().unwrap(),
            "--strategy",
            strategy.to_str().unwrap(),
            "--symbols",
            "BTC",
            "--from",
            "1",
            "--to",
            "360000",
        ];
        let mut config = json!({"version":1, "data_dir":root, "strategy":strategy, "symbols":["BTC"],
            "from":1, "to":360000});
        let value = seed.unwrap_or(0).to_string();
        if let Some(s) = seed {
            args.extend(["--seed", &value]);
            config["seed"] = json!(s);
        }
        fs::write(&path, config.to_string()).unwrap();
        let reports = execute(&args);
        let (run, opt) = &reports;
        let train = &opt["trials"][0]["train"];
        for manifest in [&run["manifest"], &train["manifest"]] {
            assert_eq!(manifest["seed"], seed.unwrap_or(0));
            assert!(manifest.get("mark_price_source").is_none());
        }
        let summary = &run["summary"];
        let trades = fills(&run["ledger"]);
        assert_eq!(trades, fills(&train["ledger"]));
        assert_eq!(summary["taker_fills"], 16);
        assert!(summary["maker_fills"].as_u64().unwrap() > 0);
        assert_eq!(summary["currency"], "USDC");
        let equity = summary["final_equity"].as_str().unwrap();
        assert_eq!(
            Decimal::from_str_exact(equity).unwrap() - Decimal::from(10_000),
            Decimal::from_str_exact(train["net_pnl"].as_str().unwrap()).unwrap()
        );
        assert_eq!(reports, execute(&args));
        assert_eq!(reports, execute(&["--manifest", path.to_str().unwrap()]));
        match seed {
            None => default = Some(reports),
            Some(0) => assert_eq!(default.as_ref().unwrap(), &reports),
            Some(_) => {
                let (zero, _) = default.as_ref().unwrap();
                assert_ne!(trades, fills(&zero["ledger"]));
                assert_ne!(summary["final_equity"], zero["summary"]["final_equity"]);
                assert_ne!(
                    run["strategies"][0]["recent_logs"],
                    zero["strategies"][0]["recent_logs"]
                );
            }
        }
    }
}

#[test]
fn startup_cancel_precedes_the_first_trade_of_each_role() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    // Trade-only bindings can plan limits without a warmed quote. Each
    // symbol receives its own first executable price in a separate chunk.
    let instruments = [("BTC", 60200), ("ETH", 60000), ("SOL", 60100)].map(|(asset, ms)| {
        let path = root.join(asset);
        fs::create_dir(&path).unwrap();
        let mut shard = write_stream(&path, "trades", &[ms, ms + 300], &[]);
        shard["path"] = json!(format!("{asset}/trades.parquet"));
        json!({
            "instrument_id":format!("{asset}-USD-PERP.HYPERLIQUID"), "aliases":[asset],
            "specs":[{"version":1, "from":0, "to":360000, "szDecimals":5}],
            "shards":[shard]
        })
    });
    fs::write(
        root.join("catalog.json"),
        json!({"version":1,"instruments":instruments}).to_string(),
    )
    .unwrap();
    let strategy = root.join("startup");
    let a = ("BTC-USD-PERP.HYPERLIQUID", 60200);
    let b = ("ETH-USD-PERP.HYPERLIQUID", 60000);
    let c = ("SOL-USD-PERP.HYPERLIQUID", 60100);
    let all = "ctx.trade.cancelAll({all_owned:true});";
    let over_limit = "ctx.trade.cancelAll({instrument:'b'}); buy('b','1');";
    for (cancel, end, ticks, pending, expected) in [
        ("", "61000", 6, 0, vec![b, c, a]),
        (
            "ctx.trade.cancelAll({instrument:'a'});",
            "61000",
            6,
            0,
            vec![b, c],
        ),
        (all, "61000", 6, 0, vec![c]),
        // Stop before A receives any price. Only a withdrawal may clear it.
        ("", "60150", 2, 1, vec![b, c]),
        (all, "60150", 2, 0, vec![c]),
        // B's replacement is denied at B's first price, without waiting for A.
        (over_limit, "60150", 2, 1, vec![c]),
    ] {
        velo_command::test_project::write_test_strategy_project(
            &strategy,
            r#"
            export default {
                roles: ["a","b","c"].map(name => ({name,permission:"trade",inputs:["trade"]})),
                on_start(ctx) {
                    const buy = (instrument,amount="0.01") => ctx.trade.limit({
                        instrument,side:"BUY",price:"50010",amount
                    });
                    buy("a"); buy("b"); CANCEL buy("c");
                },
                on_trade() {},
                on_order_event(ctx,e) {
                    if (e.type === "OrderDenied") ctx.log(e.reason.split(":")[0]+" "+e.ts_event);
                }
            }"#
            .replace("CANCEL", cancel),
        )
        .unwrap();
        let run = run_headless_backtest_json(&[
            "--data-dir",
            root.to_str().unwrap(),
            "--strategy",
            strategy.to_str().unwrap(),
            "--bind",
            "a=BTC,b=ETH,c=SOL",
            "--from",
            "59000",
            "--to",
            end,
            "--max-order-notional",
            "1000",
            "--chunk-frames",
            "1",
        ]);
        assert_eq!(run["strategies"][0]["trades_processed"], ticks, "{run}");
        let logs = if cancel == over_limit {
            json!(["risk_order_limit 60000000000"])
        } else {
            json!([])
        };
        assert_eq!(run["strategies"][0]["recent_logs"], logs, "{run}");
        assert_eq!(
            run["summary"]["pending_unsubmitted_commands"], pending,
            "{run}"
        );
        assert_eq!(run["summary"]["order_count"], expected.len(), "{run}");
        let fills: Vec<_> = run["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e.get("fill").is_some())
            .map(|e| {
                (
                    e["instrument"].as_str().unwrap(),
                    e["time_ns"].as_u64().unwrap() / 1_000_000,
                )
            })
            .collect();
        assert_eq!(fills, expected, "{cancel} {run}");
    }
}

fn write_btc_trades_eth_quotes(root: &Path, quotes: &[i64]) {
    let btc = write_stream(root, "trades", &[60000], &[]);
    let eth = write_stream(root, "quotes", quotes, &[]);
    let instrument = |asset: &str, shard: Value| {
        json!({
            "instrument_id": format!("{asset}-USD-PERP.HYPERLIQUID"), "aliases": [asset],
            "specs": [{"version": 1, "from": 0, "to": 360000, "szDecimals": 5}],
            "shards": [shard]
        })
    };
    fs::write(
        root.join("catalog.json"),
        json!({"version": 1, "instruments": [instrument("BTC", btc), instrument("ETH", eth)]})
            .to_string(),
    )
    .unwrap();
}

#[test]
fn reentrant_cancel_withdraws_the_unsent_submit_on_dispatch_denial() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let strategy = root.join("reentrant");
    let mut failures = Vec::new();
    // At 65000 only the first lease has expired. The second submit is
    // exactly due, still 1 ms away, or already due on that same quote.
    for (latency, second, fill_ns) in [
        ("3000", 62000, 65_000_000_000_u64),
        ("3000", 62001, 65_100_000_000),
        ("1000", 60001, 65_000_000_000),
    ] {
        write_btc_trades_eth_quotes(root, &[60000, second, 65000, 65100]);
        for cancel in [
            "ctx.trade.cancelAll({all_owned:true});",
            "ctx.trade.cancelAll({instrument:'b'});",
            "",
        ] {
            velo_command::test_project::write_test_strategy_project(
                &strategy,
                r#"
                let n = 0;
                export default {
                    roles: [
                        {name:"a", permission:"trade", inputs:["trade"]},
                        {name:"b", permission:"trade", inputs:["quote"]}
                    ],
                    on_quote(ctx, q) {
                        if (q.instrument_id === ctx.roles.b && ++n <= 2)
                            ctx.trade.limit({instrument:"b", side:"BUY", price:"50050", amount:"0.01", tif:"gtc"});
                    },
                    on_order_event(ctx, e) {
                        if (e.type === "OrderDenied") {
                            ctx.log(e.reason.split(":")[0]+" "+e.ts_event);
                            CANCEL
                        }
                        if (e.type === "OrderFilled") ctx.log("fill "+e.ts_event);
                    }
                };"#
                    .replace("CANCEL", cancel),
            )
            .unwrap();
            let expected = usize::from(cancel.is_empty());
            let mut logs = vec!["stale_dependency 65000000000".to_owned()];
            if cancel.is_empty() {
                logs.push(format!("fill {fill_ns}"));
            }
            for chunk in ["1", "3", "8"] {
                let run = run_headless_backtest_json(&[
                    "--data-dir",
                    root.to_str().unwrap(),
                    "--strategy",
                    strategy.to_str().unwrap(),
                    "--bind",
                    "a=BTC,b=ETH",
                    "--from",
                    "59000",
                    "--to",
                    "68000",
                    "--chunk-frames",
                    chunk,
                    "--submit-latency-ms",
                    latency,
                ]);
                let summary = &run["summary"];
                let actual = &run["strategies"][0]["recent_logs"];
                if *actual != json!(logs)
                    || summary["order_count"] != expected
                    || summary["fill_count"] != expected
                    || summary["cancel_count"] != 0
                    || summary["pending_unsubmitted_commands"] != 0
                {
                    failures.push(format!(
                        "chunk={chunk} second={second} cancel={cancel:?} logs={actual} summary={summary}"
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn all_owned_cancel_follows_the_resting_market_when_the_primary_goes_quiet() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write_btc_trades_eth_quotes(root, &[60000, 60200, 60400, 60600, 60800]);
    let strategy = root.join("alpha");
    velo_command::test_project::write_test_strategy_project(
        &strategy,
        r#"
        let n = 0;
        export default {
            roles: [
                { name:"a", permission:"trade", inputs:["trade"] },
                { name:"b", permission:"trade", inputs:["quote"] }
            ],
            on_quote(ctx, q) {
                if (q.instrument_id !== ctx.roles.b) return;
                if (++n === 1)
                    ctx.trade.limit({instrument:"b", side:"SELL", price:"50035", amount:"0.01", tif:"gtc"});
                if (n === 3) ctx.trade.cancelAll({all_owned:true});
            }
        };
    "#,
    )
    .unwrap();
    // ETH moves through 50035 on its fifth quote. The cancel must be released
    // on quote four even though BTC has had no update since the first quote.
    let result = run_headless_backtest_json(&[
        "--data-dir",
        root.to_str().unwrap(),
        "--strategy",
        strategy.to_str().unwrap(),
        "--bind",
        "a=BTC,b=ETH",
        "--from",
        "59000",
        "--to",
        "62000",
        "--chunk-frames",
        "1",
    ]);
    assert_eq!(result["summary"]["cancel_count"], 1, "{result}");
    assert_eq!(result["summary"]["fill_count"], 0, "{result}");
    assert_eq!(result["summary"]["pending_unsubmitted_commands"], 0);
}

#[test]
fn delayed_signal_bar_reaches_the_strategy_without_repricing_the_portfolio() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run = |visible: Option<i64>| {
        let mut shards = vec![write_stream(
            root,
            "bars",
            &[60000, 120000, 180000, 240000, 300000],
            &[60200, 120200, 180200, 240200, 300200],
        )];
        if let Some(ts) = visible {
            shards.push(write_stream(root, "bars", &[180000], &[ts]));
        }
        setup(
            root,
            &shards,
            r#"
            let sent = false;
            export default {
                on_bar(ctx, bar) {
                    if (bar.bar_type.includes("-3-MINUTE-")) ctx.log("signal");
                    else if (!sent) {
                        sent = true;
                        ctx.trade.market({side:"BUY", amount:"0.01"});
                    }
                }
            };
        "#,
        );
        let file = root.join("run.json");
        let args = ["--manifest", file.to_str().unwrap(), "--chunk-frames", "1"];
        run_headless_backtest_json(&args)
    };
    let baseline = run(None);
    assert_eq!(baseline["summary"]["unrealized_pnl"], "0.3", "{baseline}");
    for ts in [180300, 310000] {
        let result = run(Some(ts));
        assert_eq!(result["strategies"][0]["bars_processed"], 6, "{result}");
        assert_eq!(result["strategies"][0]["recent_logs"], json!(["signal"]));
        assert_eq!(result["ledger"], baseline["ledger"]);
        for metric in ["unrealized_pnl", "final_equity", "max_drawdown"] {
            assert_eq!(
                result["summary"][metric], baseline["summary"][metric],
                "{metric} at {ts}"
            );
        }
    }
}

#[test]
fn market_notional_denies_both_sides_before_execution_but_allows_a_real_close() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let quotes = write_stream(root, "quotes", &[60000, 61000, 62000, 63000], &[]);
    let run = |side: &str, slippage: &str, limit: &str| {
        let program = r#"
            let n = 0;
            export default {
                on_quote(ctx) {
                    if (++n === 1) ctx.trade.market({side:"SIDE", amount:"0.01" SLIPPAGE});
                    if (n === 3 && CLOSE) ctx.trade.market({side:"BUY", amount:"0.01", reduce_only:true});
                },
                on_order_event(ctx, e) {
                    if (e.type === "OrderDenied") ctx.log(e.reason.split(":")[0]);
                    if (e.type === "OrderFilled") ctx.log(e.order_side + " " + Number(e.last_px));
                }
            };
        "#
        .replace("SIDE", side)
        .replace("SLIPPAGE", slippage)
        .replace("CLOSE", if limit == "500" { "true" } else { "false" });
        setup(root, std::slice::from_ref(&quotes), &program);
        run_headless_backtest_json(&[
            "--data-dir",
            root.to_str().unwrap(),
            "--strategy",
            root.join("alpha").to_str().unwrap(),
            "--symbols",
            "BTC",
            "--from",
            "59000",
            "--to",
            "64000",
            "--max-order-notional",
            limit,
        ])
    };
    for side in ["BUY", "SELL"] {
        for slippage in [", slippage_bps:0", ""] {
            let result = run(side, slippage, "499");
            assert_eq!(
                result["summary"]["fill_count"], 0,
                "{side} {slippage} {result}"
            );
            assert_eq!(
                result["strategies"][0]["recent_logs"],
                json!(["risk_order_limit"]),
                "{side} {slippage} {result}"
            );
        }
    }
    // The sale reserves exactly 500, fills for 500.10 on the next quote, and
    // the buy to close exceeds the opening limit even at its reference price.
    let result = run("SELL", "", "500");
    assert_eq!(result["summary"]["fill_count"], 2, "{result}");
    assert_eq!(
        result["strategies"][0]["recent_logs"],
        json!(["SELL 50010", "BUY 50032"]),
        "{result}"
    );
}

fn quote_shard(root: &Path, rows: &[(&str, &str)]) -> Value {
    let times = Int64Array::from_iter_values((0..rows.len() as i64).map(|i| 60000 + i * 1000));
    let cols: [(&str, arrow_array::ArrayRef); 5] = [
        ("time", Arc::new(times)),
        (
            "bid_px",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
        ),
        (
            "ask_px",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
        ),
        ("bid_sz", Arc::new(StringArray::from(vec!["1"; rows.len()]))),
        ("ask_sz", Arc::new(StringArray::from(vec!["1"; rows.len()]))),
    ];
    let path = root.join("quotes.parquet");
    let batch = RecordBatch::try_from_iter(cols).unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    json!({
        "source":"quotes", "time_unit":"ms", "from":1, "to":360000, "path":"quotes.parquet",
        "sha256":format!("{:x}", Sha256::digest(fs::read(&path).unwrap()))
    })
}

#[test]
fn rounded_sell_budget_rejects_every_slippage_even_if_the_next_quote_can_fill() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let shard = quote_shard(
        root,
        &[
            ("100006", "100008"),
            ("100016", "100018"),
            ("100016", "100018"),
        ],
    );
    for bps in [0, 1, 50] {
        let program = r#"
            let sent = false;
            export default {
                on_quote(ctx) {
                    if (sent) return;
                    sent = true;
                    ctx.trade.market({side:"SELL", amount:"0.01", slippage_bps:BPS});
                },
                on_order_event(ctx, e) {
                    if (e.type === "OrderDenied") ctx.log(e.reason.split(":")[0]);
                    if (e.type === "OrderFilled") ctx.log(String(Number(e.last_px)));
                }
            };
        "#
        .replace("BPS", &bps.to_string());
        setup(root, std::slice::from_ref(&shard), &program);
        for (limit, fills, log) in [("1000.08", 0, "risk_order_limit"), ("1000.10", 1, "100016")] {
            let result = run_headless_backtest_json(&[
                "--data-dir",
                root.to_str().unwrap(),
                "--strategy",
                root.join("alpha").to_str().unwrap(),
                "--symbols",
                "BTC",
                "--from",
                "59000",
                "--to",
                "63000",
                "--max-order-notional",
                limit,
            ]);
            assert_eq!(
                result["summary"]["fill_count"], fills,
                "{bps} {limit} {result}"
            );
            assert_eq!(
                result["strategies"][0]["recent_logs"],
                json!([log]),
                "{bps} {limit} {result}"
            );
        }
    }
}

#[test]
fn triggered_exit_uses_the_resting_limit_for_self_trade_prevention() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for (entry, exit, trigger, limit, gap, book, safe) in [
        (
            "BUY",
            "SELL",
            "49995",
            "49994",
            ("49990", "49991"),
            ("49990", "50010"),
            "49992",
        ),
        (
            "SELL",
            "BUY",
            "50025",
            "50026",
            ("50029", "50030"),
            ("50010", "50030"),
            "50028",
        ),
    ] {
        let start = ("50000", "50020");
        let shard = quote_shard(root, &[start, start, start, start, gap, book, book, book]);
        for price in [limit, trigger, safe] {
            let program = r#"
                let n = 0;
                export default {
                    on_quote(ctx) {
                        if (++n === 1) ctx.trade.market({side:"ENTRY", amount:"0.02"});
                        if (n === 3) ctx.trade.stop({side:"EXIT", trigger:"TRIG", limit_price:"LIMIT_PX",
                            amount:"0.01", reduce_only:true});
                        if (n === 6) {
                            const stop = ctx.query.orders().find(o => o.order_type === "STOP_LIMIT");
                            ctx.log(stop.order_status + " " + Number(stop.price));
                            ctx.trade.limit({side:"ENTRY", price:"NEXT", amount:"0.01", tif:"gtc"});
                        }
                    },
                    on_order_event(ctx,e) {
                        if (e.type === "OrderAccepted") ctx.log("accepted");
                        if (e.type === "OrderDenied") ctx.log(e.reason.split(":")[0]);
                    }
                };
            "#.replace("ENTRY", entry).replace("EXIT", exit).replace("TRIG", trigger)
              .replace("LIMIT_PX", limit).replace("NEXT", price);
            setup(root, std::slice::from_ref(&shard), &program);
            let result = run_headless_backtest_json(&[
                "--manifest",
                root.join("run.json").to_str().unwrap(),
            ]);
            let decision = if price == safe {
                "accepted"
            } else {
                "self_trade_prevented"
            };
            assert_eq!(
                result["summary"]["fill_count"], 1,
                "{entry} {price} {result}"
            );
            assert_eq!(
                result["strategies"][0]["recent_logs"],
                json!([
                    "accepted",
                    "accepted",
                    format!("TRIGGERED {limit}"),
                    decision
                ]),
                "{entry} {price} {result}"
            );
        }
    }
}

#[test]
fn replay_trigger_blocks_a_later_amend_at_the_limit_but_allows_a_safe_price() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let start = ("50000", "50020");
    let gap = ("49990", "49991");
    let book = ("49990", "50010");
    let shard = quote_shard(
        root,
        &[start, start, start, start, gap, book, book, book, book],
    );
    for (price, expected) in [
        ("49994", "self_trade_prevented"),
        ("49992", "updated 49992"),
    ] {
        let program = r#"
            let n = 0, bid;
            export default {
                on_quote(ctx) {
                    if (++n === 1) ctx.trade.market({side:"BUY",amount:"0.02"});
                    if (n === 3) {
                        ctx.trade.stop({side:"SELL",trigger:"49995",limit_price:"49994",amount:"0.01",reduce_only:true});
                        bid = ctx.trade.limit({side:"BUY",amount:"0.01",price:"49989",tif:"gtc"});
                    }
                    if (n === 6) {
                        const stop = ctx.query.orders().find(o => o.order_type === "STOP_LIMIT");
                        ctx.log(stop.order_status + " " + Number(stop.price));
                        ctx.trade.amend({order_id:bid,price:"NEXT"});
                    }
                },
                on_order_event(ctx,e) {
                    if (e.type === "OrderDenied") ctx.log(e.reason.split(":")[0]);
                    if (e.type === "OrderUpdated" && e.client_order_id === bid) ctx.log("updated " + Number(e.price));
                }
            };
        "#.replace("NEXT",price);
        setup(root, std::slice::from_ref(&shard), &program);
        let result =
            run_headless_backtest_json(&["--manifest", root.join("run.json").to_str().unwrap()]);
        assert_eq!(result["summary"]["fill_count"], 1, "{price} {result}");
        assert_eq!(
            result["strategies"][0]["recent_logs"],
            json!(["TRIGGERED 49994", expected]),
            "{price} {result}"
        );
    }
}

#[test]
fn paper_manual_trigger_reaches_the_account_order_subscription() {
    use nautilus_common::msgbus;
    use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
    use nautilus_model::{
        enums::OrderSide,
        events::{OrderEventAny, OrderTriggered},
        identifiers::{AccountId, ClientOrderId, InstrumentId, TraderId, VenueOrderId},
        orders::Order,
        types::Money,
    };
    use velo_command::command::Command as TradeCommand;
    use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};

    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(tokio::task::LocalSet::new().run_until(async {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-STP"),
            id.venue,
            Money::from("50000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let gate = &ctx.execution.risk_gate;
            tokio::time::timeout(Duration::from_secs(5), async {
                while !gate.has_global_event_sync() || ctx.node.cache.borrow().quote(&id).is_none()
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            let command = |text| TradeCommand::parse_repl(text).unwrap();
            ctx.execute_manual_command(&command("buy 0.02"), Some("BTC"))
                .await
                .unwrap();
            let stop = command("stop sell 49000 -a 0.01 --limit 48999 --reduce-only");
            let result = ctx
                .execute_manual_command(&stop, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::Order(report)) = result.exchange else {
                panic!("expected stop limit acknowledgement")
            };
            let cid = ClientOrderId::from(report.client_order_id.as_deref().unwrap());
            let sid = ctx.node.cache.borrow().order(&cid).unwrap().strategy_id();
            let ts = get_atomic_clock_realtime().get_time_ns();
            let event = OrderTriggered::new(
                ctx.trader_id,
                sid,
                id,
                cid,
                UUID4::new(),
                ts,
                ts,
                false,
                Some(VenueOrderId::from(report.venue_order_id.as_str())),
                Some(ctx.account_id),
            );
            // Inject just the venue transition. The manual desk has no strategy bridge.
            let triggered = OrderEventAny::Triggered(event);
            ctx.node.cache.borrow_mut().update_order(&triggered)?;
            let topic = msgbus::switchboard::get_event_order_topic(sid);
            let resting = || gate.close_reservations(id, OrderSide::Sell)[0].is_resting_limit;
            msgbus::publish_order_event(
                topic,
                &OrderEventAny::Triggered(OrderTriggered {
                    account_id: Some(AccountId::from("HYPERLIQUID-OTHER")),
                    ..event
                }),
            );
            assert!(!resting());
            msgbus::publish_order_event(topic, &triggered);
            assert!(resting());
            let buy = command("limit buy 0.01 48999");
            let err = ctx
                .execute_manual_command(&buy, Some("BTC"))
                .await
                .unwrap_err();
            assert_eq!(err.code, "self_trade_prevented");
            Ok(())
        })
        .await
        .unwrap();
    }));
}

mod paper_stp {
    use super::*;
    use nautilus_common::msgbus::{self, TypedHandler};
    use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
    use nautilus_model::{
        data::{Data, QuoteTick},
        enums::{LiquiditySide, OrderSide, OrderStatus, OrderType},
        events::{OrderEventAny, OrderFilled, OrderTriggered},
        identifiers::{ClientOrderId, InstrumentId, StrategyId, TradeId, TraderId},
        orders::Order,
        types::{Currency, Money, Price, Quantity},
    };
    use velo_command::{
        command::Command as TradeCommand,
        strategy::{StrategyBatchModifyLeg, StrategyTimeInForce},
    };
    use velo_strategy_step::{StrategyBatchOrder, StrategyTrade};
    use velod::{
        bridge::{
            BridgeSubscriptions, BridgeTelemetry, MailboxDriver, MarketMailbox, VeloStrategyBridge,
        },
        live_host::{LIVE_NODE_TEST_LOCK, LiveNodeContext, LiveNodeHost},
    };

    fn run<F: std::future::Future<Output = ()>>(
        case: impl FnOnce(LiveNodeContext, InstrumentId) -> F + Send,
    ) {
        // Nautilus uses a thread-local bus. Each case must exercise the first
        // admission after triggering on its own account and empty bus.
        std::thread::scope(|s| {
            s.spawn(move || {
                let _lock = LIVE_NODE_TEST_LOCK
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(tokio::task::LocalSet::new().run_until(async {
                    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
                    let host = LiveNodeHost::build_paper(
                        TraderId::from("TRADER-STP"),
                        id.venue,
                        Money::from("50000 USDC"),
                        true,
                        None,
                        None,
                        None,
                    )
                    .unwrap();
                    host.run_hosted(|ctx| async move {
                        ctx.wait_until_running(Duration::from_secs(5)).await?;
                        tokio::time::timeout(Duration::from_secs(5), async {
                            while !ctx.execution.risk_gate.has_global_event_sync()
                                || ctx.node.cache.borrow().quote(&id).is_none()
                            {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await?;
                        case(ctx, id).await;
                        Ok(())
                    })
                    .await
                    .unwrap();
                }));
            })
            .join()
            .unwrap()
        });
    }

    struct Receipt {
        client_order_id: ClientOrderId,
        venue_order_id: nautilus_model::identifiers::VenueOrderId,
        status: velo_command::protocol::VeloOrderStatus,
    }

    async fn submit(ctx: &LiveNodeContext, line: &str) -> Receipt {
        let result = ctx
            .execute_manual_command(&TradeCommand::parse_repl(line).unwrap(), Some("BTC"))
            .await
            .unwrap();
        let Some(ExchangeResult::Order(report)) = result.exchange else {
            panic!("expected order for {line}")
        };
        Receipt {
            client_order_id: ClientOrderId::from(report.client_order_id.as_deref().unwrap()),
            venue_order_id: nautilus_model::identifiers::VenueOrderId::from(
                report.venue_order_id.as_str(),
            ),
            status: report.status,
        }
    }

    async fn denied(ctx: &LiveNodeContext, line: &str) {
        rejected(ctx, line, "self_trade_prevented").await;
    }

    async fn rejected(ctx: &LiveNodeContext, line: &str, code: &str) {
        let err = ctx
            .execute_manual_command(&TradeCommand::parse_repl(line).unwrap(), Some("BTC"))
            .await
            .unwrap_err();
        assert_eq!(err.code, code, "{line}: {err:?}");
    }

    fn account_limit(ctx: &LiveNodeContext, limit: i64) {
        ctx.execution
            .risk_gate
            .configure(
                velo_engine_core::risk_guard::RiskLimitUpdate {
                    max_account_exposure: Some(limit.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
    }

    async fn amended(ctx: &LiveNodeContext, cid: ClientOrderId, args: &str) {
        let cmd = TradeCommand::parse_repl(&format!("amend {cid} {args}")).unwrap();
        let result = ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
        assert!(matches!(result.exchange, Some(ExchangeResult::Amend(_))));
    }

    async fn reject_trigger_price(ctx: &LiveNodeContext, cid: ClientOrderId, args: &str) {
        let gate = &ctx.execution.risk_gate;
        let snapshot = || {
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&cid).unwrap();
            (
                order.init_id(),
                order.venue_order_id(),
                order.order_type(),
                order.trigger_price(),
                order.price(),
                order.leaves_qty(),
                order.status(),
                order.event_count(),
                gate.status().total_open_notional,
                gate.state_version()
                    .load(std::sync::atomic::Ordering::Acquire),
            )
        };
        let before = snapshot();
        let cmd = TradeCommand::parse_repl(&format!("amend {cid} {args}")).unwrap();
        let result = ctx.execute_manual_command(&cmd, Some("BTC")).await;
        assert_eq!(snapshot(), before, "{args} returned {result:?}");
        let err = result.unwrap_err();
        assert_eq!(err.code, "invalid_input");
        assert!(err.message.contains("--price"));
    }

    #[test]
    fn paper_trigger_market_rejects_price_before_reserving_or_sending() {
        use rust_decimal::Decimal;

        for sync_first in [false, true] {
            run(move |ctx, id| async move {
                account_limit(&ctx, 504);
                let report = submit(&ctx, "stop buy 50100 -a 0.01").await;
                let cid = report.client_order_id;
                let gate = &ctx.execution.risk_gate;
                let sync = || {
                    gate.sync_account_from_cache(
                        &ctx.node.cache.borrow(),
                        &id.venue,
                        &ctx.account_id,
                    )
                    .unwrap();
                };
                if sync_first {
                    sync();
                }
                assert_eq!(gate.status().total_open_notional, Decimal::new(50350, 2));
                for args in [
                    "--amount 0.0101 --price 49500",
                    "--price 49500",
                    "--price 51000",
                    "--price 50100",
                    "--price 50100 --amount 0.0101",
                ] {
                    reject_trigger_price(&ctx, cid, args).await;
                }
                rejected(
                    &ctx,
                    &format!("amend {cid} --amount 0.0101"),
                    "risk_limit_exceeded",
                )
                .await;
                assert_eq!(gate.status().total_open_notional, Decimal::new(50350, 2));
                account_limit(&ctx, 509);
                amended(&ctx, cid, "--amount 0.0101").await;
                let check = || {
                    let cache = ctx.node.cache.borrow();
                    let order = cache.order(&cid).unwrap();
                    assert_eq!(order.venue_order_id(), Some(report.venue_order_id));
                    assert_eq!(order.trigger_price(), Some(Price::from("50100")));
                    assert_eq!(order.price(), None);
                    assert_eq!(order.leaves_qty(), Quantity::from("0.0101"));
                    assert_eq!(gate.status().total_open_notional, Decimal::new(508535, 3));
                };
                check();
                sync();
                check();
                reject_trigger_price(&ctx, cid, "--price 50100").await;
                amended(&ctx, cid, "--amount 0.01").await;
                assert_eq!(gate.status().total_open_notional, Decimal::new(50350, 2));
            });
        }
    }

    #[test]
    fn paper_trigger_market_preserves_following_order_limit_across_sync() {
        use rust_decimal::Decimal;

        run(|ctx, id| async move {
            account_limit(&ctx, 1001);
            let cid = submit(&ctx, "stop buy 50100 -a 0.01").await.client_order_id;
            let next = "limit buy 0.01 49900";
            let gate = &ctx.execution.risk_gate;
            rejected(&ctx, next, "risk_limit_exceeded").await;
            reject_trigger_price(&ctx, cid, "--price 49500").await;
            rejected(&ctx, next, "risk_limit_exceeded").await;
            for step in 0..3 {
                {
                    let cache = ctx.node.cache.borrow();
                    if step == 0 {
                        gate.sync_account_from_cache(&cache, &id.venue, &ctx.account_id)
                            .unwrap();
                    } else {
                        gate.sync_verified_account(
                            &cache,
                            &id.venue,
                            &ctx.account_id,
                            get_atomic_clock_realtime().get_time_ns().as_millis(),
                            50000.into(),
                            &[],
                        )
                        .unwrap();
                    }
                }
                assert_eq!(gate.status().total_open_notional, Decimal::new(50350, 2));
                rejected(&ctx, next, "risk_limit_exceeded").await;
            }
            account_limit(&ctx, 1004);
            reject_trigger_price(&ctx, cid, "--price 51000").await;
            assert_eq!(
                submit(&ctx, next).await.status,
                velo_command::protocol::VeloOrderStatus::Accepted
            );
            assert_eq!(gate.status().total_open_notional, Decimal::new(100250, 2));
        });
    }

    #[test]
    fn paper_trigger_market_and_limit_amendment_types_are_distinct() {
        run(|ctx, id| async move {
            quote(&ctx, id, "99990.0", "99991.0");
            let cid = submit(&ctx, "stop buy 100006 -a 0.01")
                .await
                .client_order_id;
            let gate = &ctx.execution.risk_gate;
            for bound in [false, true] {
                if bound {
                    gate.sync_account_from_cache(
                        &ctx.node.cache.borrow(),
                        &id.venue,
                        &ctx.account_id,
                    )
                    .unwrap();
                }
                reject_trigger_price(&ctx, cid, "--price 100000").await;
                assert_eq!(
                    gate.status().total_open_notional,
                    rust_decimal::Decimal::new(100510, 2)
                );
            }
        });
        run(|ctx, _| async move {
            let cid = submit(&ctx, "take buy 49900 -a 0.01").await.client_order_id;
            assert_eq!(
                ctx.node.cache.borrow().order(&cid).unwrap().order_type(),
                OrderType::MarketIfTouched
            );
            reject_trigger_price(&ctx, cid, "--price 49900").await;
            reject_trigger_price(&ctx, cid, "--price 49500 --amount 0.009").await;
            amended(&ctx, cid, "--amount 0.009").await;
            assert_eq!(
                ctx.node.cache.borrow().order(&cid).unwrap().leaves_qty(),
                Quantity::from("0.009")
            );
            for (command, new_price, trigger) in [
                ("limit buy 0.01 49500", "49510", None),
                (
                    "stop buy 50100 -a 0.01 --limit 50110",
                    "50120",
                    Some(Price::from("50100")),
                ),
            ] {
                let cid = submit(&ctx, command).await.client_order_id;
                amended(&ctx, cid, &format!("--price {new_price}")).await;
                let cache = ctx.node.cache.borrow();
                let order = cache.order(&cid).unwrap();
                assert_eq!(order.price(), Some(Price::from(new_price)));
                assert_eq!(order.trigger_price(), trigger);
            }
        });
    }

    fn quote(ctx: &LiveNodeContext, id: InstrumentId, bid: &str, ask: &str) {
        let last = *ctx.node.cache.borrow().quote(&id).unwrap();
        let ts = get_atomic_clock_realtime().get_time_ns();
        let quote = QuoteTick {
            bid_price: Price::from(bid),
            ask_price: Price::from(ask),
            ts_init: ts,
            ts_event: ts,
            ..last
        };
        ctx.node
            .data_engine
            .borrow_mut()
            .process_data(Data::Quote(quote));
    }

    async fn wait_status(ctx: &LiveNodeContext, cid: ClientOrderId, status: OrderStatus) {
        let deadline = Instant::now() + Duration::from_secs(3);
        while !ctx
            .node
            .cache
            .borrow()
            .order(&cid)
            .is_some_and(|o| o.status() == status)
        {
            assert!(Instant::now() < deadline, "{cid} did not reach {status}");
            tokio::task::yield_now().await;
        }
    }

    fn attach(ctx: &LiveNodeContext, sid: StrategyId, id: InstrumentId) {
        ctx.attach_strategy(VeloStrategyBridge::new(
            sid,
            BridgeSubscriptions {
                instrument_id: id,
                extra_instruments: vec![],
                quotes: false,
                trades: false,
                book_deltas: false,
                bar_types: vec![],
                mark_funding: false,
                timer_ms: None,
                role_gate: None,
            }
            .with_quote_depth(),
            MailboxDriver::new(MarketMailbox::new(vec![id])),
            ctx.risk_gate(),
            BridgeTelemetry::default(),
        ))
        .unwrap();
    }

    #[test]
    fn paper_trigger_market_cannot_be_replaced_before_the_first_account_sync() {
        run(|ctx, id| async move {
            let sid = StrategyId::from("VELO-PAPER-OWNER");
            attach(&ctx, sid, id);
            let cid = ClientOrderId::from("PENDING-STOP");
            let btc = ctx.resolve_instrument("BTC").unwrap();
            let send = |trade| ctx.dispatch_strategy_trade_fire_and_forget(sid, &trade, &btc);
            let stop = StrategyTrade::Stop {
                instrument_id: id,
                side: OrderSide::Buy,
                amount: Some("0.01".into()),
                trigger: "50100".into(),
                limit_price: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: Some(cid.to_string()),
            };
            let take = StrategyTrade::Take {
                instrument_id: id,
                side: OrderSide::Buy,
                amount: "0.01".into(),
                trigger: "50100".into(),
                limit_price: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: Some(cid.to_string()),
            };
            send(stop.clone()).unwrap();
            let init = ctx.node.cache.borrow().order(&cid).unwrap().init_id();
            let gate = &ctx.execution.risk_gate;
            let unchanged = || {
                let cache = ctx.node.cache.borrow();
                let order = cache.order(&cid).unwrap();
                assert_eq!(order.order_type(), OrderType::StopMarket);
                assert_eq!(order.init_id(), init);
                assert_eq!(order.trigger_price(), Some(Price::from("50100")));
                assert_eq!(order.price(), None);
                assert_eq!(
                    gate.status().total_open_notional,
                    rust_decimal::Decimal::new(50350, 2)
                );
            };
            // No yield between initial dispatch and the first replacement attempt.
            for after_ack in [false, true] {
                if after_ack {
                    wait_status(&ctx, cid, OrderStatus::Accepted).await;
                }
                for replacement in [stop.clone(), take.clone()] {
                    assert_eq!(send(replacement).unwrap_err().code, "duplicate_order");
                    unchanged();
                }
            }
            for trade in [
                StrategyTrade::Amend {
                    instrument_id: id,
                    order_id: cid.to_string(),
                    price: Some("49500".into()),
                    amount: None,
                    ttl_ms: None,
                },
                StrategyTrade::BatchModify {
                    instrument_id: id,
                    modifies: vec![StrategyBatchModifyLeg {
                        order_id: cid.to_string(),
                        price: Some("49500".into()),
                        amount: Some("0.0101".into()),
                    }],
                    ttl_ms: None,
                },
            ] {
                assert_eq!(send(trade).unwrap_err().code, "modify_failed");
                unchanged();
            }
            gate.sync_account_from_cache(&ctx.node.cache.borrow(), &id.venue, &ctx.account_id)
                .unwrap();
            unchanged();
        });
    }

    #[derive(Clone, Copy, Debug)]
    enum Route {
        Manual,
        ManualAmend,
        Batch,
        BatchAmend,
    }

    #[test]
    fn data_engine_triggers_without_notification_protect_every_entry_point() {
        for long in [true, false] {
            for route in [
                Route::Manual,
                Route::ManualAmend,
                Route::Batch,
                Route::BatchAmend,
            ] {
                run(move |ctx, id| async move {
                    let (entry, exit, side, trigger, limit, safe, far, gap, book) = if long {
                        (
                            "buy",
                            "sell",
                            OrderSide::Buy,
                            "49995",
                            "49994",
                            "49992",
                            "49989",
                            ("49990.0", "49991.0"),
                            ("49990.0", "50010.0"),
                        )
                    } else {
                        (
                            "sell",
                            "buy",
                            OrderSide::Sell,
                            "50025",
                            "50026",
                            "50028",
                            "50031",
                            ("50029.0", "50030.0"),
                            ("50010.0", "50030.0"),
                        )
                    };
                    let entry_report = submit(&ctx, &format!("{entry} 0.02")).await;
                    wait_status(&ctx, entry_report.client_order_id, OrderStatus::Filled).await;
                    let exit_report = submit(
                        &ctx,
                        &format!("stop {exit} {trigger} -a 0.01 --limit {limit} --reduce-only"),
                    )
                    .await;
                    let cid = exit_report.client_order_id;
                    let gate = &ctx.execution.risk_gate;
                    let exit_side = if long {
                        OrderSide::Sell
                    } else {
                        OrderSide::Buy
                    };
                    let resting = || {
                        gate.close_reservations(id, exit_side)
                            .into_iter()
                            .find(|o| o.client_order_id == cid)
                            .unwrap()
                            .is_resting_limit
                    };
                    let sid = StrategyId::from("VELO-PAPER-OTHER");
                    let btc = ctx.resolve_instrument("BTC").unwrap();
                    let batch = |price: &str| StrategyTrade::Batch {
                        instrument_id: id,
                        orders: [far, price]
                            .map(|p| StrategyBatchOrder::Limit {
                                side,
                                amount: "0.01".into(),
                                price: p.into(),
                                tif: Some(StrategyTimeInForce::Gtc),
                                reduce_only: false,
                            })
                            .to_vec(),
                        ttl_ms: None,
                        client_order_id: None,
                    };
                    let send =
                        |trade| ctx.dispatch_strategy_trade_fire_and_forget(sid, &trade, &btc);
                    let mut original = Vec::new();
                    if matches!(route, Route::Batch | Route::BatchAmend) {
                        attach(&ctx, sid, id);
                        send(batch(if long { "49988" } else { "50032" })).unwrap();
                        original = gate
                            .close_reservations(id, side)
                            .into_iter()
                            .filter(|o| o.strategy_id == Some(sid))
                            .map(|o| o.client_order_id)
                            .collect();
                        assert_eq!(original.len(), 2);
                        for &leg in &original {
                            wait_status(&ctx, leg, OrderStatus::Accepted).await;
                        }
                    }
                    let earlier = submit(&ctx, &format!("limit {entry} 0.01 {far}")).await;
                    let count = std::rc::Rc::new(std::cell::Cell::new(0));
                    let seen = count.clone();
                    let handler = TypedHandler::from(move |e: &OrderEventAny| {
                        if matches!(e, OrderEventAny::Triggered(t) if t.client_order_id == cid) {
                            seen.set(seen.get() + 1);
                        }
                    });
                    msgbus::subscribe_order_events("events.order.*".into(), handler.clone(), None);
                    // Suppress the automatic fixture ticks, leaving just these two
                    // DataEngine quotes to drive the native matching engine.
                    tokio::time::pause();
                    let (release, hold) = std::sync::mpsc::channel();
                    let clock_hold = tokio::task::spawn_blocking(move || {
                        hold.recv_timeout(Duration::from_secs(5))
                    });
                    quote(&ctx, id, gap.0, gap.1);
                    wait_status(&ctx, cid, OrderStatus::Triggered).await;
                    quote(&ctx, id, book.0, book.1);
                    tokio::task::yield_now().await;
                    assert_eq!(
                        ctx.node.cache.borrow().order(&cid).unwrap().leaves_qty(),
                        Quantity::from("0.01")
                    );
                    assert_eq!(count.get(), 0);
                    assert!(!resting());
                    match route {
                        Route::Manual => denied(&ctx, &format!("limit {entry} 0.01 {limit}")).await,
                        Route::ManualAmend => {
                            denied(
                                &ctx,
                                &format!("amend {} --price {limit}", earlier.venue_order_id),
                            )
                            .await
                        }
                        Route::Batch => {
                            assert_eq!(send(batch(limit)).unwrap_err().code, "self_trade_prevented")
                        }
                        Route::BatchAmend => {
                            let modifies = original
                                .iter()
                                .zip([safe, limit])
                                .map(|(leg, price)| StrategyBatchModifyLeg {
                                    order_id: leg.to_string(),
                                    price: Some(price.into()),
                                    amount: None,
                                })
                                .collect();
                            assert_eq!(
                                send(StrategyTrade::BatchModify {
                                    instrument_id: id,
                                    modifies,
                                    ttl_ms: None
                                })
                                .unwrap_err()
                                .code,
                                "self_trade_prevented"
                            );
                        }
                    }
                    assert!(resting(), "{long} {route:?}");
                    denied(&ctx, &format!("limit {entry} 0.01 {trigger}")).await;
                    let allowed = submit(&ctx, &format!("limit {entry} 0.01 {safe}")).await;
                    assert_eq!(
                        allowed.status,
                        velo_command::protocol::VeloOrderStatus::Accepted
                    );
                    denied(
                        &ctx,
                        &format!("amend {} --price {limit}", allowed.venue_order_id),
                    )
                    .await;
                    assert_eq!(count.get(), 0);
                    msgbus::unsubscribe_order_events("events.order.*".into(), &handler);
                    release.send(()).unwrap();
                    clock_hold.await.unwrap().unwrap();
                    tokio::time::resume();
                });
            }
        }
    }

    #[test]
    fn native_partial_fill_protects_the_remaining_limit_in_either_event_order() {
        for fill_first in [true, false] {
            run(move |ctx, id| async move {
                let entry = submit(&ctx, "buy 0.02").await;
                wait_status(&ctx, entry.client_order_id, OrderStatus::Filled).await;
                let stop =
                    submit(&ctx, "stop sell 49000 -a 0.01 --limit 48999 --reduce-only").await;
                let cid = stop.client_order_id;
                let sid = ctx.node.cache.borrow().order(&cid).unwrap().strategy_id();
                let ts = get_atomic_clock_realtime().get_time_ns();
                let trigger = OrderEventAny::Triggered(OrderTriggered::new(
                    ctx.trader_id,
                    sid,
                    id,
                    cid,
                    UUID4::new(),
                    ts,
                    ts,
                    false,
                    Some(stop.venue_order_id),
                    Some(ctx.account_id),
                ));
                let fill = OrderEventAny::Filled(OrderFilled::new(
                    ctx.trader_id,
                    sid,
                    id,
                    cid,
                    stop.venue_order_id,
                    ctx.account_id,
                    TradeId::from("TEST-PART"),
                    OrderSide::Sell,
                    OrderType::StopLimit,
                    Quantity::from("0.00500"),
                    Price::from("48999.0"),
                    Currency::USDC(),
                    LiquiditySide::Maker,
                    UUID4::new(),
                    ts,
                    ts,
                    false,
                    None,
                    None,
                    None,
                ));
                let process = |e| ctx.node.exec_engine.borrow_mut().process(e);
                if !fill_first {
                    process(&trigger);
                }
                process(&fill);
                let held = ctx
                    .execution
                    .risk_gate
                    .close_reservations(id, OrderSide::Sell);
                assert_eq!(held.len(), 1);
                assert!(held[0].is_resting_limit);
                assert_eq!(held[0].remaining_qty, Quantity::from("0.005").as_decimal());
                if fill_first {
                    process(&trigger);
                }
                {
                    let cache = ctx.node.cache.borrow();
                    let order = cache.order(&cid).unwrap();
                    assert_eq!(order.leaves_qty(), Quantity::from("0.005"));
                    assert_eq!(order.is_triggered(), Some(!fill_first));
                }
                denied(&ctx, "limit buy 0.01 48999").await;
                let allowed = submit(&ctx, "limit buy 0.01 48997").await;
                denied(
                    &ctx,
                    &format!("amend {} --price 48999", allowed.venue_order_id),
                )
                .await;
            });
        }
    }
}

#[test]
fn resting_exit_stp_is_symmetric_after_a_long_or_short_fill() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    // Keep both limits inside the spread so only the initial market order fills.
    let shard = quote_shard(root, &[("50000", "50002"); 7]);
    for entry in ["BUY", "SELL"] {
        for first in ["BUY", "SELL"] {
            for (ask, crosses) in [("50001", true), ("50000.5", true), ("50001.5", false)] {
                let program = r#"
                    let n = 0;
                    const entry = "ENTRY", first = "FIRST";
                    export default {
                        on_quote(ctx) {
                            if (++n === 1) ctx.trade.market({side:entry, amount:"0.02"});
                            if (n !== 3 && n !== 5) return;
                            const side = n === 3 ? first : (first === "BUY" ? "SELL" : "BUY");
                            ctx.trade.limit({side, price:side === "BUY" ? "50001" : "ASK",
                                amount:"0.01", tif:"gtc", reduce_only:side !== entry});
                        },
                        on_order_event(ctx, e) {
                            if (e.type === "OrderAccepted") ctx.log("accepted");
                            if (e.type === "OrderDenied") ctx.log(e.reason.split(":")[0]);
                        }
                    };
                "#
                .replace("ENTRY", entry)
                .replace("FIRST", first)
                .replace("ASK", ask);
                setup(root, std::slice::from_ref(&shard), &program);
                let result = run_headless_backtest_json(&[
                    "--manifest",
                    root.join("run.json").to_str().unwrap(),
                ]);
                let expected = if crosses {
                    "self_trade_prevented"
                } else {
                    "accepted"
                };
                assert_eq!(
                    result["summary"]["fill_count"], 1,
                    "{entry} {first} {ask} {result}"
                );
                assert_eq!(
                    result["strategies"][0]["recent_logs"],
                    json!(["accepted", "accepted", expected]),
                    "{entry} {first} {ask} {result}"
                );
            }
        }
    }
}

#[test]
fn market_batch_enforces_each_ioc_price_before_matching_the_next_bar() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let stream = write_stream(
        root,
        "bars",
        &[60000, 120000, 180000, 240000, 300000],
        &[60200, 120200, 180200, 240200, 300200],
    );
    setup(
        root,
        &[stream],
        r#"
        let sent = false;
        export default {
            on_bar(ctx) {
                if (sent) return;
                sent = true;
                ctx.trade.batch({orders:[
                    {kind:"market", side:"BUY", amount:"0.01", slippage_bps:1},
                    {kind:"market", side:"BUY", amount:"0.02", slippage_bps:150}
                ]});
            }
        };
    "#,
    );
    let file = root.join("run.json");
    let run = run_headless_backtest_json(&["--manifest", file.to_str().unwrap()]);
    // Decision price 50000. At 50010 the 50005 leg cancels and only the
    // 50750 leg takes liquidity, at the available price rather than its cap.
    assert_eq!(run["summary"]["cancel_count"], 1, "{run}");
    assert_eq!(run["summary"]["taker_fills"], 1, "{run}");
    assert_eq!(run["summary"]["maker_fills"], 0);
    assert_eq!(run["summary"]["turnover_notional"], "1000.2");
    assert_eq!(run["summary"]["pending_unsubmitted_commands"], 0);
}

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
        root.join("alpha").to_str().unwrap(),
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
