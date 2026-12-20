use super::market_fixture::{opt, setup, write_stream};
use super::*;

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
    let strategy = root.join("startup.ts");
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
        fs::write(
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

#[test]
fn all_owned_cancel_follows_the_resting_market_when_the_primary_goes_quiet() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let btc = write_stream(root, "trades", &[60000], &[]);
    let eth = write_stream(root, "quotes", &[60000, 60200, 60400, 60600, 60800], &[]);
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
    let strategy = root.join("alpha.ts");
    fs::write(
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
            root.join("alpha.ts").to_str().unwrap(),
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
                root.join("alpha.ts").to_str().unwrap(),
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
fn paper_manual_trigger_reaches_the_account_order_subscription() {
    use nautilus_common::msgbus;
    use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
    use nautilus_model::{
        enums::OrderSide,
        events::{OrderEventAny, OrderTriggered},
        identifiers::{AccountId, InstrumentId, TraderId},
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
            let cid = report.client_order_id.unwrap();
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
                Some(report.venue_order_id),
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
