use super::*;
use rust_decimal::Decimal;

const H: i64 = 3_600_000;
const T: i64 = H + 6;

fn write_json(path: &Path, value: &Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap();
    fs::write(path, &bytes).unwrap();
    format!("{:x}", Sha256::digest(bytes))
}

// Synthetic event receipts. Prices intentionally differ from every tradable quote.
fn fixture(root: &Path, times: &[i64], to: i64, periods: &[(i64, &str, &str)]) {
    let mut instruments = vec![];
    for coin in ["BTC", "ETH"] {
        let btc = coin == "BTC";
        let (bid, ask) = if btc {
            ("49999", "50001")
        } else {
            ("2999", "3001")
        };
        let book = format!("{coin}.parquet");
        let file = root.join(&book);
        write_l2_parquet(
            &file,
            &times.iter().map(|&t| (t, bid, ask)).collect::<Vec<_>>(),
        );
        let from = H - 3000;
        let id = format!("{coin}-USD-PERP.HYPERLIQUID");
        let mut shards = vec![
            json!({"source":"l2_book","time_unit":"ms","from":from,"to":to,
            "path":book,"sha256":format!("{:x}",Sha256::digest(fs::read(file).unwrap()))}),
        ];
        let mut rates = vec![];
        let mut prices = vec![];
        for &(t, a, b) in periods {
            rates.push(json!({"coin":coin,"time":t,"fundingRate":if btc {a}else{b},"premium":"0"}));
            let receipt = format!("{coin}-{t}.json");
            let hash = write_json(
                &root.join(&receipt),
                &json!({
                    "instrument":id,"block":t+1000,"event_ns":t*1_000_000+505249,
                    "settlement_oracle_price":if btc {"51000"}else{"3100"},"currency":"USD"
                }),
            );
            prices.push(json!({"period_ms":t/H*H,"event_ms":t,"visible_ms":t+100,
                "rate_visible_ms":t+200,"basis":"settlement_event",
                "source":format!("https://synthetic.invalid/{receipt}"),"path":receipt,"sha256":hash}));
        }
        for (source, rows) in [("funding", rates), ("settlement_oracle", prices)] {
            if rows.is_empty() {
                continue;
            }
            let path = format!("{coin}-{source}.json");
            let hash = write_json(&root.join(&path), &json!(rows));
            shards.push(json!({"source":source,"time_unit":"ms","from":from,"to":to,
                "path":path,"sha256":hash}));
        }
        instruments.push(json!({"instrument_id":id,"aliases":[coin],"shards":shards,
            "specs":[{"version":1,"from":from,"to":to,"szDecimals":if btc{5}else{4}}]}));
    }
    write_json(
        &root.join("catalog.json"),
        &json!({"version":1,"instruments":instruments}),
    );
    write_json(
        &root.join("run.json"),
        &json!({"version":1,"data_dir":".","strategy":"pair",
        "symbols":["ETH","BTC"],"from":H-2000,"to":to,"warmup_ms":1000}),
    );
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        SOURCE.replace(
            r#"side:"BUY""#,
            r#"side:q.instrument_id.startsWith("BTC")?"BUY":"SELL""#,
        ),
    )
    .unwrap();
}

fn run(root: &Path, chunk: &str) -> Value {
    run_headless_backtest_json(&[
        "--manifest",
        root.join("run.json").to_str().unwrap(),
        "--chunk-frames",
        chunk,
        "--return-bucket-ms",
        "3600000",
    ])
}

fn amount(v: &Value) -> Decimal {
    v.as_str()
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn held_pair_cannot_skip_a_missing_hour() {
    let tmp = tempfile::tempdir().unwrap();
    fixture(tmp.path(), &[H - 2000, H - 1000, T + 1], T + 10, &[]);
    let result = backtest_command()
        .args(["run", "--manifest"])
        .arg(tmp.path().join("run.json"))
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        !result.status.success(),
        "missing hourly evidence succeeded: {}",
        String::from_utf8_lossy(&result.stdout)
    );
    assert!(velo_command::test_project::bt_error(&result).contains("funding"));
}

fn strategy_logs(report: &Value) -> Vec<&str> {
    report["strategies"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| s["recent_logs"].as_array().unwrap())
        .filter_map(Value::as_str)
        .collect()
}

#[test]
fn funding_before_first_tick_keeps_the_first_two_hour_close_at_utc_midnight_origin() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fixture(
        root,
        &[T + 50, T + 250],
        2 * H + 1,
        &[(T, "0.001", "0.002")],
    );
    revise(&root.join("run.json"), |v| {
        v["bars"] = json!(["2h:mid"]);
        v["warmup_ms"] = json!(0);
        v["symbols"] = json!(["BTC"]);
    });
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        export default {
            on_quote(ctx,q) { ctx.log("quote/" + q.ts_event); },
            on_mark_funding(ctx,e) {
                ctx.log([e.ts_event, e.mark_price, e.funding_rate].join("/"));
            },
            on_bar(ctx,b) { ctx.log(["bar", b.ts_event, b.close].join("/")); }
        };
    "#,
    )
    .unwrap();
    for chunk in ["1", "128"] {
        let report = run(root, chunk);
        assert_eq!(
            strategy_logs(&report),
            [
                "quote/3600056",
                "3600106/51000/0",
                "3600206/51000/0.001",
                "quote/3600256",
                "bar/7200000/50000",
            ],
            "chunk {chunk}"
        );
        assert_eq!(report["strategies"][0]["bars_processed"], 1);
        assert_eq!(report["summary"]["funding_cashflow"], "0");
    }
}

#[test]
fn settlement_precedes_independently_visible_mark_and_rate() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fixture(
        root,
        &[
            H - 2000,
            H - 1000,
            T,
            T + 50,
            T + 100,
            T + 150,
            T + 200,
            T + 201,
        ],
        T + 250,
        &[(T, "0.001", "0.002")],
    );
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        let sent = false, count = 0;
        export default {
            on_quote(ctx,q) {
                if (!q.instrument_id.startsWith("BTC")) return;
                if (!sent) {
                    sent = true;
                    ctx.trade.market({side:"BUY",amount:"0.01"});
                }
                if (q.ts_event >= 3600006) ctx.log([q.ts_event, count].join("/"));
            },
            on_mark_funding(ctx, e) {
                if (!e.instrument_id.startsWith("BTC")) return;
                count++;
                ctx.log([e.ts_event, e.mark_price, e.funding_rate, e.next_funding_ts_ms].join("/"));
            }
        };
    "#,
    )
    .unwrap();
    let report = run(root, "1");
    assert_eq!(
        strategy_logs(&report),
        [
            "3600006/0",
            "3600056/0",
            "3600106/51000/0/0",
            "3600106/1",
            "3600156/1",
            "3600206/51000/0.001/7200006",
            "3600206/2",
            "3600207/2",
        ],
        "{report}"
    );
    let flows: Vec<_> = report["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "Funding")
        .collect();
    assert_eq!(flows.len(), 1);
    assert_eq!(flows[0]["time_ns"], T * 1_000_000);
    assert_eq!(amount(&flows[0]["cashflow"]), Decimal::new(-51, 2));
    assert_eq!(
        amount(&report["summary"]["funding_cashflow"]),
        Decimal::new(-51, 2)
    );
}

#[test]
fn visible_mark_cancels_before_the_first_later_book() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fixture(
        root,
        &[T, T + 150, T + 250],
        T + 300,
        &[(T, "0.001", "0.002")],
    );
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        export default {
            on_quote(ctx,q) {
                if (!q.instrument_id.startsWith("BTC")) return;
                if (q.ts_event === 3600006) ctx.trade.market({side:"BUY",amount:"0.01"});
                ctx.log("quote/" + q.ts_event);
            },
            on_mark_funding(ctx,e) {
                if (!e.instrument_id.startsWith("BTC")) return;
                ctx.log([e.ts_event, ctx.query.positions("BTC").length,
                    ctx.query.balance().balances[0].total, e.funding_rate].join("/"));
                ctx.trade.cancelAll({all_owned:true});
            }
        };
    "#,
    )
    .unwrap();
    for chunk in ["1", "128"] {
        let report = run(root, chunk);
        assert_eq!(
            strategy_logs(&report),
            [
                "quote/3600006",
                "3600106/0/10000.00000000 USDC/0",
                "quote/3600156",
                "3600206/0/10000.00000000 USDC/0.001",
                "quote/3600256",
            ]
        );
        assert_eq!(report["summary"]["fill_count"], 0);
        assert_eq!(report["summary"]["funding_cashflow"], "0");
    }
    // The same buffered order must actually fill on that L2 frame without the cancellation.
    let path = root.join("pair");
    let control = fs::read_to_string(path.join("src/index.ts"))
        .unwrap()
        .replace("ctx.trade.cancelAll({all_owned:true});", "");
    velo_command::test_project::write_test_strategy_project(path, control).unwrap();
    let report = run(root, "1");
    assert_eq!(report["summary"]["fill_count"], 1);
    assert!(
        strategy_logs(&report)
            .iter()
            .any(|line| line.starts_with("3600206/1/"))
    );
}

#[test]
fn marks_in_an_idle_gap_observe_only_their_own_settlement_before_bars_and_eof() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fixture(
        root,
        &[H - 2000, H - 1000, H + 1],
        T + H + 300,
        &[(T, "0.001", "0.002"), (T + H, "0.002", "0.001")],
    );
    revise_btc(root, "settlement_oracle", |v| {
        v[0]["rate_visible_ms"] = json!(T + H + 200);
    });
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        export default {
            on_quote(ctx,q) {
                if (q.instrument_id.startsWith("BTC") && q.ts_event === 3598000)
                    ctx.trade.market({side:"BUY",amount:"0.01"});
            },
            on_mark_funding(ctx,e) {
                if (!e.instrument_id.startsWith("BTC")) return;
                ctx.log([e.ts_event, ctx.query.positions("BTC").length,
                    ctx.query.balance().balances[0].total, e.funding_rate].join("/"));
                ctx.trade.cancelAll({all_owned:true});
            },
            on_bar(ctx,b) {
                if (Number(b.close) > 10000 && b.ts_event === 3660000)
                    ctx.log("bar/" + b.ts_event);
            }
        };
    "#,
    )
    .unwrap();
    revise(&root.join("run.json"), |v| v["bars"] = json!(["1m:mid"]));
    let report = run(root, "128");
    let logs = strategy_logs(&report);
    assert_eq!(
        logs,
        [
            "3600106/1/9999.23999500 USDC/0",
            "bar/3660000",
            "7200106/1/9998.21999500 USDC/0",
            "7200206/1/9998.21999500 USDC/0.001",
            "7200206/1/9998.21999500 USDC/0.002",
        ]
    );
    assert_eq!(report["summary"]["funding_cashflow"], "-1.53");
    assert_eq!(
        report["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["event"] == "Funding")
            .count(),
        2
    );
}

#[test]
fn a_delayed_notice_belongs_to_its_visible_window_only() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let boundary = T + H + 100;
    fixture(
        root,
        &[H - 2000, H - 1000, boundary, boundary + 1],
        boundary + 300,
        &[(T, "0.001", "0.002"), (T + H, "0", "0")],
    );
    revise_btc(root, "settlement_oracle", |v| {
        v[0]["visible_ms"] = json!(boundary);
        v[0]["rate_visible_ms"] = json!(boundary + 150);
        v[1]["visible_ms"] = json!(boundary + 300);
        v[1]["rate_visible_ms"] = json!(boundary + 300);
    });
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        export default {
            on_quote(ctx,q) {
                if (q.instrument_id.startsWith("BTC") && q.ts_event === 3598000)
                    ctx.trade.market({side:"BUY",amount:"0.01"});
            },
            on_mark_funding(ctx,e) {
                if (e.instrument_id.startsWith("BTC"))
                    ctx.log([e.ts_event, e.mark_price, e.funding_rate].join("/"));
            }
        };
    "#,
    )
    .unwrap();
    let manifest = root.join("run.json");
    revise(&manifest, |v| v["to"] = json!(boundary));
    let first = run(root, "1");
    assert!(strategy_logs(&first).is_empty());
    assert_eq!(first["summary"]["funding_cashflow"], "-0.51");
    revise(&manifest, |v| {
        v["from"] = json!(boundary);
        v["to"] = json!(boundary + 300);
    });
    let second = run(root, "128");
    assert_eq!(
        strategy_logs(&second),
        ["7200106/51000/0", "7200256/51000/0.001"]
    );
    assert_eq!(second["summary"]["funding_cashflow"], "0");
    assert!(
        second["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["event"] != "Funding")
    );
    // Keep the required L2 data in pre-roll. Only the rate is in the active slice.
    // A mark visible before this slice must not be seeded into its callback.
    revise(&manifest, |v| {
        v["from"] = json!(boundary + 150);
        v["warmup_ms"] = json!(150);
    });
    let tail = run(root, "1");
    assert_eq!(strategy_logs(&tail), ["7200256/0/0.001"]);
    assert_eq!(tail["summary"]["funding_cashflow"], "0");
}

#[test]
fn gap_drains_rate_before_later_mark_and_excludes_window_end() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fixture(
        root,
        &[H - 2000, T + 1, T + 240],
        T + 250,
        &[(T, "0.001", "0.002")],
    );
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        export default {
            on_mark_funding(ctx, e) {
                if (e.instrument_id.startsWith("BTC"))
                    ctx.log([e.ts_event, e.mark_price, e.funding_rate].join("/"));
            }
        };
        "#,
    )
    .unwrap();
    for (mark, expected) in [
        (T + 100, vec!["3600106/51000/0.001"]),
        (T + 200, vec!["3600106/0/0.001", "3600206/51000/0.001"]),
        (T + 250, vec!["3600106/0/0.001"]),
    ] {
        revise_btc(root, "settlement_oracle", |v| {
            v[0]["rate_visible_ms"] = json!(T + 100);
            v[0]["visible_ms"] = json!(mark);
        });
        let report = run(root, "128");
        assert_eq!(strategy_logs(&report), expected, "{report}");
    }
}

#[test]
fn btc_long_eth_short_share_one_net_account() {
    let tmp = tempfile::tempdir().unwrap();
    fixture(
        tmp.path(),
        &[H - 2500, H - 2000, H - 1000, T, T + 1],
        T + 10,
        &[(T, "0.001", "0.002")],
    );
    let a = run(tmp.path(), "1");
    let b = run(tmp.path(), "128");
    for key in ["summary", "ledger", "attribution", "return_stats"] {
        assert_eq!(a[key], b[key], "{key}");
    }
    let s = &a["summary"];
    assert_eq!(s["fill_count"], 2, "{a}");
    // .01*(50001+2999)*.0005=.265 commission, -.51+.062 funding, -.04 spread.
    assert_eq!(amount(&s["total_fees"]), Decimal::new(265, 3), "{a}");
    assert_eq!(amount(&s["funding_cashflow"]), Decimal::new(-448, 3), "{a}");
    assert_eq!(amount(&s["final_balance"]), Decimal::new(9999287, 3), "{a}");
    assert_eq!(amount(&s["final_equity"]), Decimal::new(9999247, 3), "{a}");
    assert_eq!(amount(&s["max_drawdown"]), Decimal::new(753, 3), "{a}");
    let stats = &a["return_stats"];
    let first = -0.305_f64 / 10_000.;
    let second = -0.448_f64 / 9_999.695;
    let mean = (first + second) / 2.;
    let sd = (first - second).abs() / 2_f64.sqrt();
    assert_eq!(stats["sample_count"], 2);
    assert_eq!(stats["peak_drawdown_pct"], "0.00753");
    assert!((stats["mean_return"].as_f64().unwrap() - mean).abs() < 1e-14);
    assert!((stats["std_dev"].as_f64().unwrap() - sd).abs() < 1e-14);
    assert!((stats["sharpe"].as_f64().unwrap() - mean / sd * 8760_f64.sqrt()).abs() < 1e-7);
    let flows: Vec<_> = a["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "Funding")
        .collect();
    assert_eq!(flows.len(), 2);
    assert_eq!(flows[0]["time_ns"], T * 1_000_000);
    assert_eq!(amount(&flows[0]["cashflow"]), Decimal::new(-51, 2));
    assert_eq!(amount(&flows[1]["cashflow"]), Decimal::new(62, 3));
    let view = &a["attribution"];
    assert_eq!(view["account_residual"], "0");
    for (event, fee) in flows.iter().zip(["0.250005", "0.014995"]) {
        let id = event["instrument"].as_str().unwrap();
        let key = event["binding_id"].as_str().unwrap();
        let costs = &view["by_instrument"][id];
        assert_eq!(costs, &view["by_binding"][key][id]);
        assert_eq!(costs["fees"], fee);
        assert_eq!(costs["funding_cashflow"], event["cashflow"]);
    }
}

fn read(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn revise(path: &Path, change: impl FnOnce(&mut Value)) -> String {
    let mut v = read(path);
    change(&mut v);
    write_json(path, &v)
}

fn revise_btc(root: &Path, source: &str, change: impl FnOnce(&mut Value)) {
    let hash = revise(&root.join(format!("BTC-{source}.json")), change);
    revise(&root.join("catalog.json"), |v| {
        let shards = v["instruments"][0]["shards"].as_array_mut().unwrap();
        shards.iter_mut().find(|s| s["source"] == source).unwrap()["sha256"] = json!(hash);
    });
}

fn revise_btc_receipt(root: &Path, at: i64, change: impl FnOnce(&mut Value)) {
    let hash = revise(&root.join(format!("BTC-{at}.json")), change);
    revise_btc(root, "settlement_oracle", |rows| {
        let row = rows
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|r| r["event_ms"] == at)
            .unwrap();
        row["sha256"] = json!(hash);
    });
}

#[test]
fn independent_mark_changes_the_callback_but_not_the_single_oracle_debit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fixture(
        root,
        &[H - 2000, H - 1000, T, T + 1],
        T + 10,
        &[(T, "0.001", "0")],
    );
    revise(&root.join("run.json"), |v| v["symbols"] = json!(["BTC"]));
    revise_btc(root, "settlement_oracle", |v| {
        v[0]["visible_ms"] = json!(T);
        v[0]["rate_visible_ms"] = json!(T);
    });
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        export default {
            on_quote(ctx, q) {
                if (q.ts_event === 3598000) ctx.trade.market({side:"BUY", amount:"0.01"});
            },
            on_mark_funding(ctx, e) {
                ctx.log([e.ts_event, e.mark_price, e.index_price, e.funding_rate,
                         ctx.query.balance().balances[0].total].join("/"));
            }
        };
    "#,
    )
    .unwrap();
    // V1 has neither a mark column in the index nor a mark field in the receipt.
    let legacy = run(root, "1");
    assert_eq!(legacy["manifest"]["mark_price_source"], "oracle_fallback");
    assert_eq!(
        strategy_logs(&legacy),
        ["3600006/51000/51000/0.001/9999.23999500 USDC"]
    );
    revise_btc_receipt(root, T, |v| v["mark_price"] = json!("52000.0"));
    let independent = run(root, "128");
    assert_eq!(independent["manifest"]["mark_price_source"], "independent");
    assert_eq!(
        strategy_logs(&independent),
        ["3600006/52000/51000/0.001/9999.23999500 USDC"]
    );
    for key in ["summary", "attribution", "return_stats"] {
        assert_eq!(legacy[key], independent[key], "{key}");
    }
    for (report, mark) in [(&legacy, None), (&independent, Some(json!("52000.0")))] {
        let mut flows = report["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["event"] == "Funding");
        let flow = flows.next().unwrap();
        assert!(flows.next().is_none());
        assert_eq!(flow["time_ns"], T * 1_000_000);
        assert_eq!(flow["signed_base_qty"], "0.01");
        assert_eq!(flow["settlement"]["oracle_price"], "51000");
        assert_eq!(flow["cashflow"], "-0.51");
        assert_eq!(report["summary"]["funding_cashflow"], "-0.51");
        let receipt = &flow["settlement"]["evidence"]["oracle"]["receipt"];
        assert_eq!(receipt.get("mark_price"), mark.as_ref());
    }
}

#[test]
fn flat_windows_report_mixed_marks_and_refresh_both_prices_before_the_rate() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fixture(
        root,
        &[H - 2000, T + 1, T + H + 250],
        T + H + 300,
        &[(T, "0.001", "0"), (T + H, "0.002", "0")],
    );
    revise(&root.join("run.json"), |v| v["symbols"] = json!(["BTC"]));
    revise_btc_receipt(root, T, |v| v["mark_price"] = json!("52000"));
    revise_btc_receipt(root, T + H, |v| {
        v["settlement_oracle_price"] = json!("49000")
    });
    velo_command::test_project::write_test_strategy_project(
        root.join("pair"),
        r#"
        export default {
            params: { qty: {type:"decimal", default:"0.01", min:"0.001", max:"0.05"} },
            on_mark_funding(ctx, e) {
                ctx.log([e.ts_event, e.mark_price, e.index_price, e.funding_rate].join("/"));
            }
        };
    "#,
    )
    .unwrap();
    let report = run(root, "1");
    assert_eq!(
        strategy_logs(&report),
        [
            "3600106/52000/51000/0",
            "3600206/52000/51000/0.001",
            "7200106/49000/49000/0.001",
            "7200206/49000/49000/0.002"
        ]
    );
    assert_eq!(report["manifest"]["mark_price_source"], "mixed");
    assert_eq!(report["ledger"], json!([]));
    let output = opt(root, "1", &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let trials: Value = velo_command::test_project::bt_report(&output);
    assert_eq!(trials["completed_trials"], 2);
    for trial in trials["trials"].as_array().unwrap() {
        assert_eq!(trial["train"]["manifest"]["mark_price_source"], "mixed");
        assert_eq!(trial["train"]["ledger"], json!([]));
    }

    // The first period's delayed prices and the second period's rate
    // are separate observations even when they arrive at the same time.
    revise_btc(root, "settlement_oracle", |rows| {
        rows[0]["visible_ms"] = json!(T + H + 100);
        rows[1]["rate_visible_ms"] = json!(T + H + 100);
        rows[1]["visible_ms"] = json!(T + H + 200);
    });
    assert_eq!(
        strategy_logs(&run(root, "128")),
        [
            "3600206/0/0/0.001",
            "7200106/52000/51000/0.001",
            "7200106/52000/51000/0.002",
            "7200206/49000/49000/0.002"
        ]
    );
}

fn reject(root: &Path, expected: &str) {
    let out = backtest_command()
        .args(["run", "--manifest"])
        .arg(root.join("run.json"))
        .arg("--json")
        .output()
        .unwrap();
    let err = velo_command::test_project::bt_error(&out);
    assert!(
        !out.status.success() && err.contains(expected),
        "expected {expected}, got {err}"
    );
}

#[test]
fn joins_by_evidence_not_proximity_or_row_order() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let reset = || {
        fixture(
            dir,
            &[H - 2000, H - 1000, T + 10],
            T + 100,
            &[(T, "0.001", "0.002")],
        )
    };
    for (source, expected) in [
        ("funding", "fundingHistory rate"),
        ("settlement_oracle", "funding settlement oracle"),
    ] {
        reset();
        revise_btc(dir, source, |v| *v = json!([]));
        reject(dir, expected);
        reset();
        revise_btc(dir, source, |v| *v = json!([v[0], v[0]]));
        assert_eq!(run(dir, "2")["summary"]["funding_cashflow"], "-0.448");
        revise_btc(dir, source, |v| {
            if source == "funding" {
                v[1]["fundingRate"] = json!("0");
            } else {
                v[1]["visible_ms"] = json!(T + 123);
            }
        });
        reject(dir, "conflicting funding");
    }
    for (key, value, error) in [
        ("time", json!(T + 1), "event mismatch"),
        ("time", json!(T * 1000), "ms timestamp mismatch"),
        ("coin", json!("ETH"), "coin or ms"),
        ("fundingRate", json!("NaN"), "invalid hourly funding"),
    ] {
        reset();
        revise_btc(dir, "funding", |v| v[0][key] = value);
        reject(dir, error);
    }
    for (key, value, error) in [
        (
            "basis",
            json!("SetGlobalAction"),
            "settlement event provenance",
        ),
        (
            "basis",
            json!("nearest_snapshot"),
            "settlement event provenance",
        ),
        ("period_ms", json!(T), "settlement period"),
        ("visible_ms", json!(T - 1), "visibility"),
        ("rate_visible_ms", json!(T - 1), "visibility"),
        ("sha256", json!("0".repeat(64)), "hash mismatch"),
        ("path", json!("../BTC.json"), "invalid funding path"),
    ] {
        reset();
        revise_btc(dir, "settlement_oracle", |v| v[0][key] = value);
        reject(dir, error);
    }
    for (key, value, error) in [
        ("event_ns", json!(T * 1000), "receipt identity"),
        ("block", json!(0), "receipt identity"),
        ("currency", json!("BTC"), "receipt identity"),
        ("settlement_oracle_price", json!("0"), "precision"),
        ("settlement_oracle_price", json!("50123.1"), "precision"),
        ("mark_price", json!("0"), "invalid funding mark"),
        ("mark_price", json!("-1"), "invalid funding mark"),
        ("mark_price", json!("NaN"), "invalid funding mark"),
        ("mark_price", json!("50123.1"), "invalid funding mark"),
        ("mark_price", json!(51000), "invalid funding receipt"),
        ("mark_px", json!("51000"), "invalid funding receipt"),
    ] {
        reset();
        let hash = revise(&dir.join(format!("BTC-{T}.json")), |v| v[key] = value);
        revise_btc(dir, "settlement_oracle", |v| v[0]["sha256"] = json!(hash));
        reject(dir, error);
    }
}

#[test]
fn no_market_between_two_settlements_and_cash_only_eof() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    // A loss, then a larger recovery. Sampling only the end loses the trough.
    fixture(
        dir,
        &[H - 2000, H - 1000],
        2 * H + 15,
        &[(T + H, "-0.002", "-0.001"), (T, "0.001", "0")],
    );
    revise_btc(dir, "funding", |v| v.as_array_mut().unwrap().reverse());
    let result = run(dir, "1");
    let s = &result["summary"];
    assert_eq!(s["frames"], 4);
    assert_eq!(result["return_stats"]["sample_count"], 3, "{result}");
    assert_eq!(s["max_drawdown"], "0.815");
    assert_eq!(s["funding_cashflow"], "0.479");
    assert_eq!(amount(&s["final_balance"]), Decimal::new(10000214, 3));
    assert_eq!(amount(&s["final_equity"]), Decimal::new(10000174, 3));
    let flows: Vec<_> = result["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "Funding")
        .collect();
    assert_eq!(flows.len(), 4);
    assert_eq!(flows[1]["cashflow"], "0");
    assert!(
        flows
            .iter()
            .all(|e| e["binding_id"].is_string() && e["account_residual"] == "0")
    );
    assert_eq!(flows[3]["time_ns"], (T + H) * 1_000_000);
    let manifest = dir.join("run.json");
    revise(&manifest, |v| v["to"] = json!(T + H));
    let first = run(dir, "4");
    assert_eq!(first["summary"]["funding_cashflow"], "-0.51");
    assert_eq!(first["return_stats"]["sample_count"], 2);
    assert_eq!(
        amount(&s["final_available_balance"])
            - amount(&first["summary"]["final_available_balance"]),
        Decimal::new(989, 3)
    );
    revise(&manifest, |v| v["to"] = json!(T));
    let before = run(dir, "4");
    assert_eq!(before["summary"]["funding_cashflow"], "0");
    assert_eq!(before["return_stats"]["sample_count"], 1);
}

#[test]
fn settlement_precedes_same_time_open_and_close_and_skips_warmup() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let periods = [(T, "0.001", "0.002")];
    fixture(dir, &[H - 2000, T, T + 10], T + 100, &periods);
    let opened = run(dir, "1");
    assert_eq!(opened["summary"]["fill_count"], 2);
    assert_eq!(opened["summary"]["funding_cashflow"], "0");
    fixture(dir, &[H - 2000, H - 1000, T, T + 10], T + 100, &periods);
    velo_command::test_project::write_test_strategy_project(
        dir.join("pair"),
        r#"
let n=0;
export default {on_quote(ctx,q){
    ++n;
    if(n>2)return;
    const buy=q.instrument_id.startsWith("BTC")===(n===1);
    void ctx.trade.market({side:buy?"BUY":"SELL", amount:"0.01"});
}};
"#,
    )
    .unwrap();
    let closed = run(dir, "1");
    assert_eq!(closed["summary"]["fill_count"], 4, "{closed}");
    assert_eq!(closed["summary"]["funding_cashflow"], "-0.448");
    assert_eq!(closed["summary"]["total_fees"], "0.53");
    assert_eq!(
        amount(&closed["summary"]["final_balance"]),
        Decimal::new(9998982, 3)
    );
    let at_t: Vec<_> = closed["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["time_ns"] == T * 1_000_000)
        .collect();
    assert_eq!(at_t[0]["event"], "Funding");
    assert_eq!(at_t[1]["event"], "Funding");
    assert_eq!(at_t.iter().filter(|e| e.get("fill").is_some()).count(), 2);
    revise(&dir.join("run.json"), |v| {
        v["from"] = json!(T);
        v["warmup_ms"] = json!(2500);
    });
    let warm = run(dir, "1");
    assert_eq!(warm["summary"]["fill_count"], 2);
    assert_eq!(warm["summary"]["funding_cashflow"], "0");
    assert_eq!(warm["return_stats"]["sample_count"], 1);
}

fn opt(dir: &Path, jobs: &str, extra: &[&str]) -> Output {
    background_command(velo_cli_bin())
        .args(["strat", "bt", "opt", "--manifest"])
        .arg(dir.join("run.json"))
        .args(["--jobs", jobs, "--param", "qty=0.01,0.02", "--json"])
        .args(extra)
        .output()
        .unwrap()
}

fn parquet_command(dir: &Path, from: i64, to: i64, optimize: bool) -> Command {
    let mut cmd = if optimize {
        let mut opt = background_command(velo_cli_bin());
        opt.args([
            "strat",
            "bt",
            "opt",
            "--param",
            "qty=0.01,0.02",
            "--jobs",
            "2",
        ]);
        opt
    } else {
        let mut runner = backtest_command();
        runner.arg("run");
        runner
    };
    cmd.arg("--parquet")
        .arg(dir.join("BTC.parquet"))
        .arg("--strategy")
        .arg(dir.join("pair"))
        .arg("--from")
        .arg(from.to_string())
        .arg("--to")
        .arg(to.to_string())
        .args(["--return-bucket-ms", "3600000", "--json"]);
    cmd
}

#[test]
fn present_invalid_marks_fail_before_ranking_in_all_four_entry_points() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (from, to) = (H - 2000, T + 300);
    fixture(dir, &[from, H - 1000, T, T + 250], to, &[(T, "0.001", "0")]);
    revise(&dir.join("run.json"), |v| v["symbols"] = json!(["BTC"]));
    for (mark, expected) in [
        (Value::Null, "invalid funding receipt"),
        (json!("5__2_0_0_0_"), "invalid funding mark"),
    ] {
        revise_btc_receipt(dir, T, |v| v["mark_price"] = mark);
        for single in [false, true] {
            for optimize in [false, true] {
                let out = if single {
                    parquet_command(dir, from, to, optimize)
                        .arg("--funding-catalog")
                        .arg(dir)
                        .args(["--bars", "1m:mid"])
                        .output()
                        .unwrap()
                } else if optimize {
                    opt(dir, "1", &[])
                } else {
                    backtest_command()
                        .args(["run", "--manifest"])
                        .arg(dir.join("run.json"))
                        .arg("--json")
                        .output()
                        .unwrap()
                };
                let err = velo_command::test_project::bt_error(&out);
                assert!(
                    !out.status.success() && err.contains(expected),
                    "single={single} opt={optimize}: {err}"
                );
                if optimize
                    && velo_command::test_project::bt_envelope(&out)
                        .get("data")
                        .is_some()
                {
                    let report: Value = velo_command::test_project::bt_report(&out);
                    assert_eq!(report["completed_trials"], 0);
                    assert_eq!(report["top_trials"], json!([]));
                }
            }
        }
    }
}

#[test]
fn single_file_with_bars_reports_explicit_seed_and_independent_equal_mark() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (from, to) = (H - 2000, T + 300);
    fixture(dir, &[from, H - 1000, T, T + 250], to, &[(T, "0.001", "0")]);
    revise_btc_receipt(dir, T, |v| v["mark_price"] = json!("51000.00"));
    for seed in [0, 42] {
        for optimize in [false, true] {
            let out = parquet_command(dir, from, to, optimize)
                .arg("--funding-catalog")
                .arg(dir)
                .args(["--bars", "1m:mid", "--seed", &seed.to_string()])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            let report: Value = velo_command::test_project::bt_report(&out);
            let check = |manifest: &Value| {
                assert_eq!(manifest["seed"], seed);
                assert_eq!(manifest["mark_price_source"], "independent");
            };
            if optimize {
                assert_eq!(report["completed_trials"], 2);
                for trial in report["trials"].as_array().unwrap() {
                    check(&trial["train"]["manifest"]);
                }
            } else {
                check(&report["manifest"]);
                check(&report["summary"]["funding_catalog"]["manifest"]);
                assert_eq!(report["summary"]["funding_cashflow"], "-0.51");
            }
        }
    }
}

#[test]
fn parquet_funding_is_explicit_and_matches_the_same_market_in_the_catalog() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (from, to) = (H + 1, T + 1);
    fixture(dir, &[from, H + 2], to, &[(T, "0.001", "0.002")]);
    revise(&dir.join("run.json"), |v| {
        v["symbols"] = json!(["BTC"]);
        v["from"] = json!(from);
        v["warmup_ms"] = json!(0);
    });
    let reference = run(dir, "1");
    let command = |optimize| parquet_command(dir, from, to, optimize);
    for optimize in [false, true] {
        // A neighboring catalog must never be discovered implicitly.
        let out = command(optimize).output().unwrap();
        assert!(!out.status.success());
        let rejected: Value = velo_command::test_project::bt_report(&out);
        if optimize {
            assert_eq!(rejected["completed_trials"], 0);
            assert_eq!(rejected["top_trials"], json!([]));
        } else {
            assert!(
                velo_command::test_project::bt_error(&out).contains("missing funding event time")
            );
            assert_eq!(rejected["summary"]["fill_count"], 1);
        }
        let out = command(optimize)
            .arg("--funding-catalog")
            .arg(dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let mut report: Value = velo_command::test_project::bt_report(&out);
        let window = if optimize {
            assert_eq!(report["completed_trials"], 2);
            assert_eq!(report["trials"][0]["params"]["qty"], "0.01");
            assert_eq!(report["trials"][0]["train"]["funding_cashflow"], "-0.51");
            report["trials"][0]["train"].take()
        } else {
            assert_eq!(report["summary"]["funding_cashflow"], "-0.51");
            let audit = report["summary"]
                .as_object_mut()
                .unwrap()
                .remove("funding_catalog")
                .unwrap();
            assert_eq!(report["summary"], reference["summary"]);
            assert_eq!(report["return_stats"], reference["return_stats"]);
            audit
        };
        assert_eq!(
            window["manifest"]["funding_catalog_sha256"],
            reference["manifest"]["catalog_sha256"]
        );
        assert_eq!(window["manifest"]["instrument"], "BTC-USD-PERP.HYPERLIQUID");
        assert_eq!(window["manifest"]["seed"], 0);
        assert_eq!(window["manifest"]["mark_price_source"], "oracle_fallback");
        let flows = |v: &Value| {
            v["ledger"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| e["event"] == "Funding")
                .map(|e| e["settlement"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(flows(&window), flows(&reference));
    }
    fs::write(dir.join(format!("BTC-{T}.json")), b"{}").unwrap();
    let bad = command(false)
        .arg("--funding-catalog")
        .arg(dir)
        .output()
        .unwrap();
    assert!(!bad.status.success());
    assert!(velo_command::test_project::bt_error(&bad).contains("hash mismatch"));
}

#[test]
fn parquet_funding_catalog_cannot_select_the_input_mode() {
    let temp = tempfile::tempdir().unwrap();
    dataset(temp.path(), &["BTC"]);
    for optimize in [false, true] {
        let command = || {
            if optimize {
                let mut cmd = background_command(velo_cli_bin());
                cmd.args(["strat", "bt", "opt", "--param", "qty=0.01"]);
                cmd
            } else {
                let mut cmd = backtest_command();
                cmd.arg("run");
                cmd
            }
        };
        let help = command().arg("--help").output().unwrap();
        assert!(help.status.success());
        assert!(String::from_utf8_lossy(&help.stdout).contains("--funding-catalog"));
        for args in [
            &[][..],
            &["--parquet", "BTC.parquet", "--manifest", "run.json"],
            &["--parquet", "BTC.parquet", "--data-dir", "."],
        ] {
            let mut cmd = command();
            if !args.contains(&"--manifest") {
                cmd.args(["--strategy", "alpha"]);
            }
            let out = cmd
                .current_dir(temp.path())
                .args(["--funding-catalog", "."])
                .args(args)
                .output()
                .unwrap();
            let error = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success()
                    && error.contains("--funding-catalog")
                    && error.contains("--parquet"),
                "{error}"
            );
        }
    }
}

#[test]
fn parquet_opt_checks_only_the_selected_holdout_receipt() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let times: Vec<_> = (1..=4).flat_map(|i| [i * H - 2000, i * H - 1000]).collect();
    let to = 5 * H - 2000;
    fixture(
        dir,
        &times,
        to,
        &[
            (T, "0", "0"),
            (T + H, "-0.002", "0"),
            (T + 2 * H, "0.002", "0"),
            (T + 3 * H, "0", "0"),
        ],
    );
    for invalid in [false, true] {
        if invalid {
            fs::write(dir.join(format!("BTC-{}.json", T + 2 * H)), b"{}").unwrap();
        }
        let out = parquet_command(dir, times[0], to, true)
            .arg("--funding-catalog")
            .arg(dir)
            .args(["--top", "1", "--split", "25/25/50"])
            .output()
            .unwrap();
        assert_eq!(
            out.status.success(),
            !invalid,
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let report: Value = velo_command::test_project::bt_report(&out);
        assert_eq!(report["completed_trials"], 2);
        let winner = &report["trials"][0];
        assert_eq!(winner["params"]["qty"], "0.02");
        assert_eq!(winner["train"]["funding_cashflow"], "0");
        assert_eq!(winner["validate"]["funding_cashflow"], "2.04");
        assert!(report["trials"][1]["holdout"].is_null());
        if invalid {
            assert_eq!(report["holdout_failed_trials"], 1);
        } else {
            assert_eq!(report["holdout_completed_trials"], 1);
            assert_eq!(winner["holdout"]["funding_cashflow"], "-2.04");
        }
    }
}

#[test]
fn funding_changes_winner_and_disabled_or_unpriced_cannot_rank() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fixture(dir, &[H - 2000, H - 1000], T + 1, &[(T, "-0.002", "0")]);
    let ranked = |jobs| {
        let out = opt(dir, jobs, &[]);
        assert!(
            out.status.success(),
            "{} {}",
            String::from_utf8_lossy(&out.stderr),
            String::from_utf8_lossy(&out.stdout)
        );
        let report: Value = velo_command::test_project::bt_report(&out);
        assert_eq!(report["completed_trials"], 2);
        let winner = &report["trials"][0];
        assert_eq!(winner["params"]["qty"], "0.02");
        assert_eq!(winner["train"]["funding_cashflow"], "2.04");
        assert_eq!(winner["train"]["fees"], "0.53");
        assert_eq!(winner["train"]["net_pnl"], "1.43");
        assert_eq!(winner["train"]["max_drawdown"], "0.61");
        assert_eq!(winner["train"]["sample_count"], 2);
        report["trials"].clone()
    };
    let a = ranked("1");
    revise(&dir.join("run.json"), |v| {
        v["symbols"] = json!(["BTC", "ETH"])
    });
    assert_eq!(a, ranked("2"));
    revise_btc(dir, "settlement_oracle", |v| *v = json!([]));
    let failed = opt(dir, "2", &[]);
    assert!(!failed.status.success());
    let report: Value = velo_command::test_project::bt_report(&failed);
    assert_eq!(report["completed_trials"], 0);
    assert_eq!(report["top_trials"], json!([]));
    revise(&dir.join("run.json"), |v| v["funding"] = json!("disabled"));
    let disabled = run(dir, "1");
    assert_eq!(disabled["summary"]["funding_disabled"], true);
    assert_eq!(disabled["summary"]["funding_cashflow"], "0");
    let blocked = opt(dir, "1", &[]);
    assert!(
        !blocked.status.success()
            && velo_command::test_project::bt_error(&blocked).contains("unranked")
    );
}

#[test]
fn only_selected_trial_sees_holdout_costs_and_they_cannot_rerank() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let score = |holdout_rate: &str| {
        let times: Vec<_> = (1..=4).flat_map(|i| [i * H - 2000, i * H - 1000]).collect();
        fixture(
            dir,
            &times,
            5 * H - 2000,
            &[
                (T, "0", "0"),
                (T + H, "-0.002", "0"),
                (T + 2 * H, holdout_rate, "0"),
                (T + 3 * H, "0", "0"),
            ],
        );
        let result = opt(dir, "2", &["--top", "1", "--split", "25/25/50"]);
        assert!(
            result.status.success(),
            "{} {}",
            String::from_utf8_lossy(&result.stderr),
            String::from_utf8_lossy(&result.stdout)
        );
        let report: Value = velo_command::test_project::bt_report(&result);
        assert_eq!(report["holdout_completed_trials"], 1);
        assert_eq!(report["trials"][0]["params"]["qty"], "0.02");
        assert_eq!(report["trials"][0]["train"]["funding_cashflow"], "0");
        assert_eq!(report["trials"][0]["validate"]["funding_cashflow"], "2.04");
        assert!(report["trials"][1]["holdout"].is_null());
        report["trials"][0].clone()
    };
    let a = score("0.002");
    let b = score("-0.002");
    for field in ["rank", "params"] {
        assert_eq!(a[field], b[field]);
    }
    for w in ["train", "validate"] {
        for field in [
            "net_pnl",
            "funding_cashflow",
            "max_drawdown",
            "sharpe",
            "sample_count",
        ] {
            assert_eq!(a[w][field], b[w][field]);
        }
    }
    assert_eq!(a["holdout"]["net_pnl"], "-2.65");
    assert_eq!(b["holdout"]["net_pnl"], "1.43");
    // Poison just the holdout receipt. Train and validation still select
    // the same winner, then the missing proof fails only its holdout.
    fs::write(dir.join(format!("BTC-{}.json", T + 2 * H)), b"{}").unwrap();
    let failed = opt(dir, "1", &["--top", "1", "--split", "25/25/50"]);
    assert!(!failed.status.success());
    let report: Value = velo_command::test_project::bt_report(&failed);
    assert_eq!(report["completed_trials"], 2);
    assert_eq!(report["holdout_failed_trials"], 1);
    assert_eq!(report["trials"][0]["params"], a["params"]);
    assert_eq!(report["trials"][0]["validate"], b["validate"]);
}

#[test]
fn same_event_funding_reaches_available_balance_and_percentage_order_admission() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let case = |rate: &str, cap: Option<Decimal>| {
        fixture(
            dir,
            &[H - 2000, H - 1000, T, T + 1],
            T + 20,
            &[(T, rate, "0")],
        );
        revise(&dir.join("run.json"), |v| {
            v["symbols"] = json!(["BTC"]);
            v["max_order_notional"] = json!(cap);
        });
        velo_command::test_project::write_test_strategy_project(
            dir.join("pair"),
            r#"
let n=0;
export default {on_quote(ctx,q){
    ++n;
    if(n===1) void ctx.trade.market({side:"BUY",amount:"0.01"});
    if(n===3) void ctx.trade.market({side:"BUY",amount:"50%",slippage_bps:0});
}};
"#,
        )
        .unwrap();
        run(dir, "1")
    };
    let qty = |out: &Value| {
        let fills: Vec<_> = out["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e.get("fill").is_some())
            .collect();
        assert_eq!(fills.len(), 2, "{out}");
        amount(&fills[1]["fill"][1])
    };
    let paid = case("0.01", None);
    let flat = case("0", None);
    let smaller = qty(&paid);
    let larger = qty(&flat);
    assert_eq!(larger - smaller, Decimal::new(5, 5), "{paid} {flat}");
    let cap = Some((smaller + larger) * Decimal::from(50001) / Decimal::TWO);
    assert_eq!(case("0.01", cap)["summary"]["fill_count"], 2);
    assert_eq!(case("0", cap)["summary"]["fill_count"], 1);
}

#[test]
fn missing_second_leg_is_atomic_and_an_identical_shard_replay_is_harmless() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fixture(dir, &[H - 2000, H - 1000], T + 1, &[(T, "0.001", "0.002")]);
    let file = "BTC-funding-copy.json";
    fs::copy(dir.join("BTC-funding.json"), dir.join(file)).unwrap();
    revise(&dir.join("catalog.json"), |v| {
        let shards = v["instruments"][0]["shards"].as_array_mut().unwrap();
        let mut copy = shards[1].clone();
        copy["path"] = json!(file);
        shards.push(copy);
    });
    let replay = run(dir, "1");
    assert_eq!(replay["summary"]["funding_cashflow"], "-0.448");
    revise(&dir.join("catalog.json"), |v| {
        v["instruments"][1]["shards"]
            .as_array_mut()
            .unwrap()
            .retain(|s| s["source"] != "settlement_oracle");
    });
    let result = backtest_command()
        .args(["run", "--manifest"])
        .arg(dir.join("run.json"))
        .arg("--json")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(velo_command::test_project::bt_error(&result).contains("ETH-USD-PERP"));
    let failed: Value = velo_command::test_project::bt_report(&result);
    assert_eq!(failed["summary"]["funding_cashflow"], "0");
    assert_eq!(
        amount(&failed["summary"]["final_balance"]),
        Decimal::new(9999735, 3)
    );
    assert!(
        failed["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["event"] != "Funding")
    );
}

#[test]
fn actual_event_after_nominal_hour_uses_the_position_opened_in_between() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fixture(
        dir,
        &[H - 1, H + 1, T],
        T + 10,
        &[(T, "0.0000125", "0.0000125")],
    );
    let result = run(dir, "1");
    assert_eq!(result["summary"]["funding_cashflow"], "-0.0059875");
    assert_eq!(result["summary"]["fill_count"], 2);
    assert_eq!(result["return_stats"]["sample_count"], 2);
    let flow = result["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["event"] == "Funding")
        .unwrap();
    assert_eq!(flow["time_ns"], T * 1_000_000);
    assert_eq!(
        flow["settlement"]["evidence"]["oracle"]["receipt"]["event_ns"],
        T * 1_000_000 + 505249
    );
    assert_eq!(
        flow["settlement"]["evidence"]["oracle"]["index"]["visible_ms"],
        T + 100
    );
}

fn remove_btc_inputs(dir: &Path) {
    for source in ["funding", "settlement_oracle"] {
        revise_btc(dir, source, |v| *v = json!([]));
    }
}

fn assert_unranked(dir: &Path) {
    let out = opt(dir, "2", &[]);
    assert!(!out.status.success());
    let report: Value = velo_command::test_project::bt_report(&out);
    assert_eq!(report["completed_trials"], 0, "{report}");
    assert_eq!(report["top_trials"], json!([]));
}

#[test]
fn opening_mid_hour_requires_proof_for_runner_and_opt_even_at_cash_only_eof() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let from = H + 1;
    let to = T + 1;
    let manifest = dir.join("run.json");
    let times = [H - 1, H, from, H + 2];
    for event in [H, from, T, to] {
        fixture(dir, &times, to + 1, &[(event, "0.001", "0.002")]);
        revise(&manifest, |v| {
            v["from"] = json!(from);
            v["to"] = json!(to);
        });
        // Tight coverage. In the first case the shard ends at exactly
        // 'from'. The receipt is unnecessary when the rate proves timing.
        revise(&dir.join("catalog.json"), |v| {
            for market in v["instruments"].as_array_mut().unwrap() {
                for shard in market["shards"].as_array_mut().unwrap() {
                    if shard["source"] != "l2_book" {
                        shard["from"] = json!(event);
                        shard["to"] = json!(event + 1);
                    }
                }
            }
        });
        if event < from || event >= to {
            fs::remove_file(dir.join(format!("BTC-{event}.json"))).unwrap();
        }
        let expected = if event == T { "-0.448" } else { "0" };
        let result = run(dir, "1");
        let grouped = run(dir, "128");
        for key in ["summary", "ledger", "attribution", "return_stats"] {
            assert_eq!(result[key], grouped[key], "{key} at {event}");
        }
        assert_eq!(result["summary"]["funding_disabled"], false);
        assert_eq!(result["summary"]["fill_count"], 2);
        assert_eq!(result["summary"]["funding_cashflow"], expected);
        let entries = result["ledger"].as_array().unwrap();
        let fills: Vec<_> = entries.iter().filter(|e| e.get("fill").is_some()).collect();
        assert_eq!(fills.len(), 2);
        assert!(fills.iter().all(|e| e["time_ns"] == (H + 2) * 1_000_000));
        let flows: Vec<_> = entries.iter().filter(|e| e["event"] == "Funding").collect();
        assert_eq!(flows.len(), if event == T { 2 } else { 0 });
        assert!(flows.iter().all(|e| e["time_ns"] == T * 1_000_000));
        let ranked = opt(dir, "2", &[]);
        assert!(
            ranked.status.success(),
            "{}",
            String::from_utf8_lossy(&ranked.stderr)
        );
        let ranked: Value = velo_command::test_project::bt_report(&ranked);
        assert_eq!(ranked["completed_trials"], 2);
        assert_eq!(ranked["top_trials"].as_array().unwrap().len(), 2);
        assert_eq!(ranked["trials"][0]["train"]["funding_cashflow"], expected);
    }

    fixture(dir, &times, to, &[]);
    revise(&manifest, |v| v["from"] = json!(from));
    let out = backtest_command()
        .args(["run", "--manifest"])
        .arg(&manifest)
        .args(["--chunk-frames", "1", "--json"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(velo_command::test_project::bt_error(&out).contains("missing funding event time"));
    let failed: Value = velo_command::test_project::bt_report(&out);
    assert_eq!(failed["summary"]["fill_count"], 2);
    assert_eq!(failed["summary"]["funding_cashflow"], "0");
    assert_eq!(failed["summary"]["total_fees"], "0.265");
    assert!(
        failed["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["event"] != "Funding")
    );
    assert_unranked(dir);
    revise(&manifest, |v| v["to"] = json!(H + 3));
    let last = run(dir, "1");
    assert_eq!(last["summary"]["fill_count"], 2);
    assert_eq!(last["summary"]["funding_cashflow"], "0");
}

#[test]
fn past_receipt_must_be_verified_independently_of_the_cutoff_period() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let next = T + H;
    let reset = || {
        fixture(
            dir,
            &[H + 1, H + 2],
            next + 1,
            &[(H, "0.001", "0"), (next, "0.001", "0")],
        );
        revise(&dir.join("run.json"), |v| {
            v["symbols"] = json!(["BTC"]);
            v["from"] = json!(H + 1);
            v["to"] = json!(next);
        });
    };
    reset();
    revise_btc(dir, "funding", |v| *v = json!([]));
    assert_eq!(run(dir, "1")["summary"]["funding_cashflow"], "0");
    for (bad, keep) in [(H, 1usize), (next, 0)] {
        reset();
        revise_btc(dir, "funding", |v| *v = json!([v[keep]]));
        let sha = revise(&dir.join(format!("BTC-{bad}.json")), |v| {
            v["instrument"] = json!("ETH-USD-PERP.HYPERLIQUID")
        });
        revise_btc(dir, "settlement_oracle", |v| {
            v[1 - keep]["sha256"] = json!(sha)
        });
        reject(dir, "receipt identity");
    }
    reset();
    revise_btc(dir, "funding", |v| *v = json!([v[1]]));
    revise_btc(dir, "settlement_oracle", |v| {
        v[0]["basis"] = json!("nearest_snapshot")
    });
    reject(dir, "settlement event provenance");
}

#[test]
fn delayed_eof_requires_every_open_leg_and_never_ranks_a_missing_cost() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let times = [H + 1, H + 2];
    fixture(dir, &times, T + 1, &[(T, "0.001", "0.002")]);
    let full = run(dir, "1");
    assert_eq!(full["summary"]["fill_count"], 2);
    assert_eq!(full["summary"]["funding_cashflow"], "-0.448");
    assert_eq!(full["summary"]["max_drawdown"], "0.753");
    assert_eq!(full["summary"], run(dir, "128")["summary"]);
    let ranked = opt(dir, "1", &[]);
    assert!(ranked.status.success());
    let ranked: Value = velo_command::test_project::bt_report(&ranked);
    assert_eq!(ranked["completed_trials"], 2);
    assert_eq!(ranked["trials"][0]["train"]["funding_cashflow"], "-0.448");
    assert_eq!(ranked["trials"][0]["train"]["net_pnl"], "-0.753");
    revise(&dir.join("run.json"), |v| v["from"] = json!(H + 1));
    assert_eq!(run(dir, "2")["summary"]["funding_cashflow"], "-0.448");

    // Only ETH's event remains. BTC's long may not borrow either ETH input.
    remove_btc_inputs(dir);
    reject(dir, "missing fundingHistory rate for BTC");
    assert_unranked(dir);

    // Neither symbol supplies a clock. EOF, not a later quote, exposes
    // the possible funding liability after both late fills.
    fixture(dir, &times, T + 1, &[]);
    revise(&dir.join("run.json"), |v| v["from"] = json!(H));
    reject(dir, "missing funding event time");
    assert_unranked(dir);

    // No possible pre-match exposure if the fills occur at the very last
    // included millisecond. Extend by one millisecond and ambiguity returns.
    let manifest = dir.join("run.json");
    revise(&manifest, |v| v["to"] = json!(H + 3));
    let last = run(dir, "1");
    assert_eq!(last["summary"]["fill_count"], 2);
    assert_eq!(last["summary"]["funding_cashflow"], "0");
    revise(&manifest, |v| v["to"] = json!(H + 4));
    reject(dir, "missing funding event time");
}

#[test]
fn shared_clock_checks_pre_match_exposure_not_peak_or_closing_exposure() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let reset = |close, known| {
        let events = [(T, "0.001", "0.002")];
        fixture(
            dir,
            &[H + 1, H + 2, close, T + 1],
            T + 2,
            if known { &events } else { &[] },
        );
        if known {
            remove_btc_inputs(dir);
        }
        velo_command::test_project::write_test_strategy_project(
            dir.join("pair"),
            r#"
let n=0;
export default {on_quote(ctx,q){
    if(!q.instrument_id.startsWith("BTC") || ++n>2)return;
    void ctx.trade.market({side:n===1?"BUY":"SELL", amount:"0.01"});
}};"#,
        )
        .unwrap();
    };
    reset(T - 1, true);
    let flat = run(dir, "1");
    assert_eq!(flat["summary"]["fill_count"], 2);
    assert_eq!(flat["summary"]["funding_cashflow"], "0");
    reset(T, true);
    reject(dir, "missing fundingHistory rate for BTC");
    reset(T - 1, false);
    reject(dir, "missing funding event time");
    // Moving the start into the same partial hour cannot hide the
    // exposure between the open and the close, even with a flat EOF.
    revise(&dir.join("run.json"), |v| v["from"] = json!(H + 1));
    reject(dir, "missing funding event time");
    reset(T - 1, true);
    revise(&dir.join("run.json"), |v| v["from"] = json!(H + 1));
    assert_eq!(run(dir, "1")["summary"]["fill_count"], 2);

    fixture(dir, &[H + 1, T, T + 1], T + 2, &[(T, "0.001", "0.002")]);
    remove_btc_inputs(dir);
    let opened = run(dir, "1");
    assert_eq!(opened["summary"]["fill_count"], 2);
    assert_eq!(opened["summary"]["funding_cashflow"], "0");

    // Even independently valid rate timestamps must agree for this venue.
    revise_btc(dir, "funding", |v| {
        *v = json!([
            {"coin":"BTC","time":T+1,"fundingRate":"0.001","premium":"0"}
        ])
    });
    reject(dir, "conflicting funding event times");
}

#[test]
fn excluding_a_delayed_settlement_requires_bound_time_evidence() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let reset = || {
        fixture(dir, &[H - 2, H - 1], T + 1, &[(T, "0.001", "0")]);
        revise(&dir.join("run.json"), |v| {
            v["symbols"] = json!(["BTC"]);
            v["to"] = json!(H + 3);
        });
        revise_btc(dir, "funding", |v| *v = json!([]));
    };
    let receipt = dir.join(format!("BTC-{T}.json"));
    reset();
    let confirmed = run(dir, "1");
    assert_eq!(confirmed["summary"]["fill_count"], 1);
    assert_eq!(confirmed["summary"]["funding_cashflow"], "0");
    fs::remove_file(&receipt).unwrap();
    reject(dir, "missing funding source");
    revise_btc(dir, "settlement_oracle", |v| {
        v[0]["basis"] = json!("nearest_snapshot")
    });
    reject(dir, "settlement event provenance");
    reset();
    fs::write(&receipt, "{}").unwrap();
    reject(dir, "funding source hash mismatch");
    for (key, value) in [
        ("event_ns", json!((T + 1) * 1_000_000)),
        ("block", json!(0)),
        ("instrument", json!("ETH-USD-PERP.HYPERLIQUID")),
        ("currency", json!("EUR")),
    ] {
        reset();
        let hash = revise(&receipt, |v| v[key] = value);
        revise_btc(dir, "settlement_oracle", |v| v[0]["sha256"] = json!(hash));
        reject(dir, "receipt identity");
    }
    reset();
    revise_btc(dir, "settlement_oracle", |v| {
        v[0]["visible_ms"] = json!(T - 1)
    });
    reject(dir, "visibility time");
    reset();
    revise_btc(dir, "funding", |v| {
        *v = json!([
            {"coin":"BTC","time":T,"fundingRate":"NaN"}
        ])
    });
    reject(dir, "invalid hourly funding rate");

    // A validated ETH rate independently excludes this venue event. BTC's
    // missing holdout receipt must not affect either instrument order.
    reset();
    fs::remove_file(&receipt).unwrap();
    for symbols in [["BTC", "ETH"], ["ETH", "BTC"]] {
        revise(&dir.join("run.json"), |v| v["symbols"] = json!(symbols));
        let confirmed = run(dir, "1");
        assert_eq!(confirmed["summary"]["fill_count"], 2);
        assert_eq!(confirmed["summary"]["funding_cashflow"], "0");
    }
}

#[test]
fn event_shard_start_does_not_change_cutoff_or_adjacent_window_results() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let manifest = dir.join("run.json");
    let mut outcomes = vec![];
    let mut hashes = vec![];
    for start in [H - 1, T] {
        fixture(
            dir,
            &[H - 2, H - 1, T, T + 1],
            T + H + 1,
            &[(T, "0.001", "0.002"), (T + H, "-0.001", "0")],
        );
        revise(&dir.join("catalog.json"), |v| {
            for instrument in v["instruments"].as_array_mut().unwrap() {
                for shard in instrument["shards"].as_array_mut().unwrap() {
                    if shard["source"] != "l2_book" {
                        shard["from"] = json!(start);
                    }
                }
            }
        });
        let receipt = dir.join(format!("BTC-{T}.json"));
        let bytes = fs::read(&receipt).unwrap();
        fs::remove_file(&receipt).unwrap();
        for end in [H + 3, T] {
            revise(&manifest, |v| v["to"] = json!(end));
            let excluded = run(dir, "1");
            assert_eq!(excluded["summary"]["fill_count"], 2);
            assert_eq!(excluded["summary"]["funding_cashflow"], "0");
            let ranked = opt(dir, "2", &[]);
            assert!(
                ranked.status.success(),
                "{}",
                String::from_utf8_lossy(&ranked.stderr)
            );
            let mut ranked: Value = velo_command::test_project::bt_report(&ranked);
            assert_eq!(ranked["completed_trials"], 2);
            assert_eq!(ranked["trials"][0]["train"]["funding_cashflow"], "0");
            // Different shard metadata must give different catalog digests.
            // Check each against the matching runner before comparing trials.
            let hash = &excluded["manifest"]["catalog_sha256"];
            assert_eq!(hash.as_str().unwrap().len(), 64);
            hashes.push(hash.clone());
            for trial in ranked["trials"].as_array_mut().unwrap() {
                assert_eq!(trial["train"]["manifest"]["catalog_sha256"].take(), *hash);
            }
            outcomes.push((excluded["summary"].clone(), ranked["trials"].clone()));
        }
        revise(&manifest, |v| v["to"] = json!(T + 1));
        reject(dir, "missing funding source");
        fs::write(receipt, bytes).unwrap();
        let included = run(dir, "1");
        assert_eq!(included["summary"]["funding_cashflow"], "-0.448");
        assert_eq!(included["ledger"], run(dir, "128")["ledger"]);
        revise(&manifest, |v| {
            v["from"] = json!(T);
            v["to"] = json!(T + H + 1);
        });
        let adjacent = run(dir, "1");
        assert_eq!(adjacent["summary"]["fill_count"], 2);
        assert_eq!(adjacent["summary"]["funding_cashflow"], "0.51");
        let postings: Vec<_> = adjacent["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["event"] == "Funding")
            .collect();
        assert_eq!(postings.len(), 2);
        assert!(postings.iter().all(|e| e["time_ns"] == (T + H) * 1_000_000));
    }
    assert_ne!(hashes[0], hashes[2]);
    assert_eq!(hashes[0], hashes[1]);
    assert_eq!(hashes[2], hashes[3]);
    assert_eq!(outcomes[..2], outcomes[2..]);
}
