use super::*;
use arrow_array::{BooleanArray, StringArray};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::io::Write;

#[path = "multi_instrument/aggregation.rs"]
mod aggregation;
mod boundaries;
#[path = "multi_instrument/callbacks.rs"]
mod callbacks;
#[path = "multi_instrument/execution.rs"]
mod execution;
mod funding;
#[path = "multi_instrument/market_fixture.rs"]
mod market_fixture;

const SOURCE: &str = r#"
let sent = false;
export default {
  params: { qty: {type: "decimal", default:"0.01", min:"0.001",max:"0.05"} },
  on_quote(ctx, q) {
    if (sent) return;
    sent = true;
    ctx.log("own:"+q.instrument_id);
    void ctx.trade.market({side:"BUY",amount:ctx.params.qty});
  }
};
"#;

fn dataset(root: &Path, assets: &[&str]) {
    dataset_with_marks(root, assets, false);
}

fn dataset_with_marks(root: &Path, assets: &[&str], offset: bool) {
    let mut entries = vec![];
    for &asset in assets {
        let mut shards = vec![];
        let (bid, ask) = if asset == "BTC" {
            ("49999", "50001")
        } else {
            ("2999", "3001")
        };
        for (source, from, to) in [
            ("l2_book", 59000, 60000),
            ("l2_book", 60000, 62000),
            ("trades", 59000, 62000),
            ("bars", 59000, 62000),
        ] {
            let path = format!("{asset}-{source}-{from}.parquet");
            let file = root.join(&path);
            let mut shard =
                json!({"source":source,"time_unit":"ms","path":path,"from":from,"to":to});
            if source == "l2_book" {
                if from == 59000 {
                    write_l2_parquet(&file, &[(60000, bid, ask)]);
                } else {
                    let closing = match (offset, asset) {
                        (true, "BTC") => (61000, "51999", "52001"),
                        (true, "ETH") => (61000, "999", "1001"),
                        _ => (61000, bid, ask),
                    };
                    write_l2_parquet(&file, &[(60000, bid, ask), (60500, bid, ask), closing]);
                }
            } else {
                let batch = if source == "bars" {
                    shard["interval_ms"] = json!(60000);
                    let mut cols: Vec<(&str, arrow_array::ArrayRef)> = vec![
                        ("t", Arc::new(Int64Array::from(vec![0]))),
                        ("T", Arc::new(Int64Array::from(vec![59999]))),
                        ("ts_visible", Arc::new(Int64Array::from(vec![60200]))),
                        ("closed", Arc::new(BooleanArray::from(vec![true]))),
                    ];
                    for key in ["o", "h", "l", "c", "v"] {
                        cols.push((key, Arc::new(StringArray::from(vec![bid]))));
                    }
                    RecordBatch::try_from_iter(cols).unwrap()
                } else {
                    RecordBatch::try_from_iter([
                        ("time", Arc::new(Int64Array::from(vec![60100])) as _),
                        ("tid", Arc::new(StringArray::from(vec!["001"])) as _),
                        ("side", Arc::new(StringArray::from(vec!["B"])) as _),
                        ("px", Arc::new(StringArray::from(vec![ask])) as _),
                        ("sz", Arc::new(StringArray::from(vec!["1"])) as _),
                    ])
                    .unwrap()
                };
                let mut writer =
                    ArrowWriter::try_new(fs::File::create(&file).unwrap(), batch.schema(), None)
                        .unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
            }
            shard["sha256"] = json!(format!("{:x}", Sha256::digest(fs::read(file).unwrap())));
            shards.push(shard);
        }
        entries.push(json!({"instrument_id":format!("{asset}-USD-PERP.HYPERLIQUID"),"aliases":[asset],"specs":[{"version":1,"from":0,"to":62000,"szDecimals":if asset=="BTC"{5}else{4}}],"shards":shards}));
    }
    fs::write(
        root.join("catalog.json"),
        json!({"version":1,"instruments":entries}).to_string(),
    )
    .unwrap();
    velo_command::test_project::write_test_strategy_project(root.join("alpha"), SOURCE).unwrap();
    fs::write(root.join("run.json"),json!({"version":1,"data_dir":".","strategy":"alpha","symbols":assets,"from":59000,"to":62000}).to_string()).unwrap();
}

#[test]
fn opt_ranks_offsetting_marks_like_flat_marks_by_portfolio_drawdown() {
    let run = |offset| {
        let root = tempfile::tempdir().unwrap();
        dataset_with_marks(root.path(), &["ETH", "BTC"], offset);
        // The smaller trial holds both markets. The larger one holds only BTC,
        // so a spurious drawdown on the paired trial would reverse the ranking.
        let strategy = SOURCE.replace(
            "if (sent) return;",
            r#"if (sent || (Number(ctx.params.qty) > 0.01 && q.instrument_id.startsWith("ETH"))) return;"#,
        );
        velo_command::test_project::write_test_strategy_project(
            root.path().join("alpha"),
            strategy,
        )
        .unwrap();
        let output = background_command(velo_cli_bin())
            .args(["strat", "bt", "opt", "--manifest"])
            .arg(root.path().join("run.json"))
            .args([
                "--metric",
                "max_drawdown",
                "--param",
                "qty=0.02,0.01",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value = velo_command::test_project::bt_report(&output);
        assert_eq!(report["completed_trials"], 2, "{report}");
        let trials = &report["trials"];
        assert_eq!(trials[0]["params"]["qty"], "0.01", "{trials}");
        assert_eq!(trials[0]["train"]["trades"], 2);
        assert_eq!(trials[1]["train"]["trades"], 1);
        trials[0]["train"].clone()
    };
    let flat = run(false);
    let offset = run(true);
    for metric in ["net_pnl", "fees", "max_drawdown", "max_drawdown_pct"] {
        assert_eq!(offset[metric], flat[metric], "{metric}");
    }
}

#[test]
fn btc_eth_catalog_permutations_chunk_sizes_and_opt_jobs() {
    let root = tempfile::tempdir().unwrap();
    dataset(root.path(), &["BTC", "ETH"]);
    let dir = root.path().to_str().unwrap();
    let path = root.path().join("alpha");
    let manifest = root.path().join("run.json");
    let manifest = manifest.to_str().unwrap();
    let shorthand = [
        "--data-dir",
        dir,
        "--strategy",
        path.to_str().unwrap(),
        "--from",
        "59000",
        "--to",
        "62000",
        "--symbols",
        "BTC,ETH",
    ];
    let a = run_headless_backtest_json(&shorthand);
    // Reorder the catalog independently from the launch bindings.
    let catalog = root.path().join("catalog.json");
    let mut reordered: Value = serde_json::from_slice(&fs::read(&catalog).unwrap()).unwrap();
    reordered["instruments"].as_array_mut().unwrap().reverse();
    fs::write(catalog, reordered.to_string()).unwrap();
    let mut reversed = shorthand;
    reversed[9] = "ETH,BTC";
    let b = run_headless_backtest_json(&[&reversed[..], &["--chunk-frames", "1"]].concat());
    let c = run_headless_backtest_json(&["--manifest", manifest, "--chunk-frames", "3"]);
    for field in [
        "manifest",
        "summary",
        "ledger",
        "strategies",
        "return_stats",
    ] {
        assert_eq!(a[field], b[field], "{field}");
        assert_eq!(a[field], c[field], "{field}");
    }
    assert_eq!(a["summary"]["fill_count"], 2, "{a}");
    assert_eq!(a["manifest"]["bindings"].as_array().unwrap().len(), 2);
    let fills: Vec<_> = a["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e.get("fill").is_some())
        .collect();
    assert_eq!(fills.len(), 2, "{a}");
    assert_ne!(fills[0]["instrument"], fills[1]["instrument"]);
    for fill in fills {
        assert_eq!(
            fill["time_ns"], 60500000000u64,
            "matching must skip same-ms books, trades and bars"
        );
    }
    use market_fixture::opt;
    assert_eq!(opt(&reversed, "1"), opt(&["--manifest", manifest], "2"));
    let mut single = shorthand;
    single[9] = "ETH";
    let mut binding = single;
    binding[8] = "--bind";
    assert_eq!(
        run_headless_backtest_json(&single),
        run_headless_backtest_json(&binding)
    );
    assert_eq!(opt(&single, "1"), opt(&binding, "2"));
    // A narrower selection must apply equally to run, optimizer trials and manifest input.
    let mut spec: Value = serde_json::from_slice(&fs::read(manifest).unwrap()).unwrap();
    spec["market_data"] = json!(["l2"]);
    fs::write(manifest, spec.to_string()).unwrap();
    let flags = [&shorthand[..], &["--data", "l2"]].concat();
    let file = ["--manifest", manifest];
    let l2 = run_headless_backtest_json(&flags);
    assert_eq!(l2, run_headless_backtest_json(&file));
    assert_eq!(
        l2["manifest"]["market_data"],
        json!({"BTC-USD-PERP.HYPERLIQUID": ["l2"], "ETH-USD-PERP.HYPERLIQUID": ["l2"]})
    );
    assert_eq!(
        l2["summary"]["frames"].as_u64().unwrap() + 4,
        a["summary"]["frames"].as_u64().unwrap(),
        "one trade and one bar per instrument must be excluded"
    );
    let trials = opt(&flags, "1");
    assert_eq!(trials, opt(&file, "2"));
    for trial in trials.as_array().unwrap() {
        assert_eq!(
            trial["train"]["manifest"]["market_data"],
            l2["manifest"]["market_data"]
        );
        assert_eq!(trial["train"]["frames"], l2["summary"]["frames"]);
    }
    for extra in [
        "--symbols",
        "--data-dir",
        "--data",
        "--bars",
        "--bar-source",
        "--strategy",
        "--balance",
        "--from",
        "--param",
    ] {
        assert!(
            !backtest_command()
                .args(["run", "--manifest", manifest, extra, "1"])
                .output()
                .unwrap()
                .status
                .success()
        );
    }
}

#[test]
fn quote_trade_and_delayed_bar_decisions_wait_for_their_own_eligible_book() {
    let root = tempfile::tempdir().unwrap();
    dataset(root.path(), &["ETH", "BTC"]);
    let manifest = root.path().join("run.json");
    for (hook, latency, expected_ms) in [
        ("quote", 0, 60500u64),
        ("quote", 500, 60500),
        ("quote", 501, 61000),
        ("trade", 400, 60500),
        ("trade", 401, 61000),
        // The bar closes at 60000 but becomes visible at 60200.
        ("bar", 300, 60500),
        ("bar", 301, 61000),
    ] {
        velo_command::test_project::write_test_strategy_project(
            root.path().join("alpha"),
            SOURCE.replace("on_quote", &format!("on_{hook}")),
        )
        .unwrap();
        let mut run: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
        run["latency_ms"] = json!(latency);
        fs::write(&manifest, run.to_string()).unwrap();
        let result = run_headless_backtest_json(&[
            "--manifest",
            manifest.to_str().unwrap(),
            "--chunk-frames",
            "1",
        ]);
        let fills: Vec<_> = result["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e.get("fill").is_some())
            .collect();
        assert_eq!(fills.len(), 2, "{hook} latency={latency} {result}");
        assert_ne!(fills[0]["instrument"], fills[1]["instrument"]);
        for fill in fills {
            assert_eq!(
                fill["time_ns"],
                expected_ms * 1_000_000,
                "{hook} latency={latency} {result}"
            );
        }
    }
}

#[test]
fn btc_eth_paper_two_runs_one_account() {
    let dir = tempfile::tempdir().unwrap();
    velo_command::test_project::write_test_strategy_project(dir.path().join("alpha"), SOURCE)
        .unwrap();
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(dir.path()),
        &[("VELO_PAPER_SIM", "1")],
    );
    let project = dir.path().join("alpha");
    let build = daemon
        .cli_command(&["strat", "build"])
        .current_dir(&project)
        .output()
        .unwrap();
    assert!(build.status.success(), "{build:?}");
    let mut ids = Vec::new();
    for (cwd, binding) in [
        (&project, "-s BTC"),
        (&project.join("src"), "--prebuilt -s ETH"),
    ] {
        let output = cli_session::run(
            daemon.cli_command(&[]).current_dir(cwd),
            &format!("strat start {binding} -p qty=0.02"),
        );
        assert!(output.status.success(), "{output:?}");
        let ev = daemon.event("command_result");
        let id = ev["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap();
        let run = daemon.strategy_until(id, |s| s["quotes_processed"].as_u64().unwrap_or(0) > 0);
        assert_eq!(run["params"]["qty"], "0.02");
        ids.push(id.to_owned());
        daemon.strategy_until(id, |s| s["state"] == "running");
    }
    let deadline = Instant::now() + WAIT;
    loop {
        let (_, ev) = daemon.cli("query positions");
        let positions = ev["result"]["exchange"]["data"].as_array().unwrap();
        if positions.len() == 2 {
            assert_ne!(positions[0]["instrument_id"], positions[1]["instrument_id"]);
            assert_eq!(positions[0]["account_id"], positions[1]["account_id"]);
            break;
        }
        assert!(Instant::now() < deadline, "{ev}");
        std::thread::sleep(Duration::from_millis(50));
    }
    let combined = daemon.run_cli("strat logs * --source strategy --grep own: --json");
    assert!(combined.status.success(), "{combined:?}");
    let combined: Value = serde_json::from_slice(&combined.stdout).unwrap();
    assert_eq!(combined["command"], "strat.logs");
    let rows = combined["data"]["entries"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0]["seq"].as_u64() < rows[1]["seq"].as_u64());
    for op in ["pause", "resume", "stop", "set -p qty=0.01", "logs"] {
        let output = cli_session::run(
            daemon
                .cli_command(&[])
                .current_dir(dir.path().join("alpha/src")),
            &format!("strat {op}"),
        );
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("ambiguous_strategy_target")
                && stderr.contains("BTC")
                && stderr.contains("ETH")
                && ids.iter().all(|id| stderr.contains(id)),
            "{stderr}"
        );
    }
    daemon.stop();
}

const PAIR: &str = r#"
export default {
  roles: [
    { name: "leader", permission: "observe", inputs: ["quote", "bar:1m"] },
    { name: "target", permission: "trade", inputs: ["quote"], depends_on: ["leader/bar:1m"] }
  ],
  params: { qty: { type: "decimal", default: "0.01", min: "0.001", max: "0.05" } },
  on_bar(ctx, b) {
    ctx.log("signal:" + b.bar_type);
    ctx.trade.market({ instrument: "target", side: "BUY", amount: ctx.params.qty });
  }
};
"#;

#[test]
fn form_b_bar_signal_targets_only_eth_in_backtest_and_opt() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    dataset(root, &["BTC", "ETH"]);
    let file = root.join("pair");
    velo_command::test_project::write_test_strategy_project(&file, PAIR).unwrap();
    let manifest = root.join("pair.json");
    fs::write(
        &manifest,
        json!({"version":1,"data_dir":".","strategy":"pair","bind":"target=ETH,leader=BTC","from":59000,"to":62000})
            .to_string(),
    )
    .unwrap();
    let mut shorthand = [
        "--data-dir",
        root.to_str().unwrap(),
        "--strategy",
        file.to_str().unwrap(),
        "--from",
        "59000",
        "--to",
        "62000",
        "--bind",
        "leader=BTC,target=ETH",
    ];
    let manifest_args = ["--manifest", manifest.to_str().unwrap()];
    let a = run_headless_backtest_json(&shorthand);
    let b = run_headless_backtest_json(&manifest_args);
    assert_eq!(a["summary"]["fill_count"], 1, "{a}");
    assert_eq!(a["manifest"], b["manifest"]);
    assert_eq!(a["ledger"], b["ledger"]);
    let fill = a["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e.get("fill").is_some())
        .unwrap();
    assert_eq!(fill["instrument"], "ETH-USD-PERP.HYPERLIQUID");
    assert_eq!(fill["time_ns"], 60500000000u64);

    let opt = |args: &[&str], jobs: &str| {
        let out = background_command(velo_cli_bin())
            .args(["strat", "bt", "opt"])
            .args(args)
            .args(["--param", "qty=0.01,0.02", "--jobs", jobs, "--json"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let v: Value = velo_command::test_project::bt_report(&out);
        assert_eq!(v["completed_trials"], 2, "{v}");
        v["trials"].clone()
    };
    assert_eq!(opt(&shorthand, "1"), opt(&manifest_args, "2"));

    shorthand[9] = "leader=ETH,target=BTC";
    let swapped = run_headless_backtest_json(&shorthand);
    assert_ne!(
        a["manifest"]["bindings"][0]["binding_id"],
        swapped["manifest"]["bindings"][0]["binding_id"]
    );
}

#[test]
fn form_b_dependency_rejects_one_leg_without_masking_or_atomic_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    dataset(root, &["BTC", "ETH"]);
    velo_command::test_project::write_test_strategy_project(
        root.join("legs"),
        r#"
        let sent = false;
        export default {
            roles: [
                { name: "leader", permission: "trade", inputs: ["bar:1m", "quote"] },
                { name: "target", permission: "trade", inputs: ["quote"], depends_on: ["leader/bar:1m"] }
            ],
            on_quote(ctx, q) {
                if (sent || !q.instrument_id.startsWith("ETH")) return;
                sent = true;
                for (const instrument of ["target", "leader"]) {
                    ctx.trade.market({ instrument, side: "BUY", amount: "0.01" });
                }
            },
            on_order_event(ctx, ev) {
                if (ev.type === "OrderDenied") {
                    ctx.log("denied:" + ev.instrument_id + ":" + ev.reason);
                } else if (ev.type === "OrderFilled") {
                    ctx.log("ok:" + ev.instrument_id);
                }
            }
        };
    "#,
    )
    .unwrap();
    let a = run_headless_backtest_json(&[
        "--data-dir",
        root.to_str().unwrap(),
        "--strategy",
        root.join("legs").to_str().unwrap(),
        "--bind",
        "leader=BTC,target=ETH",
        "--from",
        "59000",
        "--to",
        "62000",
    ]);
    let logs = a["strategies"][0]["recent_logs"].to_string();
    assert!(
        logs.contains("denied:ETH-USD-PERP.HYPERLIQUID:stale_dependency"),
        "{a}"
    );
    assert!(logs.contains("ok:BTC-USD-PERP.HYPERLIQUID"), "{a}");
    assert_eq!(a["summary"]["fill_count"], 1, "{a}");
}

#[test]
fn order_lookup_checks_the_returned_instrument_in_paper_and_backtest() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    dataset(root, &["BTC", "ETH"]);
    let path = root.join("lookup");
    velo_command::test_project::write_test_strategy_project(
        &path,
        r#"
        let sent = false, filled, checked = false;
        export default {
            roles: [
                { name: "leader", permission: "observe", inputs: ["quote"] },
                { name: "maker", permission: "trade", inputs: ["quote"] }
            ],
            on_order_event(ctx, ev) {
                if (ev.type === "OrderFilled") filled = ev;
            },
            on_quote(ctx, q) {
                if (q.instrument_id !== ctx.roles.maker || checked) return;
                if (!sent) {
                    sent = true;
                    ctx.trade.market({instrument:"maker", side:"BUY", amount:"0.01"});
                    return;
                }
                // Read from a subsequent account frame, after the fill is visible.
                if (!filled) return;
                const results = [];
                for (const id of [filled.client_order_id, filled.venue_order_id]) {
                    for (const role of ["maker", "leader"]) {
                        try {
                            results.push(ctx.query.order(id, role)?.instrument_id);
                        } catch (e) {
                            if (e.code === "state_version_unavailable") return;
                            results.push(e.code);
                        }
                    }
                }
                checked = true;
                ctx.log(results.join(","));
            }
        };
    "#,
    )
    .unwrap();
    let expected =
        "ETH-USD-PERP.HYPERLIQUID,invalid_snapshot,ETH-USD-PERP.HYPERLIQUID,invalid_snapshot";
    let backtest = run_headless_backtest_json(&[
        "--data-dir",
        root.to_str().unwrap(),
        "--strategy",
        path.to_str().unwrap(),
        "--bind",
        "leader=BTC,maker=ETH",
        "--from",
        "59000",
        "--to",
        "62000",
        "--latency-ms",
        "0",
    ]);
    assert_eq!(backtest["strategies"][0]["recent_logs"], json!([expected]));

    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(root),
        &[("VELO_PAPER_SIM", "1")],
    );
    let (_, ev) = daemon.cli("strat start lookup --bind leader=BTC,maker=ETH");
    let run = ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap();
    let status = daemon.strategy_until(run, |s| s["recent_logs"][0].is_string());
    assert_eq!(status["recent_logs"], json!([expected]));
    daemon.stop();
}

#[test]
fn form_b_query_role_precedence_and_indicator_dependency() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    dataset(root, &["BTC", "ETH"]);
    velo_command::test_project::write_test_strategy_project(
        root.join("ind"),
        r#"
        import { Indicators } from "@velo/strategy-sdk";
        let checked = false, attemptedEarly = false, attemptedWarm = false;
        export default {
            roles: [
                { name: "leader", permission: "observe", inputs: ["quote", "bar:1m"] },
                { name: "BTC", permission: "trade", inputs: ["quote"], depends_on: ["indicator:fast"] }
            ],
            indicators: {
                fast: Indicators.ema({ period: 3, input: "quote", instrument: "leader" })
            },
            on_quote(ctx, q) {
                if (q.instrument_id !== ctx.roles.BTC) return;
                if (!checked) {
                    checked = true;
                    ctx.log("role_btc:" + ctx.roles.BTC);
                    const pos = ctx.query.positions("BTC");
                    const fills = ctx.query.fills("BTC");
                    ctx.log("qlen:" + pos.length + ":" + fills.length);
                    try {
                        ctx.query.positions("SOL");
                        ctx.log("unexpected_sol");
                    } catch (e) {
                        ctx.log("unbound:" + e.code);
                    }
                }
                if (!attemptedEarly && !ctx.indicators.fast.read()) {
                    attemptedEarly = true;
                    ctx.trade.market({ instrument: "BTC", side: "BUY", amount: "0.01" });
                } else if (!attemptedWarm && ctx.indicators.fast.read()) {
                    attemptedWarm = true;
                    ctx.trade.market({ instrument: "BTC", side: "BUY", amount: "0.01" });
                }
            },
            on_order_event(ctx, ev) {
                if (ev.type === "OrderDenied") {
                    ctx.log("denied:" + ev.instrument_id + ":" + ev.reason);
                } else if (ev.type === "OrderFilled") {
                    ctx.log("filled:" + ev.instrument_id);
                }
            }
        };
    "#,
    )
    .unwrap();
    let a = run_headless_backtest_json(&[
        "--data-dir",
        root.to_str().unwrap(),
        "--strategy",
        root.join("ind").to_str().unwrap(),
        "--bind",
        "leader=BTC,BTC=ETH",
        "--from",
        "59000",
        "--to",
        "62000",
    ]);
    let logs = a["strategies"][0]["recent_logs"].to_string();
    assert!(logs.contains("role_btc:ETH-USD-PERP.HYPERLIQUID"), "{a}");
    assert!(logs.contains("qlen:0:0"), "{a}");
    assert!(logs.contains("unbound:unknown_instrument"), "{a}");
    assert!(
        logs.contains("denied:ETH-USD-PERP.HYPERLIQUID:cold_indicator"),
        "{a}"
    );
    assert!(logs.contains("filled:ETH-USD-PERP.HYPERLIQUID"), "{a}");
    assert_eq!(a["summary"]["fill_count"], 1, "{a}");
}

#[test]
fn form_b_paper_all_owned_excludes_manual_and_sibling() {
    let dir = tempfile::tempdir().unwrap();
    velo_command::test_project::write_test_strategy_project(
        dir.path().join("sibling"),
        r#"export default {
            on_start(ctx) { ctx.trade.limit({ side: "BUY", amount: "0.01", price: "2600", tif: "gtc" }); }
        };"#,
    )
    .unwrap();
    velo_command::test_project::write_test_strategy_project(
        dir.path().join("owner"),
        r#"
        let accepted = 0, cleared = false;
        const seen = new Set(), sent = new Set();
        export default {
            roles: [
                { name: "a", permission: "trade", inputs: ["quote"] },
                { name: "b", permission: "trade", inputs: ["quote"] }
            ],
            on_quote(ctx, q) {
                seen.add(q.instrument_id);
                if (seen.size !== 2) return;
                for (const [instrument, price] of [["a", "48000"], ["b", "2800"]]) {
                    if (sent.has(instrument)) continue;
                    sent.add(instrument);
                    ctx.trade.limit({ instrument, side: "BUY", amount: "0.01", price, tif: "gtc" });
                }
            },
            on_order_event(ctx, ev) {
                if (ev.type === "OrderAccepted") {
                    accepted++;
                    if (accepted === 2 && !cleared) {
                        cleared = true;
                        ctx.trade.cancelAll({ all_owned: true });
                        ctx.log("cancel_sent");
                    }
                } else if (ev.type === "OrderDenied" && ev.reason.includes("stale_dependency")) {
                    if (ev.instrument_id.startsWith("BTC")) sent.delete("a");
                    if (ev.instrument_id.startsWith("ETH")) sent.delete("b");
                }
            }
        };
    "#,
    )
    .unwrap();
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(dir.path()),
        &[("VELO_PAPER_SIM", "1")],
    );
    daemon.cli("limit buy 0.01 2700 --tif gtc --symbol ETH");
    daemon.cli("strat start sibling --symbol ETH");
    let (_, ev) = daemon.cli("strat start owner --bind a=BTC,b=ETH");
    let run = ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap();
    daemon.strategy_until(run, |s| {
        s["recent_logs"].to_string().contains("cancel_sent")
    });
    let deadline = Instant::now() + WAIT;
    loop {
        let (_, ev) = daemon.cli("query orders");
        let orders = ev["result"]["exchange"]["data"].as_array().unwrap();
        if orders.len() == 2
            && orders
                .iter()
                .all(|o| o["instrument_id"] == "ETH-USD-PERP.HYPERLIQUID")
            && ev.to_string().contains("2600")
            && ev.to_string().contains("2700")
        {
            break;
        }
        assert!(Instant::now() < deadline, "{ev}");
        std::thread::sleep(Duration::from_millis(50));
    }
    daemon.stop();
}

#[test]
fn shipped_projects_build_test_and_run_prebuilt_from_src() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    dataset(root, &["BTC", "ETH"]);
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for relative in [
        "examples/strategies/observe-btc",
        "examples/strategies/sma-crossover",
        "examples/strategies/multi-mm",
        "examples/strategies/inspect-market",
        "examples/strategies/order-preview",
        "scripts/fixtures/hyperliquid-observe",
        "apps/velod/tests/fixtures/replay-backtest",
    ] {
        let original = repo.join(relative);
        let project = root.join(original.file_name().unwrap());
        for item in [
            "velo.strategy.json",
            "tsconfig.json",
            "src/index.ts",
            "indicators/close-change.ts",
            "tests/strategy.test.ts",
        ] {
            if original.join(item).is_file() {
                let destination = project.join(item);
                fs::create_dir_all(destination.parent().unwrap()).unwrap();
                fs::copy(original.join(item), destination).unwrap();
            }
        }
        let invoke = |args: &[&str]| {
            let output = background_command(velo_cli_bin())
                .current_dir(project.join("src"))
                .args(["--json", "strat"])
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{relative} {args:?}: {output:?}");
            let mut value = serde_json::from_slice::<Value>(&output.stdout).unwrap();
            assert_eq!(value["ok"], true);
            value["data"].take()
        };
        let meta = invoke(&["build"]);
        assert_eq!(invoke(&["test"])["failed"], 0);
        let mut args = vec![
            "bt",
            "run",
            "--prebuilt",
            "--data-dir",
            root.to_str().unwrap(),
            "--from",
            "59000",
            "--to",
            "62000",
            "--funding",
            "disabled",
        ];
        if relative.ends_with("multi-mm") {
            args.extend(["--bind", "leader=BTC,maker=ETH"]);
        } else {
            args.extend(["--symbols", "BTC"]);
        }
        if relative.ends_with("sma-crossover") {
            args.extend(["--bars", "1m"]);
        }
        let result = invoke(&args);
        assert_eq!(result["status"], "completed", "{result}");
        assert_eq!(result["strategies"][0]["version"], meta["bundle_sha256"]);
    }
}

#[test]
fn opt_resolves_the_project_from_its_root_and_src() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    dataset(root, &["BTC"]);
    let project = root.join("alpha");
    for cwd in [&project, &project.join("src")] {
        let out = background_command(velo_cli_bin())
            .current_dir(cwd)
            .args(["strat", "bt", "opt", "--data-dir"])
            .arg(root)
            .args([
                "--from",
                "59000",
                "--to",
                "62000",
                "--symbols",
                "BTC",
                "--metric",
                "max_drawdown",
                "--param",
                "qty=0.02,0.01",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let report: Value = velo_command::test_project::bt_report(&out);
        assert_eq!(report["completed_trials"], 2, "{report}");
    }
}

#[test]
fn stdin_controls_one_strategy_through_its_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("sample");
    velo_command::test_project::write_test_strategy_project(
        &project,
        r#"
        export default {
            params: { qty: {type: "decimal", default:"0.01", min:"0.001", max:"0.05"} },
            on_start(ctx){ ctx.log("session-ready"); }
        }"#,
    )
    .unwrap();
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(&project),
        &[("VELO_PAPER_SIM", "1")],
    );
    let mut child = daemon
        .cli_command(&["--json", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = spawn_reader(child.stdout.take().unwrap());
    let mut input = child.stdin.take().unwrap();
    let mut send = |cmd: &str| {
        writeln!(input, "{cmd}").unwrap();
        let line = lines
            .recv_timeout(WAIT)
            .unwrap_or_else(|e| panic!("{cmd}: {e}"));
        let mut envelope =
            serde_json::from_str::<Value>(&line).unwrap_or_else(|e| panic!("{cmd}: {e}: {line}"));
        assert_eq!(envelope["ok"], true, "{line}");
        envelope["data"].take()
    };
    assert_eq!(send("strat list")[0]["name"], "sample");
    let started = send("strat start -s BTC");
    let id = &started["exchange"]["data"][0]["run_id"];
    assert!(id.is_string(), "{started}");
    // Startup is asynchronous. Wait for this run to accept control commands.
    let deadline = Instant::now() + WAIT;
    loop {
        let status = send("strat status");
        let run = &status["exchange"]["data"][0];
        assert_eq!(&run["run_id"], id);
        if run["state"] == "running" {
            break;
        }
        assert!(
            run["state"] == "starting" && Instant::now() < deadline,
            "{run}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let updated = send("strat set -p qty=0.02");
    assert_eq!(
        updated["exchange"]["data"][0]["params"]["qty"], "0.02",
        "{updated}"
    );
    for (op, state) in [("pause", "paused"), ("resume", "running")] {
        let reply = send(&format!("strat {op}"));
        assert_eq!(reply["exchange"]["data"][0]["state"], state, "{reply}");
    }
    let online = send("strat logs --source strategy --grep session-ready");
    assert_eq!(&online["run_id"], id);
    assert_eq!(online["entries"][0]["msg"], "session-ready");
    let stopped = send("strat stop");
    assert_eq!(
        stopped["exchange"]["data"][0]["state"], "stopped",
        "{stopped}"
    );
    // Stop queues the final record but doesn't join the writer. The wildcard
    // also works before the writer has created this run's file.
    let deadline = Instant::now() + WAIT;
    loop {
        let page = send("strat logs * --offline --source runtime --tail 1");
        if let Some(row) = page["entries"].as_array().unwrap().first() {
            assert_eq!(&row["run_id"], id, "{page}");
            if row["msg"] == "stopped" {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "stop not flushed for {id}: {page}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let offline = send(&format!(
        "strat logs {} --offline --source strategy --grep session-ready",
        id.as_str().unwrap()
    ));
    assert_eq!(offline["entries"], online["entries"]);
    drop(input);
    assert!(child.wait().unwrap().success());
    // Watching remains interactive in a text session.
    let mut child = daemon
        .cli_command(&["--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = spawn_reader(child.stdout.take().unwrap());
    let mut input = child.stdin.take().unwrap();
    writeln!(input, "strat status --all --watch").unwrap();
    let mut watched = false;
    for _ in 0..8 {
        let line = lines.recv_timeout(WAIT).unwrap();
        if line.contains("--watch") {
            watched = true;
            break;
        }
    }
    assert!(watched);
    writeln!(input, "q\nstrat list").unwrap();
    drop(input);
    assert!(child.wait().unwrap().success());
    assert!(
        lines
            .into_iter()
            .any(|line| line.contains("sample") && line.contains("dist"))
    );
    daemon.stop();
}

#[test]
fn structured_follow_drains_on_stop_and_offline_reads_without_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("sample");
    velo_command::test_project::write_test_strategy_project(&project,r#"
        export default {
            on_start(ctx){ctx.log.debug("start-debug");ctx.log("plain");ctx.log.warn("signal",{position:1});},
            on_stop(ctx){ctx.log.error("close");}
        }"#).unwrap();
    let mut daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(dir.path()),
        &[("VELO_PAPER_SIM", "1")],
    );
    let outside = daemon.run_cli("strat logs");
    assert!(!outside.status.success());
    let (_, ev) = daemon.cli("strat start sample -s BTC --log-level debug");
    let id = ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap();
    daemon.strategy_until(id, |s| s["state"] == "running");
    let read = |args: &str| {
        let output = cli_session::run(
            daemon.cli_command(&[]).current_dir(project.join("src")),
            args,
        );
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let filtered =
        read("strat logs --tail 1 --level warn --since 2m --source strategy --grep signal --json");
    let page: Value = serde_json::from_str(&filtered).unwrap();
    let row = &page["data"]["entries"][0];
    assert_eq!(row["fields"]["position"], 1);
    assert_eq!(row["run_id"], id);
    let mut follow = daemon
        .cli_command(&["--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        follow.stdin.as_mut().unwrap(),
        "strat logs {id} -f --source strategy"
    )
    .unwrap();
    let lines = spawn_reader(follow.stdout.take().unwrap());
    let first = lines.recv_timeout(WAIT).expect("no initial follow frame");
    let (_, ev) = daemon.cli(&format!("strat stop {id}"));
    assert!(ev["result"].is_object());
    let mut collected = vec![first];
    while collected.len() < 4 {
        collected.push(lines.recv_timeout(WAIT).expect("missing follow frame"));
    }
    drop(follow.stdin.take());
    let until = Instant::now() + WAIT;
    while follow.try_wait().unwrap().is_none() {
        if Instant::now() > until {
            let _ = follow.kill();
            panic!("follow hung")
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let result = follow.wait_with_output().unwrap();
    assert!(result.status.success(), "{result:?}");
    let text = collected
        .into_iter()
        .chain(lines)
        .map(|s| s + "\n")
        .collect::<String>();
    let expected = ["start-debug", "plain", "signal", "close"];
    assert_eq!(text.lines().count(), expected.len());
    for (line, msg) in text.lines().zip(expected) {
        assert!(line.contains(msg), "{line}");
    }
    drop(daemon.child.stdin.take());
    daemon.event("process_stopped");
    assert!(daemon.child.wait().unwrap().success());
    let output = cli_session::run(
        daemon
            .cli_command(&[])
            .current_dir(&project)
            .env("VELO_DAEMON_BIN", "missing"),
        "strat logs --offline --source strategy --json",
    );
    assert!(output.status.success(), "{output:?}");
    let page: Value = serde_json::from_slice(&output.stdout).unwrap();
    let rows = page["data"]["entries"].as_array().unwrap();
    assert_eq!(rows.len(), expected.len());
    for (row, msg) in rows.iter().zip(expected) {
        assert_eq!(row["msg"], msg);
        assert_eq!(row["run_id"], id);
    }
}
