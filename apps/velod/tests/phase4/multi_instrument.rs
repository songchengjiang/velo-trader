use super::*;
use arrow_array::{BooleanArray, StringArray};
use serde_json::json;
use sha2::{Digest, Sha256};

mod boundaries;
mod funding;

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
    fs::write(root.join("alpha.ts"), SOURCE).unwrap();
    fs::write(root.join("run.json"),json!({"version":1,"data_dir":".","strategy":"alpha.ts","symbols":assets,"from":59000,"to":62000}).to_string()).unwrap();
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
        fs::write(root.path().join("alpha.ts"), strategy).unwrap();
        let output = background_command(velo_cli_bin())
            .args(["bt", "opt", "--manifest"])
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
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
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
    let path = root.path().join("alpha.ts");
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
    let opt = |args: &[&str], jobs: &str| {
        let out = background_command(velo_cli_bin())
            .args(["bt", "opt"])
            .args(args)
            .args(["--param", "qty=0.01,0.02", "--jobs", jobs, "--json"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{} {}",
            String::from_utf8_lossy(&out.stderr),
            String::from_utf8_lossy(&out.stdout)
        );
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["completed_trials"], 2, "{report}");
        report["trials"].clone()
    };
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
    for extra in [
        "--symbols",
        "--data-dir",
        "--strategy",
        "--balance",
        "--from",
        "--param",
    ] {
        assert!(
            !background_command(velo_runner_bin())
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
        fs::write(
            root.path().join("alpha.ts"),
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
fn btc_eth_replay_load_is_atomic_and_preserves_window_isolation() {
    use std::io::Write;
    let root = tempfile::tempdir().unwrap();
    dataset(root.path(), &["BTC", "ETH"]);
    let single = tempfile::tempdir().unwrap();
    dataset(single.path(), &["BTC"]);
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], Some(root.path()), &[]);
    let load = format!("replay load '{}'", root.path().display());
    daemon.cli(&load);
    let session = || {
        daemon
            .cli_command(&["--stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    };
    let mut first = session();
    let mut second = session();
    let send = |cli: &mut Child, expr: &str, event: &str| {
        writeln!(cli.stdin.as_mut().unwrap(), "{expr}").unwrap();
        daemon.event(event)
    };
    send(&mut first, "use ETH", "command_result");
    send(&mut second, "use BTC", "command_result");
    daemon.cli_error("replay load 'missing.json'", "invalid_replay_input");
    for (window, symbol) in [(&mut first, "ETH"), (&mut second, "BTC")] {
        let result = send(window, "query instrument", "command_result");
        assert_eq!(
            result["result"]["exchange"]["data"]["symbol"], symbol,
            "{result}"
        );
    }
    daemon.cli(&format!("replay load '{}'", single.path().display()));
    assert_eq!(
        send(&mut first, "buy 0.01", "command_error")["error"]["code"],
        "unknown_instrument"
    );
    assert_eq!(
        send(&mut second, "query instrument", "command_result")["result"]["exchange"]["data"]["symbol"],
        "BTC"
    );
    assert_eq!(
        send(
            &mut second,
            "use --clear\nquery instrument",
            "command_error"
        )["error"]["code"],
        "instrument_required"
    );
    for mut window in [first, second] {
        drop(window.stdin.take());
        assert_eq!(window.wait().unwrap().code(), Some(1));
    }
    daemon.cli_error("buy 0.01 for ETH", "unknown_instrument");
    daemon.cli(&format!(
        "replay load '{}'",
        root.path().join("run.json").display()
    ));
    let (_, empty) = daemon.cli("strat status");
    assert_eq!(empty["result"]["exchange"]["data"], json!([]));
    daemon.cli_error("strat start alpha --bind a=ETH,b=SOL", "unknown_instrument");
    daemon.cli_error(
        "strat start alpha --bind a=ETH,b=ETH-USD-PERP.HYPERLIQUID",
        "invalid_binding",
    );
    daemon.cli_error(
        "strat start alpha --bind a=ETH,b=BTC",
        "unsupported_binding",
    );
    daemon.cli("strat start alpha --bind ETH qty=0.02");
    daemon.cli("strat start alpha for BTC qty=0.02");
    daemon.cli_error(
        &format!("replay load '{}'", single.path().display()),
        "invalid_replay_input",
    );
    daemon.cli("use ETH");
    daemon.cli("replay start");
    daemon.cli_error(&load, "replay_already_running");
    let finished = daemon.event("replay_finished");
    assert_eq!(finished["summary"]["fills_count"], 2, "{finished}");
    let (_, all) = daemon.cli("query positions");
    assert_eq!(
        all["result"]["exchange"]["data"].as_array().unwrap().len(),
        2
    );
    for asset in ["BTC", "ETH"] {
        let (_, one) = daemon.cli(&format!("query positions for {asset}"));
        let p = &one["result"]["exchange"]["data"];
        assert_eq!(p.as_array().unwrap().len(), 1);
        assert_eq!(
            p[0]["instrument_id"],
            format!("{asset}-USD-PERP.HYPERLIQUID")
        );
        assert_eq!(
            p[0]["quantity"].as_str().unwrap().parse::<f64>().unwrap(),
            0.02
        );
    }
    daemon.stop();
}

#[test]
fn btc_eth_paper_two_runs_one_account() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("alpha.ts"), SOURCE).unwrap();
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(dir.path()),
        &[("VELO_PAPER_SIM", "1")],
    );
    for binding in ["for BTC", "--bind ETH"] {
        let (_, ev) = daemon.cli(&format!("strat start alpha {binding} qty=0.02"));
        let id = ev["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap();
        let run = daemon.strategy_until(id, |s| s["quotes_processed"].as_u64().unwrap_or(0) > 0);
        assert_eq!(run["params"]["qty"], "0.02");
        daemon.cli_error(
            &format!("handover {id} to alpha qty=2"),
            "invalid_strategy_parameters",
        );
        daemon.cli_error(
            &format!("handover {id} to alpha --bind a=BTC,b=ETH"),
            "unsupported_binding",
        );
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
    daemon.stop();
}
