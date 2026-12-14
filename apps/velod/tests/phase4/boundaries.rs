use super::*;
use std::io::Write;

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";

fn books(root: &Path, asset: &str, aliases: &[&str], rows: &[(i64, &str, &str)]) -> Value {
    let path = format!("{asset}.parquet");
    let file = root.join(&path);
    write_l2_parquet(&file, rows);
    let digest = format!("{:x}", Sha256::digest(fs::read(file).unwrap()));
    json!({
        "instrument_id":format!("{asset}-USD-PERP.HYPERLIQUID"), "aliases":aliases,
        "specs":[{"version":1,"from":0,"to":10000,"szDecimals":5}],
        "shards":[{"source":"l2_book","time_unit":"ms","path":path,"sha256":digest,
                   "from":1000,"to":10000}]
    })
}

fn catalog(root: &Path, entries: &[Value]) -> String {
    fs::write(
        root.join("catalog.json"),
        json!({"version":1,"instruments":entries}).to_string(),
    )
    .unwrap();
    format!("replay load '{}'", root.display())
}

fn window(daemon: &E2eDaemon) -> Child {
    daemon
        .cli_command(&["--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

fn send(daemon: &E2eDaemon, window: &mut Child, expr: &str, expected: &str) -> Value {
    writeln!(window.stdin.as_mut().unwrap(), "{expr}").unwrap();
    let reply = daemon.event(expected);
    if expected == "command_error" {
        reply["error"]["code"].clone()
    } else {
        reply["result"]["exchange"]["data"].clone()
    }
}

fn close(mut child: Child, exit: i32) {
    drop(child.stdin.take());
    assert_eq!(child.wait().unwrap().code(), Some(exit));
}

fn start_and_pause(daemon: &E2eDaemon) -> Value {
    daemon.cli("replay start");
    let deadline = Instant::now() + WAIT;
    while daemon.cli("replay status").1["result"]["exchange"]["data"]["frames"] == 0 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let paused = daemon.cli("replay pause").1["result"]["exchange"]["data"].clone();
    assert_eq!(paused["state"], "paused");
    assert_eq!(paused["time_ms"], 1000);
    paused
}

#[test]
fn replay_stale_window_cannot_trade_after_removal_or_alias_reuse() {
    let root = tempfile::tempdir().unwrap();
    dataset(root.path(), &["BTC", "ETH"]);
    let old = format!("replay load '{}'", root.path().display());
    let replacement = tempfile::tempdir().unwrap();
    let rows = [(1000, "49999", "50001"), (3000, "49999", "50001")];
    let mut btc = books(replacement.path(), "BTC", &["BTC", ETH], &rows);
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], Some(root.path()), &[]);
    daemon.cli(&old);
    let mut first = window(&daemon);
    let mut second = window(&daemon);
    let a = |cli: &mut Child, expr: &str| send(&daemon, cli, expr, "command_result");
    let reject = |cli: &mut Child, expr: &str| send(&daemon, cli, expr, "command_error");
    assert_eq!(a(&mut first, "use ETH")["instrument"], ETH);
    assert_eq!(a(&mut second, "use BTC")["instrument"], BTC);
    for aliases in [
        json!(["BTC", "XBT", ETH]),
        json!(["BTC", "XBT"]),
        json!(["BTC", "XBT", "ETH"]),
    ] {
        a(&mut second, &old);
        a(&mut first, "use ETH");
        btc["aliases"] = aliases;
        let load = catalog(replacement.path(), std::slice::from_ref(&btc));
        assert_eq!(a(&mut second, &load)["state"], "ready");
        assert_eq!(reject(&mut first, "query instrument"), "unknown_instrument");
        assert_eq!(
            reject(&mut first, &format!("use {ETH}")),
            "unknown_instrument"
        );
        assert_eq!(a(&mut second, "query instrument")["instrument"], BTC);
        let paused = start_and_pause(&daemon);
        assert_eq!(reject(&mut second, &old), "replay_already_running");
        assert_eq!(a(&mut second, "replay status"), paused);
        assert_eq!(reject(&mut first, "buy 0.01"), "unknown_instrument");
        assert_eq!(reject(&mut first, "sell 0.01"), "unknown_instrument");
        assert_eq!(a(&mut first, "query orders for XBT"), json!([]));
        assert_eq!(reject(&mut first, "query instrument"), "unknown_instrument");
        a(&mut second, "replay resume");
        let done = daemon.event("replay_finished");
        assert_eq!(done["status"]["time_ms"], 3000);
        assert_eq!(done["summary"]["fills_count"], 0);
        for target in ["orders", "history", "fills", "positions"] {
            assert_eq!(a(&mut second, &format!("query {target}")), json!([]));
        }
        assert_eq!(a(&mut first, "use BTC")["instrument"], BTC);
        assert_eq!(a(&mut first, "query instrument")["instrument"], BTC);
        a(&mut second, &old);
        a(&mut first, "use ETH");
        a(&mut second, &load);
        assert_eq!(reject(&mut first, "query instrument"), "unknown_instrument");
        assert_eq!(
            reject(&mut first, "use --clear\nquery instrument"),
            "instrument_required"
        );
        assert_eq!(reject(&mut first, "buy 0.01"), "instrument_required");
        assert_eq!(a(&mut first, "use XBT")["instrument"], BTC);
    }
    close(first, 1);
    close(second, 1);
    daemon.stop();
}

#[test]
fn replay_rejected_catalog_preserves_canonical_windows_and_mounted_strategy() {
    let old = tempfile::tempdir().unwrap();
    let bad = tempfile::tempdir().unwrap();
    let rows = [(1000, "49999", "50001"), (3000, "49999", "50001")];
    let mut btc = books(old.path(), "BTC", &[], &rows);
    let mut eth = books(
        old.path(),
        "ETH",
        &[],
        &[(1000, "2999", "3001"), (3000, "2999", "3001")],
    );
    let load = catalog(old.path(), &[btc.clone(), eth.clone()]);
    fs::write(old.path().join("alpha.ts"), SOURCE).unwrap();
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], Some(old.path()), &[]);
    daemon.cli(&load);
    let mut first = window(&daemon);
    let mut second = window(&daemon);
    let ok = |window: &mut Child, expr: &str| send(&daemon, window, expr, "command_result");
    ok(&mut first, &format!("use {ETH}"));
    ok(&mut second, &format!("use {BTC}"));
    let mut swap = books(bad.path(), "BTC", &["BTC", ETH], &rows);
    let attack = catalog(bad.path(), std::slice::from_ref(&swap));
    daemon.cli(&attack);
    for expr in ["query instrument", "buy 0.01"] {
        assert_eq!(
            send(&daemon, &mut first, expr, "command_error"),
            "unknown_instrument"
        );
    }
    assert_eq!(ok(&mut second, "query instrument")["instrument"], BTC);
    assert_eq!(ok(&mut second, "query fills"), json!([]));
    btc["aliases"] = json!(["BTC"]);
    eth["aliases"] = json!(["ETH"]);
    daemon.cli(&catalog(old.path(), &[btc, eth]));
    let conflicting = books(bad.path(), "ETH", &["ETH"], &rows);
    daemon.cli_error(
        &catalog(bad.path(), &[swap.clone(), conflicting]),
        "invalid_replay_input",
    );
    assert_eq!(ok(&mut first, "query instrument")["instrument"], ETH);
    assert_eq!(ok(&mut second, "query instrument")["instrument"], BTC);
    let run = ok(&mut first, "strat start alpha --bind ETH")[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = ok(&mut second, "replay status");
    for aliases in [json!(["BTC"]), json!(["BTC", "BTC"]), json!(["BTC", ETH])] {
        swap["aliases"] = aliases;
        let invalid = catalog(bad.path(), std::slice::from_ref(&swap));
        let start = Instant::now();
        daemon.cli_error(&invalid, "invalid_replay_input");
        assert!(start.elapsed() < Duration::from_secs(5));
        assert_eq!(ok(&mut second, "replay status"), before);
        assert_eq!(ok(&mut first, "query instrument")["instrument"], ETH);
        assert_eq!(ok(&mut second, "query instrument")["instrument"], BTC);
        let status = ok(&mut first, &format!("strat status {run}"));
        assert_eq!(status[0]["instrument_id"], ETH);
        assert_eq!(status[0]["state"], "running");
    }
    let paused = start_and_pause(&daemon);
    daemon.cli_error(&attack, "replay_already_running");
    assert_eq!(ok(&mut second, "replay status"), paused);
    ok(&mut first, "replay resume");
    assert_eq!(daemon.event("replay_finished")["summary"]["fills_count"], 1);
    assert_eq!(ok(&mut first, "query fills")[0]["instrument_id"], ETH);
    assert_eq!(ok(&mut second, "query fills"), json!([]));
    close(first, 1);
    close(second, 0);
    daemon.stop();
}

fn run_file(root: &Path, from: u64, to: u64, warmup: u64, assets: &[&str]) -> PathBuf {
    let file = root.join("run.json");
    fs::write(
        &file,
        json!({
            "version":1,"data_dir":".","strategy":"alpha.ts","symbols":assets,
            "from":from,"to":to,"warmup_ms":warmup
        })
        .to_string(),
    )
    .unwrap();
    file
}

fn optimize(file: &Path, split: &str) -> Value {
    let out = background_command(velo_cli_bin())
        .args(["bt", "opt", "--manifest"])
        .arg(file)
        .args([
            "--split",
            split,
            "--metric",
            "max_drawdown",
            "--param",
            "qty=0.01,0.10",
            "--top",
            "2",
            "--jobs",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["completed_trials"], 2, "{report}");
    assert_eq!(report["trials"][0]["params"]["qty"], "0.01", "{report}");
    report
}

fn metrics(report: &Value, window: &str) -> Vec<Value> {
    report["trials"]
        .as_array()
        .unwrap()
        .iter()
        .map(|trial| {
            let mut metrics = trial[window].clone();
            // The input digests and configured warmup differ by design.
            metrics.as_object_mut().unwrap().remove("manifest");
            json!([trial["params"], metrics])
        })
        .collect()
}

#[test]
fn warmup_does_not_trade_or_change_validation_and_holdout_ranking() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let strategy = SOURCE.replace("0.05","0.10").replace("if (sent) return;",
        r#"if (sent || (Number(ctx.params.qty) > 0.01 && q.instrument_id.startsWith("BTC"))) return;"#);
    fs::write(root.join("alpha.ts"), strategy).unwrap();
    let assets = ["BTC", "ETH"];
    let mut baseline = None;
    for (warmup, perturb) in [(0, false), (0, true), (1000, false), (1000, true)] {
        let mut entries = vec![];
        for asset in assets {
            let rows: Vec<_> = [
                3100, 3900, 4100, 4900, 5100, 5200, 5300, 5400, 6100, 6900, 7100, 7900, 8000,
            ]
            .into_iter()
            .map(|t| match asset {
                "BTC" if perturb && t == 5300 => (t, "39999", "40001"),
                "BTC" => (t, "49999", "50001"),
                _ => (t, "2999", "3001"),
            })
            .collect();
            entries.push(books(root, asset, &[asset], &rows));
        }
        catalog(root, &entries);
        let file = run_file(root, 6000, 8000, warmup, &assets);
        let run = run_headless_backtest_json(&[
            "--manifest",
            file.to_str().unwrap(),
            "--return-bucket-ms",
            "100",
        ]);
        assert_eq!(run["manifest"]["from"], 6000);
        assert_eq!(run["summary"]["start_time_ms"], 6100);
        assert_eq!(run["summary"]["end_time_ms"], 7900);
        assert_eq!(run["summary"]["fill_count"], 2);
        let ledger = run["ledger"].as_array().unwrap();
        assert!(
            ledger
                .iter()
                .all(|e| (6000000000..8000000000).contains(&e["time_ns"].as_u64().unwrap()))
        );
        assert_eq!(
            ledger
                .iter()
                .filter(|e| e.get("fill").is_some() && e["time_ns"] == 6900000000u64)
                .count(),
            2
        );
        let opt = optimize(&run_file(root, 4000, 8000, warmup, &assets), "50/50");
        assert_eq!(
            opt["windows"]["validate"],
            json!({"from_ms":6000,"to_ms":8000})
        );
        assert_eq!(opt["trials"][0]["validate"]["max_drawdown"], "0.30501");
        let result = json!([
            run["summary"],
            run["strategies"],
            run["ledger"],
            run["return_stats"],
            metrics(&opt, "validate")
        ]);
        assert_eq!(
            &result,
            baseline.get_or_insert_with(|| result.clone()),
            "warmup={warmup} perturb={perturb}"
        );
    }
    // The disturbance is inside both pre-rolls, before validation and holdout.
    let holdout = |perturb| {
        let entries: Vec<_> = assets
            .iter()
            .map(|&asset| {
                let rows: Vec<_> = [3100, 4100, 4200, 4300, 4400, 5100, 5900, 6100, 6900]
                    .into_iter()
                    .map(|t| match asset {
                        "BTC" if perturb && t == 4300 => (t, "39999", "40001"),
                        "BTC" => (t, "49999", "50001"),
                        _ => (t, "2999", "3001"),
                    })
                    .collect();
                books(root, asset, &[asset], &rows)
            })
            .collect();
        catalog(root, &entries);
        let opt = optimize(&run_file(root, 4000, 8000, 2000, &assets), "25/25/50");
        assert_eq!(opt["holdout_completed_trials"], 2);
        assert_eq!(opt["windows"]["holdout"]["from_ms"], 6000);
        metrics(&opt, "holdout")
    };
    assert_eq!(holdout(false), holdout(true));
}

#[test]
fn catalog_on_start_uses_each_backtest_and_opt_window_open_for_latency() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rows: Vec<_> = [900, 1000, 1050, 1100, 1200, 1250, 1300]
        .into_iter()
        .map(|t| (t, "49999", "50001"))
        .collect();
    let mut btc = books(root, "BTC", &["BTC"], &rows);
    btc["shards"][0]["from"] = json!(900);
    catalog(root, &[btc]);
    fs::write(
        root.join("alpha.ts"),
        r#"
export default {
  params: { qty: {type:"decimal", default:"0.01", min:"0.001", max:"0.10"} },
  on_start(ctx) {
    void ctx.trade.limit({side:"BUY",amount:ctx.params.qty,price:"50001"});
  }
};"#,
    )
    .unwrap();
    let check_order = |report: &Value, decision_ms: u64, fill_ms: u64| {
        let ledger = report["ledger"].as_array().unwrap();
        for (event, expected_ms) in [
            ("Initialized", decision_ms),
            ("Submitted", fill_ms),
            ("Filled", fill_ms),
        ] {
            let times: Vec<_> = ledger
                .iter()
                .filter(|e| e["event"] == event)
                .map(|e| e["time_ns"].as_u64().unwrap())
                .collect();
            assert_eq!(times, [expected_ms * 1_000_000], "{event} {report}");
        }
    };
    for (latency, expected_ms) in [(0, 1050), (100, 1100)] {
        for warmup in [0, 100] {
            let file = run_file(root, 1000, 1400, warmup, &["BTC"]);
            let mut run: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
            run["latency_ms"] = json!(latency);
            fs::write(&file, run.to_string()).unwrap();
            check_order(
                &run_headless_backtest_json(&["--manifest", file.to_str().unwrap()]),
                1000,
                expected_ms,
            );
            let opt = optimize(&file, "50/50");
            for trial in opt["trials"].as_array().unwrap() {
                check_order(&trial["train"], 1000, expected_ms);
                check_order(&trial["validate"], 1200, expected_ms + 200);
            }
        }
    }
}

#[test]
fn warmup_initializes_indicators_before_exact_open_and_excludes_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let btc = books(
        root,
        "BTC",
        &["BTC"],
        &[
            (5000, "49999", "50001"),
            (5999, "49999", "50001"),
            (6000, "49999", "50001"),
            (6900, "49999", "50001"),
            (8000, "29999", "30001"),
            (8001, "19999", "20001"),
        ],
    );
    catalog(root, &[btc]);
    let path = root.join("alpha.ts");
    fs::write(
        &path,
        r#"
import { Indicators, VeloIndicator, VeloStrategy } from "@velo/strategy-sdk";
const count = VeloIndicator({
  inputs: { primary: { type: "quote" } },
  create() { let n = 0; return { update() { return ++n; } }; }
});
export default VeloStrategy({
  indicators: { ema: Indicators.ema({period:3,input:"quote",priceType:"MID"}), count:count() },
  on_quote(ctx,q) {
    ctx.log(String(q.ts_event));
    if (ctx.indicators.ema.read()?.value === 50000 && ctx.indicators.count.read() === 3)
      void ctx.trade.market({side:"BUY",amount:"0.01"});
  }
});"#,
    )
    .unwrap();
    let run = |warmup, chunk| {
        run_headless_backtest_json(&[
            "--data-dir",
            root.to_str().unwrap(),
            "--strategy",
            path.to_str().unwrap(),
            "--bind",
            "BTC",
            "--from",
            "6000",
            "--to",
            "8000",
            "--warmup-ms",
            warmup,
            "--chunk-frames",
            chunk,
        ])
    };
    let cold = run("0", "1");
    assert_eq!(cold["summary"]["fill_count"], 0);
    for chunk in ["1", "100"] {
        let warm = run("1000", chunk);
        assert_eq!(warm["summary"]["frames"], 2, "{warm}");
        assert_eq!(
            warm["strategies"][0]["recent_logs"],
            json!(["6000000000", "6900000000"])
        );
        assert_eq!(warm["summary"]["fill_count"], 1, "{warm}");
        assert_eq!(warm["summary"]["max_drawdown"], "0.270005");
        assert_eq!(warm["summary"]["pending_unsubmitted_commands"], 0);
        let ledger = warm["ledger"].as_array().unwrap();
        assert_eq!(
            ledger.first().unwrap()["time_ns"],
            6000000000u64,
            "{ledger:?}"
        );
        assert_eq!(
            ledger.iter().find(|e| e.get("fill").is_some()).unwrap()["time_ns"],
            6900000000u64
        );
    }
    let file = run_file(root, 6000, 8000, 1000, &["BTC"]);
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], Some(root), &[]);
    daemon.cli(&format!("replay load '{}'", file.display()));
    daemon.cli("strat start alpha --bind BTC");
    daemon.cli("replay start");
    let done = daemon.event("replay_finished");
    assert_eq!(done["status"]["frames"], 2, "{done}");
    assert_eq!(done["summary"]["fills_count"], 1, "{done}");
    daemon.stop();

    fs::write(
        &path,
        r#"
import { Indicators, VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  indicators:{ ema: Indicators.ema({period:2,input:"quote",priceType:"MID"}) },
  on_start(ctx) {
    ctx.log(String(ctx.indicators.ema.read()?.value));
    void ctx.trade.limit({side:"BUY",amount:"0.01",price:"50001"});
  }
});"#,
    )
    .unwrap();
    let started = run("1000", "1");
    assert_eq!(started["strategies"][0]["recent_logs"], json!(["50000"]));
    assert_eq!(started["summary"]["fill_count"], 1, "{started}");
    assert!(
        started["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .all(|event| event["time_ns"].as_u64().unwrap() >= 6000000000)
    );
}
