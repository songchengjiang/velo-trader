use super::*;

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

fn catalog(root: &Path, entries: &[Value]) {
    fs::write(
        root.join("catalog.json"),
        json!({"version":1,"instruments":entries}).to_string(),
    )
    .unwrap();
}

fn run_file(root: &Path, from: u64, to: u64, warmup: u64, assets: &[&str]) -> PathBuf {
    let file = root.join("run.json");
    fs::write(
        &file,
        json!({
            "version":1,"data_dir":".","strategy":"alpha","symbols":assets,
            "from":from,"to":to,"warmup_ms":warmup
        })
        .to_string(),
    )
    .unwrap();
    file
}

fn optimize(file: &Path, split: &str) -> Value {
    let out = background_command(velo_cli_bin())
        .args(["strat", "bt", "opt", "--manifest"])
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
    velo_command::test_project::write_test_strategy_project(root.join("alpha"), strategy).unwrap();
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
    velo_command::test_project::write_test_strategy_project(
        root.join("alpha"),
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
    let path = root.join("alpha");
    velo_command::test_project::write_test_strategy_project(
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
            json!(["6000", "6900"])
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

    velo_command::test_project::write_test_strategy_project(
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
