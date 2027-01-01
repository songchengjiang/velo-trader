// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;
use serde_json::Value;

#[test]
fn trials_start_clean_and_match_serial_replay() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(
        root.join("book.parquet"),
        include_bytes!("../../tests/fixtures/opt_l2.parquet"),
    )
    .unwrap();
    velo_command::test_project::write_test_strategy_project(root.join("fresh"), r#"
import { VeloStrategy } from "@velo/strategy-sdk";
const global = globalThis as any;
if (global.seen || Date.UTC(1970, 0, 1) !== 0) throw Error("prior global or clock");
if (new Date(0).getTime() !== 0) throw Error("explicit timestamp changed");
global.seen = true;
Date.UTC = () => -1;
class State { static times = new Set<number>(); }
let entered = false;
export default VeloStrategy({
  params: { bias: {type:"integer", default:1, min:1, max:20} },
  on_quote(ctx, q) {
    if (entered) return;
    entered = true;
    if (State.times.size || q.ts_event !== 1704083260000) throw Error("prior state or event time");
    State.times.add(q.ts_event);
    if (Math.random() !== 0.26642920868471265) throw Error("seed zero did not restart");
    for (let i = 0; i < ctx.params.bias; i++) Math.random();
    void ctx.trade.market({side:"BUY", amount:(ctx.params.bias * 0.001).toFixed(5), slippage_bps:250});
  }
});
"#).unwrap();

    let pool = WorkerBudget::new(3, 1, HostMemory::new(2048 * crate::budget::MIB));
    let run = |mode: &str, param: &str, extra: &[&str]| {
        let mut out = Vec::new();
        let code = crate::execute(
            [
                mode,
                "--funding-catalog",
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/short-funding"),
                "--parquet",
                "book.parquet",
                "--strategy",
                "fresh",
                "--from",
                "1704083260000",
                "--to",
                "1704083290000",
                "--return-bucket-ms",
                "1000",
                "--param",
                param,
                "--json",
            ]
            .into_iter()
            .chain(extra.iter().copied())
            .map(String::from)
            .collect(),
            root,
            Arc::default(),
            &mut out,
            &mut io::sink(),
            &pool,
            &mut Default::default(),
        )
        .unwrap();
        let json = String::from_utf8(out).unwrap();
        assert_eq!(code, 0, "{json}");
        assert!(json.ends_with('\n') && json.lines().count() == 1);
        json
    };
    // Compare the wire bytes, including all float digits, rankings and ledger entries.
    // Only the reported worker count differs. Check both a cold and a warm parallel job.
    let grid = "bias=1..20:1";
    let parallel = run("opt", grid, &["--jobs", "2"]);
    let serial = run("opt", grid, &["--jobs", "1"]);
    assert_eq!(parallel.replacen("\"jobs\":2", "\"jobs\":1", 1), serial);
    assert_eq!(parallel, run("opt", grid, &["--jobs", "2"]));

    let report: Value = serde_json::from_str(&parallel).unwrap();
    assert_eq!(report["completed_trials"], 20);
    assert!(report.get("profile").is_none());
    let window = serde_json::from_value(report["windows"]["train"].clone()).unwrap();
    for trial in report["trials"].as_array().unwrap() {
        let id = trial["trial_id"].as_u64().unwrap();
        assert_eq!(trial["params"]["bias"], id.to_string());
        let one = run("run", &format!("bias={id}"), &[]);
        // bt run and bt opt assign different strategy IDs, including attribution map keys.
        let one: Value =
            serde_json::from_str(&one.replace("VELO-BT-1", &format!("VELO-OPT-{id}-1"))).unwrap();
        let summary = serde_json::from_value(one["summary"].clone()).unwrap();
        let stats = serde_json::from_value(one["return_stats"].clone()).unwrap();
        let mut expected =
            build_window_metrics(&summary, Some(&stats), Decimal::from(10000), window).unwrap();
        let accounting = &one["summary"]["funding_catalog"];
        expected.ledger = Some(serde_json::from_value(accounting["ledger"].clone()).unwrap());
        expected.attribution = Some(accounting["attribution"].clone());
        expected.manifest = Some(accounting["manifest"].clone());
        assert!(expected.trades > 0, "missing fill for trial {id}");
        assert_eq!(
            trial["train"],
            serde_json::to_value(expected).unwrap(),
            "trial {id}"
        );
    }
}
