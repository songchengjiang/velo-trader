// Synthetic fundingHistory proves settlement before the short BTC windows.
const FUNDING_CATALOG: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../crates/replay/tests/fixtures/short-funding"
);

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use serde_json::Value;

const T0: u64 = 1_704_083_260_000;

fn velo_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velo"))
}

fn runner_bin() -> PathBuf {
    let bin = velo_bin().with_file_name(format!("velo-runner{}", std::env::consts::EXE_SUFFIX));
    assert!(
        bin.is_file(),
        "Expected {} next to velo; run `cargo build --locked --workspace --bins`",
        bin.display()
    );
    bin
}

fn fixture_parquet() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/opt_l2.parquet");
    assert!(path.is_file(), "Missing fixture {}", path.display());
    path
}

#[test]
fn backtest_opt_deterministic_parallel_and_strict_holdout_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("directional_bias.ts");
    fs::write(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let entered = false;
export default VeloStrategy({
  params: {
    bias: { type: "integer", default: 1, min: -10, max: 10 },
  },
  on_quote(ctx, _q) {
    if (entered) return;
    entered = true;
    const b = ctx.params.bias as number;
    if (b > 0) {
      void ctx.trade.market({ side: "BUY", amount: (b * 0.01).toFixed(5) });
    } else if (b < 0) {
      void ctx.trade.market({ side: "SELL", amount: (Math.abs(b) * 0.01).toFixed(5) });
    }
  },
});
"#,
    )
    .unwrap();

    let parquet = fixture_parquet();
    let from_s = T0.to_string();
    let to_s = (T0 + 30_000).to_string();

    let run_opt = |alias: &str, jobs: &str, extra: &[&str]| -> Value {
        let out = Command::new(velo_bin())
            .env("VELO_RUNNER", runner_bin())
            .args([
                alias,
                "opt",
                "--funding-catalog",
                FUNDING_CATALOG,
                "--parquet",
                parquet.to_str().unwrap(),
                "--from",
                &from_s,
                "--to",
                &to_s,
                "--strategy",
                strat.to_str().unwrap(),
                "--param",
                "bias=3,2,1,-5",
                "--split",
                "60/20/20",
                "--metric",
                "net_pnl",
                "--return-bucket-ms",
                "1000",
                "--top",
                "2",
                "--jobs",
                jobs,
                "--json",
            ])
            .args(extra)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "velo {alias} opt --jobs {jobs} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };

    let report_j1 = run_opt("backtest", "1", &[]);
    let report_j2 = run_opt("bt", "2", &[]);

    assert_eq!(report_j1["status"], "completed");
    assert_eq!(report_j1["selection_window"], "validate");
    assert_eq!(report_j1["metric"], "net_pnl");
    assert_eq!(report_j1["total_trials"], 4);
    assert_eq!(report_j1["completed_trials"], 4);
    assert_eq!(report_j1["failed_trials"], 0);
    assert_eq!(report_j1["trials"][0]["train"]["funding_cashflow"], "0");
    assert_eq!(
        report_j1["trials"][0]["train"]["manifest"]["funding"],
        "required"
    );
    let no_clock = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args(["bt", "opt", "--parquet"])
        .arg(&parquet)
        .args(["--from", &from_s, "--to", &to_s, "--strategy"])
        .arg(&strat)
        .args(["--param", "bias=1,2", "--jobs", "2", "--json"])
        .output()
        .unwrap();
    assert!(!no_clock.status.success());
    let rejected: Value = serde_json::from_slice(&no_clock.stdout).unwrap();
    assert_eq!(rejected["completed_trials"], 0);
    assert_eq!(rejected["top_trials"], serde_json::json!([]));
    assert!(rejected.to_string().contains("1704081600000"));
    assert_eq!(report_j1["windows"]["train"]["from_ms"], T0);
    assert_eq!(report_j1["windows"]["train"]["to_ms"], T0 + 18_000);
    assert_eq!(report_j1["windows"]["validate"]["from_ms"], T0 + 18_000);
    assert_eq!(report_j1["windows"]["validate"]["to_ms"], T0 + 24_000);
    assert_eq!(report_j1["windows"]["holdout"]["from_ms"], T0 + 24_000);
    assert_eq!(report_j1["windows"]["holdout"]["to_ms"], T0 + 30_000);
    assert_eq!(report_j1["sharpe_methodology"]["bucket_ms"], 1000);
    assert_eq!(
        report_j1["sharpe_methodology"]["basis"],
        "24x7_365d_fixed_bucket_returns_zero_filled_gaps"
    );
    assert_eq!(
        report_j1["sharpe_methodology"]["gap_handling"],
        "carry_forward_zero_return_buckets"
    );
    assert_eq!(
        report_j1["calmar_methodology"]["basis"],
        "linearized_365d_annualized_return_over_peak_relative_drawdown_pct"
    );
    assert_eq!(report_j1["holdout_trials"], 2);
    assert_eq!(report_j1["holdout_completed_trials"], 2);
    assert_eq!(report_j1["holdout_failed_trials"], 0);

    // Deterministic ranking and metrics must be identical across --jobs 1 and --jobs 2
    assert_eq!(report_j1["trials"], report_j2["trials"]);
    assert_eq!(report_j1["top_trials"], report_j2["top_trials"]);

    let trials = report_j1["trials"].as_array().unwrap();
    assert_eq!(trials.len(), 4);
    let ranked_biases: Vec<&str> = trials
        .iter()
        .map(|t| t["params"]["bias"].as_str().unwrap())
        .collect();
    // Validate window rises (120 -> 130): long 3 > long 2 > long 1 > short -5.
    // Holdout window crashes (130 -> 100), so bias=-5 WOULD crush holdout,
    // yet strict holdout isolation ensures it is NOT selected or evaluated on holdout!
    assert_eq!(ranked_biases, vec!["3", "2", "1", "-5"]);

    // Top 2 trials have holdout populated; non-top trials strictly have holdout == null
    assert!(trials[0]["holdout"].is_object(), "rank 1 must have holdout");
    assert_eq!(trials[0]["holdout_status"], "completed");
    assert!(trials[0]["holdout_error"].is_null());
    assert!(trials[1]["holdout"].is_object(), "rank 2 must have holdout");
    assert_eq!(trials[1]["holdout_status"], "completed");
    assert!(trials[1]["holdout_error"].is_null());
    assert!(
        trials[2]["holdout"].is_null(),
        "rank 3 must NOT be evaluated on holdout: {}",
        trials[2]
    );
    assert!(trials[2]["holdout_status"].is_null());
    assert!(
        trials[3]["holdout"].is_null(),
        "rank 4 (holdout-favored short) must NOT be evaluated on holdout: {}",
        trials[3]
    );
    assert!(trials[3]["holdout_status"].is_null());
    assert!(
        trials[0]["validate"]["sharpe"]
            .as_f64()
            .is_some_and(f64::is_finite),
        "expected finite validate sharpe with 1s buckets: {}",
        trials[0]["validate"]
    );

    let top_trials = report_j1["top_trials"].as_array().unwrap();
    assert_eq!(top_trials.len(), 2);
    assert_eq!(top_trials[0]["params"]["bias"], "3");
    assert_eq!(top_trials[1]["params"]["bias"], "2");

    // Human-readable output (without --json) includes summary table and Sharpe methodology
    let human = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args([
            "backtest",
            "opt",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "bias=1..3:1",
            "--split",
            "60/20/20",
            "--return-bucket-ms",
            "1000",
            "--top",
            "2",
            "--jobs",
            "2",
        ])
        .output()
        .unwrap();
    assert!(
        human.status.success(),
        "human opt failed: stderr={}",
        String::from_utf8_lossy(&human.stderr)
    );
    let human_out = String::from_utf8(human.stdout).unwrap();
    assert!(
        human_out.contains("Parameter Optimization Summary (completed)"),
        "{human_out}"
    );
    assert!(
        human_out.contains("24x7_365d_fixed_bucket_returns_zero_filled_gaps"),
        "{human_out}"
    );
    assert!(
        human_out.contains("linearized_365d_annualized_return_over_peak_relative_drawdown_pct"),
        "{human_out}"
    );
}

#[test]
fn backtest_opt_isolates_faulting_trial_while_siblings_succeed() {
    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("faulting_param.ts");
    fs::write(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let entered = false;
export default VeloStrategy({
  params: {
    mode: { type: "string", default: "good_low", enum: ["good_low", "good_high", "boom"] },
  },
  on_quote(ctx, _q) {
    if (ctx.params.mode === "boom") {
      throw new Error("intentional_trial_fault");
    }
    if (entered) return;
    entered = true;
    const amt = ctx.params.mode === "good_high" ? "0.03000" : "0.01000";
    void ctx.trade.market({ side: "BUY", amount: amt });
  },
});
"#,
    )
    .unwrap();

    let parquet = fixture_parquet();
    let out = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args([
            "backtest",
            "opt",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 18_000).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "mode=good_low,boom,good_high",
            "--jobs",
            "2",
            "--top",
            "2",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "opt should succeed when sibling trials complete: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["status"], "completed");
    assert_eq!(report["total_trials"], 3);
    assert_eq!(report["completed_trials"], 2);
    assert_eq!(report["failed_trials"], 1);

    let trials = report["trials"].as_array().unwrap();
    assert_eq!(trials[0]["params"]["mode"], "good_high");
    assert_eq!(trials[0]["status"], "completed");
    assert_eq!(trials[1]["params"]["mode"], "good_low");
    assert_eq!(trials[1]["status"], "completed");
    assert_eq!(trials[2]["params"]["mode"], "boom");
    assert_eq!(trials[2]["status"], "failed");
    assert!(
        trials[2]["error"]
            .as_str()
            .is_some_and(|e| e.contains("intentional_trial_fault")),
        "expected fault message preserved: {}",
        trials[2]
    );
    assert_eq!(report["top_trials"].as_array().unwrap().len(), 2);
}

#[test]
fn cli_surface_preserves_option_a_and_validates_opt_guards() {
    let parquet = fixture_parquet();
    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("dummy.ts");
    fs::write(&strat, "export default {};\n").unwrap();

    // 1. Top-level `velo opt` MUST NOT be accepted (Option A: unified under `velo backtest` / `velo bt`)
    let top_opt = Command::new(velo_bin())
        .args([
            "opt",
            "--parquet",
            parquet.to_str().unwrap(),
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "a=1",
        ])
        .output()
        .unwrap();
    assert!(
        !top_opt.status.success(),
        "top-level `velo opt` must be rejected under Option A"
    );

    // 2. `velo backtest --help` and `velo bt --help` document both `run` and `opt`
    for alias in ["backtest", "bt"] {
        let help = Command::new(velo_bin())
            .args([alias, "--help"])
            .output()
            .unwrap();
        assert!(help.status.success());
        let text = String::from_utf8(help.stdout).unwrap();
        assert!(
            text.contains("backtest run") && text.contains("backtest opt"),
            "{text}"
        );
        assert!(text.contains("bt run") && text.contains("bt opt"), "{text}");

        let opt_help = Command::new(velo_bin())
            .args([alias, "opt", "--help"])
            .output()
            .unwrap();
        assert!(opt_help.status.success());
        let opt_text = String::from_utf8(opt_help.stdout).unwrap();
        assert!(
            opt_text.contains("--max-trials") && opt_text.contains("--split"),
            "{opt_text}"
        );
    }

    // 3. Reject multiple --strategy arguments
    let multi_strat = Command::new(velo_bin())
        .args([
            "backtest",
            "opt",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 10_000).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "a=1",
        ])
        .output()
        .unwrap();
    assert!(!multi_strat.status.success());
    assert!(
        String::from_utf8_lossy(&multi_strat.stderr).contains("single --strategy"),
        "stderr={}",
        String::from_utf8_lossy(&multi_strat.stderr)
    );

    // 4. Reject grid exceeding --max-trials before spawning
    let over_limit = Command::new(velo_bin())
        .args([
            "backtest",
            "opt",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 10_000).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "a=1..10:1",
            "--max-trials",
            "5",
        ])
        .output()
        .unwrap();
    assert!(!over_limit.status.success());
    assert!(
        String::from_utf8_lossy(&over_limit.stderr).contains("--max-trials"),
        "stderr={}",
        String::from_utf8_lossy(&over_limit.stderr)
    );
}

#[test]
fn holdout_total_and_partial_failures_report_explicit_status_exit_code_and_human_output() {
    let dir = tempfile::tempdir().unwrap();
    let holdout_start_ns = (T0 + 24_000) * 1_000_000;

    // 1. Total holdout failure: every top-K trial throws only in the holdout window.
    let total_strat = dir.path().join("total_holdout_fail.ts");
    fs::write(
        &total_strat,
        format!(
            r#"
import {{ VeloStrategy }} from "@velo/strategy-sdk";

const HOLDOUT_START_NS = {holdout_start_ns}n;
let entered = false;
export default VeloStrategy({{
  params: {{
    bias: {{ type: "integer", default: 1, min: 1, max: 3 }},
  }},
  on_quote(ctx, q) {{
    if (BigInt(q.ts_event) >= HOLDOUT_START_NS) {{
      throw new Error("holdout_only_boom");
    }}
    if (entered) return;
    entered = true;
    const b = ctx.params.bias as number;
    void ctx.trade.market({{ side: "BUY", amount: (b * 0.01).toFixed(5) }});
  }},
}});
"#
        ),
    )
    .unwrap();

    let parquet = fixture_parquet();
    let from_s = T0.to_string();
    let to_s = (T0 + 30_000).to_string();

    let total_json_out = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args([
            "backtest",
            "opt",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            total_strat.to_str().unwrap(),
            "--param",
            "bias=1,2,3",
            "--split",
            "60/20/20",
            "--top",
            "2",
            "--jobs",
            "2",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        total_json_out.status.code(),
        Some(1),
        "total holdout failure must exit 1: stdout={} stderr={}",
        String::from_utf8_lossy(&total_json_out.stdout),
        String::from_utf8_lossy(&total_json_out.stderr)
    );
    let total_json: Value = serde_json::from_slice(&total_json_out.stdout).unwrap();
    assert_eq!(total_json["status"], "holdout_failed");
    assert_eq!(total_json["completed_trials"], 3);
    assert_eq!(total_json["failed_trials"], 0);
    assert_eq!(total_json["holdout_trials"], 2);
    assert_eq!(total_json["holdout_completed_trials"], 0);
    assert_eq!(total_json["holdout_failed_trials"], 2);
    let top = total_json["top_trials"].as_array().unwrap();
    assert_eq!(top.len(), 2);
    assert_eq!(top[0]["params"]["bias"], "3");
    assert_eq!(top[1]["params"]["bias"], "2");
    for t in top {
        assert_eq!(t["status"], "completed");
        assert!(t["error"].is_null());
        assert!(t["holdout"].is_null());
        assert_eq!(t["holdout_status"], "failed");
        assert!(
            t["holdout_error"]
                .as_str()
                .is_some_and(|e| e.contains("holdout_only_boom")),
            "expected holdout_error: {t}"
        );
    }

    let total_human_out = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args([
            "backtest",
            "opt",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            total_strat.to_str().unwrap(),
            "--param",
            "bias=1,2,3",
            "--split",
            "60/20/20",
            "--top",
            "2",
            "--jobs",
            "2",
        ])
        .output()
        .unwrap();
    assert_eq!(total_human_out.status.code(), Some(1));
    let total_human = String::from_utf8(total_human_out.stdout).unwrap();
    assert!(
        total_human.contains("Parameter Optimization Summary (holdout_failed)"),
        "{total_human}"
    );
    assert!(total_human.contains("FAILED"), "{total_human}");
    assert!(
        total_human.contains("Holdout Failures (2)"),
        "{total_human}"
    );
    assert!(total_human.contains("holdout_only_boom"), "{total_human}");

    // 2. Partial holdout failure: rank 1 succeeds in holdout, rank 2 throws only in holdout.
    let partial_strat = dir.path().join("partial_holdout_fail.ts");
    fs::write(
        &partial_strat,
        format!(
            r#"
import {{ VeloStrategy }} from "@velo/strategy-sdk";

const HOLDOUT_START_NS = {holdout_start_ns}n;
let entered = false;
export default VeloStrategy({{
  params: {{
    bias: {{ type: "integer", default: 1, min: 1, max: 3 }},
  }},
  on_quote(ctx, q) {{
    const b = ctx.params.bias as number;
    if (BigInt(q.ts_event) >= HOLDOUT_START_NS && b === 2) {{
      throw new Error("partial_holdout_boom");
    }}
    if (entered) return;
    entered = true;
    void ctx.trade.market({{ side: "BUY", amount: (b * 0.01).toFixed(5) }});
  }},
}});
"#
        ),
    )
    .unwrap();

    let partial_json_out = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args([
            "backtest",
            "opt",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            partial_strat.to_str().unwrap(),
            "--param",
            "bias=1,2,3",
            "--split",
            "60/20/20",
            "--top",
            "2",
            "--jobs",
            "2",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(partial_json_out.status.code(), Some(1));
    let partial_json: Value = serde_json::from_slice(&partial_json_out.stdout).unwrap();
    assert_eq!(partial_json["status"], "completed_with_holdout_failures");
    assert_eq!(partial_json["holdout_trials"], 2);
    assert_eq!(partial_json["holdout_completed_trials"], 1);
    assert_eq!(partial_json["holdout_failed_trials"], 1);
    let ptop = partial_json["top_trials"].as_array().unwrap();
    assert_eq!(ptop[0]["params"]["bias"], "3");
    assert_eq!(ptop[0]["holdout_status"], "completed");
    assert!(ptop[0]["holdout"].is_object());
    assert!(ptop[0]["holdout_error"].is_null());
    assert_eq!(ptop[1]["params"]["bias"], "2");
    assert_eq!(ptop[1]["holdout_status"], "failed");
    assert!(ptop[1]["holdout"].is_null());
    assert!(
        ptop[1]["holdout_error"]
            .as_str()
            .is_some_and(|e| e.contains("partial_holdout_boom")),
        "expected holdout_error: {}",
        ptop[1]
    );

    let partial_human_out = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args([
            "backtest",
            "opt",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            partial_strat.to_str().unwrap(),
            "--param",
            "bias=1,2,3",
            "--split",
            "60/20/20",
            "--top",
            "2",
            "--jobs",
            "2",
        ])
        .output()
        .unwrap();
    assert_eq!(partial_human_out.status.code(), Some(1));
    let partial_human = String::from_utf8(partial_human_out.stdout).unwrap();
    assert!(
        partial_human.contains("Parameter Optimization Summary (completed_with_holdout_failures)"),
        "{partial_human}"
    );
    assert!(
        partial_human.contains("Holdout Failures (1)"),
        "{partial_human}"
    );
    assert!(
        partial_human.contains("partial_holdout_boom"),
        "{partial_human}"
    );
}

#[test]
fn empty_validation_window_fails_trial_instead_of_ranking_winner() {
    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("simple.ts");
    fs::write(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  params: {
    bias: { type: "integer", default: 1, min: 1, max: 2 },
  },
  on_quote() {},
});
"#,
    )
    .unwrap();

    // Fixture has 30 frames in [T0, T0 + 30_000). Using [T0, T0 + 100_000) with --split 50/50
    // gives train=[T0, T0 + 50_000) (30 frames) and validate=[T0 + 50_000, T0 + 100_000) (0 frames).
    let parquet = fixture_parquet();
    let out = Command::new(velo_bin())
        .env("VELO_RUNNER", runner_bin())
        .args([
            "backtest",
            "opt",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 100_000).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "bias=1,2",
            "--split",
            "50/50",
            "--jobs",
            "2",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "empty validation window must fail instead of ranking a winner: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["status"], "failed");
    assert_eq!(report["completed_trials"], 0);
    assert_eq!(report["failed_trials"], 2);
    assert!(report["top_trials"].as_array().unwrap().is_empty());
    for trial in report["trials"].as_array().unwrap() {
        assert_eq!(trial["status"], "failed");
        assert!(
            trial["error"]
                .as_str()
                .is_some_and(|e| e.contains("window contained zero market frames")),
            "expected zero-frame error: {trial}"
        );
    }
}

#[test]
fn incompatible_legacy_runner_missing_peak_drawdown_pct_fails_cleanly() {
    let temp = tempfile::tempdir().unwrap();
    let strat = temp.path().join("dummy.ts");
    fs::write(&strat, "export default {};\n").unwrap();
    let payload_file = temp.path().join("legacy_runner_output.json");
    let legacy_json = serde_json::json!({
        "status": "completed",
        "summary": {
            "start_time_ms": T0,
            "end_time_ms": T0 + 10_000,
            "frames": 10,
            "initial_balance": "100.00000000 USDC",
            "final_balance": "200.00000000 USDC",
            "final_equity": "200.00000000 USDC",
            "realized_pnl": "100",
            "unrealized_pnl": "0",
            "total_fees": "0",
            "fill_count": 2,
            "max_drawdown": "40",
            "pending_unsubmitted_commands": 0
        },
        "strategies": [],
        "return_stats": {
            "bucket_ms": 1000,
            "sample_count": 10,
            "mean_return": 0.05,
            "std_dev": 0.02,
            "annualization_periods_per_year": 31536000.0,
            "sharpe": 10.0,
            "sharpe_unavailable_reason": null
        }
    });
    fs::write(&payload_file, serde_json::to_string(&legacy_json).unwrap()).unwrap();

    #[cfg(windows)]
    let wrapper = {
        let p = temp.path().join("legacy_runner.cmd");
        fs::write(
            &p,
            format!("@echo off\r\ntype \"{}\"\r\n", payload_file.display()),
        )
        .unwrap();
        p
    };
    #[cfg(unix)]
    let wrapper = {
        use std::os::unix::fs::PermissionsExt;
        let p = temp.path().join("legacy_runner.sh");
        fs::write(
            &p,
            format!("#!/bin/sh\ncat \"{}\"\n", payload_file.display()),
        )
        .unwrap();
        let mut perms = fs::metadata(&p).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&p, perms).unwrap();
        p
    };

    let out = Command::new(velo_bin())
        .env("VELO_RUNNER", &wrapper)
        .args([
            "backtest",
            "opt",
            "--parquet",
            fixture_parquet().to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 10_000).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "bias=1",
            "--metric",
            "calmar",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "legacy runner missing peak_drawdown_pct must fail with exit 1: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["status"], "failed");
    assert_eq!(report["completed_trials"], 0);
    assert_eq!(report["failed_trials"], 1);
    let trial = &report["trials"][0];
    assert_eq!(trial["status"], "failed");
    assert!(
        trial["error"]
            .as_str()
            .is_some_and(|e| e.contains("missing peak_drawdown_pct")),
        "expected incompatible runner diagnostic: {trial}"
    );
}

#[cfg(windows)]
mod windows_ctrl_c_descendant_pipe {
    use std::{
        env,
        fs::{self, File},
        io,
        os::windows::process::CommandExt,
        path::PathBuf,
        process::{Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    use windows_sys::{
        Win32::{
            Foundation::{CloseHandle, STILL_ACTIVE},
            System::{
                Console::{CTRL_C_EVENT, GenerateConsoleCtrlEvent, SetConsoleCtrlHandler},
                Threading::{
                    CREATE_NO_WINDOW, GetExitCodeProcess, OpenProcess,
                    PROCESS_QUERY_LIMITED_INFORMATION,
                },
            },
        },
        core::BOOL,
    };

    use super::{T0, fixture_parquet, velo_bin};

    unsafe extern "system" fn driver_ignore_ctrl_c(ctrl_type: u32) -> BOOL {
        if ctrl_type == CTRL_C_EVENT { 1 } else { 0 }
    }

    fn is_pid_alive(pid: u32) -> bool {
        // SAFETY: Querying process status with minimal `PROCESS_QUERY_LIMITED_INFORMATION` right.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return false;
        }
        let mut exit_code = 0u32;
        // SAFETY: `handle` is valid and `exit_code` is writable.
        let ok = unsafe { GetExitCodeProcess(handle, &mut exit_code) };
        // SAFETY: Closing owned handle.
        unsafe {
            CloseHandle(handle);
        }
        ok != 0 && exit_code == STILL_ACTIVE as u32
    }

    #[test]
    fn ctrl_c_terminates_descendant_holding_output_pipes_without_hanging() {
        let current_exe = env::current_exe().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let ready_file = temp.path().join("ready");
        let pid_file = temp.path().join("descendant_pid.txt");
        let exit_file = temp.path().join("exit_code.txt");
        let stdout_file = temp.path().join("stdout.log");
        let stderr_file = temp.path().join("stderr.log");
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        // Wrapper `.cmd` spawns a descendant test helper inheriting stdout/stderr and ignoring Ctrl+C.
        let wrapper_cmd = temp.path().join("fake_runner_wrapper.cmd");
        let cmd_body = format!(
            "@echo off\r\n\"{}\" --exact windows_ctrl_c_descendant_pipe::descendant_holder --ignored --nocapture\r\n",
            current_exe.display()
        );
        fs::write(&wrapper_cmd, cmd_body).unwrap();

        let driver = Command::new(&current_exe)
            .args([
                "--exact",
                "windows_ctrl_c_descendant_pipe::console_driver",
                "--ignored",
                "--nocapture",
            ])
            .env("VELO_OPT_TEST_WRAPPER", &wrapper_cmd)
            .env("VELO_OPT_TEST_PARQUET", fixture_parquet())
            .env("VELO_OPT_TEST_STRAT", &strat_file)
            .env("VELO_OPT_TEST_READY_FILE", &ready_file)
            .env("VELO_OPT_TEST_PID_FILE", &pid_file)
            .env("VELO_OPT_TEST_EXIT_FILE", &exit_file)
            .env("VELO_OPT_TEST_STDOUT_FILE", &stdout_file)
            .env("VELO_OPT_TEST_STDERR_FILE", &stderr_file)
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();

        assert!(
            driver.status.success(),
            "console driver failed: status={:?}\nstdout={}\nstderr={}",
            driver.status,
            String::from_utf8_lossy(&driver.stdout),
            String::from_utf8_lossy(&driver.stderr)
        );

        let recorded_code: i32 = fs::read_to_string(&exit_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            recorded_code,
            130,
            "velo backtest opt must exit 130 on Ctrl+C: stderr={}",
            fs::read_to_string(&stderr_file).unwrap_or_default()
        );

        let descendant_pid: u32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            !is_pid_alive(descendant_pid),
            "descendant pid {descendant_pid} survived Ctrl+C job termination"
        );
    }

    #[test]
    fn ctrl_c_works_under_inherited_ctrl_c_ignore_flag() {
        let current_exe = env::current_exe().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let ready_file = temp.path().join("ready");
        let pid_file = temp.path().join("descendant_pid.txt");
        let exit_file = temp.path().join("exit_code.txt");
        let stdout_file = temp.path().join("stdout.log");
        let stderr_file = temp.path().join("stderr.log");
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        let wrapper_cmd = temp.path().join("fake_runner_wrapper.cmd");
        let cmd_body = format!(
            "@echo off\r\n\"{}\" --exact windows_ctrl_c_descendant_pipe::descendant_holder --ignored --nocapture\r\n",
            current_exe.display()
        );
        fs::write(&wrapper_cmd, cmd_body).unwrap();

        let driver = Command::new(&current_exe)
            .args([
                "--exact",
                "windows_ctrl_c_descendant_pipe::console_driver",
                "--ignored",
                "--nocapture",
            ])
            .env("VELO_OPT_TEST_INHERIT_IGNORE", "1")
            .env("VELO_OPT_TEST_WRAPPER", &wrapper_cmd)
            .env("VELO_OPT_TEST_PARQUET", fixture_parquet())
            .env("VELO_OPT_TEST_STRAT", &strat_file)
            .env("VELO_OPT_TEST_READY_FILE", &ready_file)
            .env("VELO_OPT_TEST_PID_FILE", &pid_file)
            .env("VELO_OPT_TEST_EXIT_FILE", &exit_file)
            .env("VELO_OPT_TEST_STDOUT_FILE", &stdout_file)
            .env("VELO_OPT_TEST_STDERR_FILE", &stderr_file)
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();

        assert!(
            driver.status.success(),
            "inherited-ignore console driver failed: status={:?}\nstdout={}\nstderr={}",
            driver.status,
            String::from_utf8_lossy(&driver.stdout),
            String::from_utf8_lossy(&driver.stderr)
        );

        let recorded_code: i32 = fs::read_to_string(&exit_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            recorded_code,
            130,
            "velo backtest opt must clear inherited Ctrl+C ignore and exit 130: stderr={}",
            fs::read_to_string(&stderr_file).unwrap_or_default()
        );

        let descendant_pid: u32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            !is_pid_alive(descendant_pid),
            "descendant pid {descendant_pid} survived inherited-ignore Ctrl+C termination"
        );
    }

    #[test]
    fn exiting_wrapper_with_descendant_holding_pipes_cleans_up_without_hanging() {
        let current_exe = env::current_exe().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let ready_file = temp.path().join("ready");
        let pid_file = temp.path().join("descendant_pid.txt");
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        let payload_file = temp.path().join("valid_runner_output.json");
        let valid_json = serde_json::json!({
            "status": "completed",
            "summary": {
                "start_time_ms": T0,
                "end_time_ms": T0 + 10_000,
                "frames": 10,
                "initial_balance": "100.00000000 USDC",
                "final_balance": "110.00000000 USDC",
                "final_equity": "110.00000000 USDC",
                "realized_pnl": "10",
                "unrealized_pnl": "0",
                "total_fees": "0",
                "fill_count": 1,
                "max_drawdown": "5",
                "pending_unsubmitted_commands": 0
            },
            "strategies": [],
            "return_stats": {
                "bucket_ms": 1000,
                "sample_count": 10,
                "mean_return": 0.01,
                "std_dev": 0.005,
                "annualization_periods_per_year": 31536000.0,
                "sharpe": 5.0,
                "sharpe_unavailable_reason": null,
                "peak_drawdown_pct": "5"
            }
        });
        fs::write(&payload_file, serde_json::to_string(&valid_json).unwrap()).unwrap();

        // Wrapper launches a background descendant inheriting stderr (holding the pipe open
        // for 60s while ignoring Ctrl+C), waits until the descendant records its PID, prints
        // valid JSON to stdout, and exits immediately before stderr pipe EOF.
        let wrapper_cmd = temp.path().join("exiting_wrapper.cmd");
        let cmd_body = format!(
            "@echo off\r\nstart /b \"\" \"{}\" --exact windows_ctrl_c_descendant_pipe::descendant_holder --ignored --nocapture 1>nul\r\n:waitready\r\nif not exist \"{}\" (\r\n  ping -n 1 127.0.0.1 >nul\r\n  goto waitready\r\n)\r\ntype \"{}\"\r\nexit /b 0\r\n",
            current_exe.display(),
            ready_file.display(),
            payload_file.display()
        );
        fs::write(&wrapper_cmd, cmd_body).unwrap();

        let started = Instant::now();
        let out = Command::new(velo_bin())
            .env("VELO_RUNNER", &wrapper_cmd)
            .env("VELO_OPT_TEST_READY_FILE", &ready_file)
            .env("VELO_OPT_TEST_PID_FILE", &pid_file)
            .args([
                "backtest",
                "opt",
                "--parquet",
                fixture_parquet().to_str().unwrap(),
                "--from",
                &T0.to_string(),
                "--to",
                &(T0 + 10_000).to_string(),
                "--strategy",
                strat_file.to_str().unwrap(),
                "--param",
                "bias=1",
                "--jobs",
                "1",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "velo backtest opt hung waiting on descendant holding pipes after wrapper exit"
        );
        assert!(
            out.status.success(),
            "expected completed opt run: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["status"], "completed");
        assert_eq!(report["completed_trials"], 1);

        let descendant_pid: u32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            !is_pid_alive(descendant_pid),
            "descendant pid {descendant_pid} survived wrapper-exit Job Object cleanup"
        );
    }

    #[test]
    #[ignore]
    fn console_driver() {
        let inherit_ignore = env::var_os("VELO_OPT_TEST_INHERIT_IGNORE").is_some();
        let wrapper = PathBuf::from(env::var_os("VELO_OPT_TEST_WRAPPER").unwrap());
        let parquet = PathBuf::from(env::var_os("VELO_OPT_TEST_PARQUET").unwrap());
        let strat = PathBuf::from(env::var_os("VELO_OPT_TEST_STRAT").unwrap());
        let ready_file = PathBuf::from(env::var_os("VELO_OPT_TEST_READY_FILE").unwrap());
        let pid_file = PathBuf::from(env::var_os("VELO_OPT_TEST_PID_FILE").unwrap());
        let exit_file = PathBuf::from(env::var_os("VELO_OPT_TEST_EXIT_FILE").unwrap());
        let stdout_file = PathBuf::from(env::var_os("VELO_OPT_TEST_STDOUT_FILE").unwrap());
        let stderr_file = PathBuf::from(env::var_os("VELO_OPT_TEST_STDERR_FILE").unwrap());

        if inherit_ignore {
            // Explicitly enable process-level Ctrl+C ignore so `velo backtest opt` inherits it
            // and must clear `SetConsoleCtrlHandler(None, 0)` itself.
            assert_ne!(
                unsafe { SetConsoleCtrlHandler(None, 1) },
                0,
                "SetConsoleCtrlHandler(None, 1) failed: {}",
                io::Error::last_os_error()
            );
        } else {
            // Clear any inherited Ctrl+C ignore attribute before installing non-inherited handler.
            assert_ne!(
                unsafe { SetConsoleCtrlHandler(None, 0) },
                0,
                "SetConsoleCtrlHandler(None, 0) failed: {}",
                io::Error::last_os_error()
            );
            assert_ne!(
                unsafe { SetConsoleCtrlHandler(Some(driver_ignore_ctrl_c), 1) },
                0,
                "SetConsoleCtrlHandler failed: {}",
                io::Error::last_os_error()
            );
        }

        let mut child = Command::new(velo_bin())
            .env("VELO_RUNNER", &wrapper)
            .env("VELO_OPT_TEST_READY_FILE", &ready_file)
            .env("VELO_OPT_TEST_PID_FILE", &pid_file)
            .args([
                "backtest",
                "opt",
                "--parquet",
                parquet.to_str().unwrap(),
                "--from",
                &T0.to_string(),
                "--to",
                &(T0 + 10_000).to_string(),
                "--strategy",
                strat.to_str().unwrap(),
                "--param",
                "bias=1,2",
                "--jobs",
                "1",
                "--json",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::from(File::create(&stdout_file).unwrap()))
            .stderr(Stdio::from(File::create(&stderr_file).unwrap()))
            .spawn()
            .unwrap();

        let ready_deadline = Instant::now() + Duration::from_secs(10);
        while !ready_file.is_file() {
            if let Some(status) = child.try_wait().unwrap() {
                panic!(
                    "velo backtest opt exited before descendant became ready: {status:?}, stderr={}",
                    fs::read_to_string(&stderr_file).unwrap_or_default()
                );
            }
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for descendant ready file"
            );
            thread::sleep(Duration::from_millis(20));
        }

        assert_ne!(
            unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) },
            0,
            "GenerateConsoleCtrlEvent failed: {}",
            io::Error::last_os_error()
        );

        let exit_deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            if Instant::now() >= exit_deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("velo backtest opt hung after Ctrl+C with descendant holding pipes open");
            }
            thread::sleep(Duration::from_millis(25));
        };

        let code = status.code().expect("Windows exit code");
        fs::write(&exit_file, code.to_string()).unwrap();
    }

    #[test]
    #[ignore]
    fn descendant_holder() {
        let ready_file = PathBuf::from(env::var_os("VELO_OPT_TEST_READY_FILE").unwrap());
        let pid_file = PathBuf::from(env::var_os("VELO_OPT_TEST_PID_FILE").unwrap());

        // Ignore Ctrl+C so this descendant survives console Ctrl+C and keeps inherited stdout/stderr open
        // until the parent's Job Object terminates the process tree.
        unsafe {
            SetConsoleCtrlHandler(None, 1);
        }
        fs::write(&pid_file, std::process::id().to_string()).unwrap();
        fs::write(&ready_file, "ready").unwrap();
        thread::sleep(Duration::from_secs(60));
    }
}

#[cfg(unix)]
mod unix_sigint_descendant_pipe {
    use std::{
        fs, io, mem,
        os::unix::{fs::PermissionsExt, process::CommandExt},
        process::{Command, Stdio},
        ptr, thread,
        time::{Duration, Instant},
    };

    use super::{T0, fixture_parquet, velo_bin};

    #[test]
    fn sigint_terminates_process_group_descendant_holding_pipes_without_hanging() {
        let temp = tempfile::tempdir().unwrap();
        let ready_file = temp.path().join("ready");
        let pid_file = temp.path().join("descendant_pid.txt");
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        let wrapper = temp.path().join("fake_runner_wrapper.sh");
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\n(trap '' INT; sleep 60) &\ndesc=$!\necho \"$desc\" > \"{}\"\necho ready > \"{}\"\nwait \"$desc\"\n",
                pid_file.display(),
                ready_file.display()
            ),
        )
        .unwrap();
        let mut perms = fs::metadata(&wrapper).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper, perms).unwrap();

        let mut child = Command::new(velo_bin())
            .env("VELO_RUNNER", &wrapper)
            .args([
                "backtest",
                "opt",
                "--parquet",
                fixture_parquet().to_str().unwrap(),
                "--from",
                &T0.to_string(),
                "--to",
                &(T0 + 10_000).to_string(),
                "--strategy",
                strat_file.to_str().unwrap(),
                "--param",
                "bias=1,2",
                "--jobs",
                "1",
                "--json",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let ready_deadline = Instant::now() + Duration::from_secs(10);
        while !ready_file.is_file() {
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for ready"
            );
            thread::sleep(Duration::from_millis(20));
        }

        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGINT);
        }

        let exit_deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            if Instant::now() >= exit_deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("velo backtest opt hung after SIGINT with descendant holding pipes open");
            }
            thread::sleep(Duration::from_millis(25));
        };
        assert_eq!(status.code(), Some(130));
    }

    #[test]
    fn sigint_terminates_exited_leader_with_descendant_holding_pipes_without_pgid_reuse() {
        let temp = tempfile::tempdir().unwrap();
        let ready_file = temp.path().join("ready");
        let pid_file = temp.path().join("descendant_pid.txt");
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        // Wrapper spawns a descendant that ignores SIGINT and holds stdout/stderr open,
        // then exits immediately BEFORE pipe EOF so the leader becomes an unreaped zombie.
        let wrapper = temp.path().join("exiting_leader_wrapper.sh");
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\n(trap '' INT; sleep 60) &\ndesc=$!\necho \"$desc\" > \"{}\"\necho ready > \"{}\"\nexit 0\n",
                pid_file.display(),
                ready_file.display()
            ),
        )
        .unwrap();
        let mut perms = fs::metadata(&wrapper).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper, perms).unwrap();

        let mut child = Command::new(velo_bin())
            .env("VELO_RUNNER", &wrapper)
            .args([
                "backtest",
                "opt",
                "--parquet",
                fixture_parquet().to_str().unwrap(),
                "--from",
                &T0.to_string(),
                "--to",
                &(T0 + 10_000).to_string(),
                "--strategy",
                strat_file.to_str().unwrap(),
                "--param",
                "bias=1,2",
                "--jobs",
                "1",
                "--json",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let ready_deadline = Instant::now() + Duration::from_secs(10);
        while !ready_file.is_file() {
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for ready"
            );
            thread::sleep(Duration::from_millis(20));
        }
        // Allow leader shell to exit into zombie state while descendant holds pipes open.
        thread::sleep(Duration::from_millis(100));

        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGINT);
        }

        let exit_deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            if Instant::now() >= exit_deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "velo backtest opt hung after SIGINT with exited leader and live descendant"
                );
            }
            thread::sleep(Duration::from_millis(25));
        };
        assert_eq!(status.code(), Some(130));
    }

    #[test]
    fn exiting_wrapper_with_descendant_holding_pipes_cleans_up_without_hanging() {
        let temp = tempfile::tempdir().unwrap();
        let pid_file = temp.path().join("descendant_pid.txt");
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        let payload_file = temp.path().join("valid_runner_output.json");
        let valid_json = serde_json::json!({
            "status": "completed",
            "summary": {
                "start_time_ms": T0,
                "end_time_ms": T0 + 10_000,
                "frames": 10,
                "initial_balance": "100.00000000 USDC",
                "final_balance": "110.00000000 USDC",
                "final_equity": "110.00000000 USDC",
                "realized_pnl": "10",
                "unrealized_pnl": "0",
                "total_fees": "0",
                "fill_count": 1,
                "max_drawdown": "5",
                "pending_unsubmitted_commands": 0
            },
            "strategies": [],
            "return_stats": {
                "bucket_ms": 1000,
                "sample_count": 10,
                "mean_return": 0.01,
                "std_dev": 0.005,
                "annualization_periods_per_year": 31536000.0,
                "sharpe": 5.0,
                "sharpe_unavailable_reason": null,
                "peak_drawdown_pct": "5"
            }
        });
        fs::write(&payload_file, serde_json::to_string(&valid_json).unwrap()).unwrap();

        // Ordering A (normal completion, NO SIGINT): wrapper spawns a background descendant
        // keeping stderr open for 60s, prints valid JSON to stdout, and exits immediately.
        let wrapper = temp.path().join("exiting_wrapper.sh");
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\n(trap '' INT; sleep 60) >/dev/null &\ndesc=$!\necho \"$desc\" > \"{}\"\ncat \"{}\"\nexit 0\n",
                pid_file.display(),
                payload_file.display()
            ),
        )
        .unwrap();
        let mut perms = fs::metadata(&wrapper).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper, perms).unwrap();

        let started = Instant::now();
        let out = Command::new(velo_bin())
            .env("VELO_RUNNER", &wrapper)
            .args([
                "backtest",
                "opt",
                "--parquet",
                fixture_parquet().to_str().unwrap(),
                "--from",
                &T0.to_string(),
                "--to",
                &(T0 + 10_000).to_string(),
                "--strategy",
                strat_file.to_str().unwrap(),
                "--param",
                "bias=1",
                "--jobs",
                "1",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "velo backtest opt hung waiting on descendant holding pipes after wrapper exit"
        );
        assert!(
            out.status.success(),
            "expected completed opt run: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["status"], "completed");
        assert_eq!(report["completed_trials"], 1);

        let desc_pid: libc::pid_t = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let kill_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < kill_deadline {
            // SAFETY: Signal 0 only probes process existence.
            if unsafe { libc::kill(desc_pid, 0) } != 0 {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert_ne!(
            unsafe { libc::kill(desc_pid, 0) },
            0,
            "descendant pid {desc_pid} survived post-exit grace cleanup"
        );
    }

    #[test]
    fn sigint_interrupts_live_runner_after_pipes_close_early() {
        let temp = tempfile::tempdir().unwrap();
        let ready_file = temp.path().join("ready");
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        // Ordering B (pipes close to EOF first, live runner keeps running, then SIGINT):
        // wrapper closes stdout and stderr immediately, ignores SIGINT, atomically publishes its
        // PID to `ready_file`, and continues sleeping 60s so only SIGKILL on `-pgid` terminates it.
        let ready_tmp = temp.path().join("ready.tmp");
        let wrapper = temp.path().join("early_eof_runner.sh");
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\ntrap '' INT\nexec 1>&- 2>&-\necho \"$$\" > \"{}\" && mv \"{}\" \"{}\"\nsleep 60\n",
                ready_tmp.display(),
                ready_tmp.display(),
                ready_file.display()
            ),
        )
        .unwrap();
        let mut perms = fs::metadata(&wrapper).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper, perms).unwrap();

        let mut child = Command::new(velo_bin())
            .env("VELO_RUNNER", &wrapper)
            .args([
                "backtest",
                "opt",
                "--parquet",
                fixture_parquet().to_str().unwrap(),
                "--from",
                &T0.to_string(),
                "--to",
                &(T0 + 10_000).to_string(),
                "--strategy",
                strat_file.to_str().unwrap(),
                "--param",
                "bias=1,2",
                "--jobs",
                "1",
                "--json",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let ready_deadline = Instant::now() + Duration::from_secs(10);
        while !ready_file.is_file() {
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for early-EOF runner ready file"
            );
            thread::sleep(Duration::from_millis(20));
        }
        let runner_pid: libc::pid_t = fs::read_to_string(&ready_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // Allow pipe reader threads to observe EOF while runner stays alive.
        thread::sleep(Duration::from_millis(100));

        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGINT);
        }

        let exit_deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            if Instant::now() >= exit_deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("velo backtest opt blocked in child.wait() after early pipe EOF + SIGINT");
            }
            thread::sleep(Duration::from_millis(25));
        };
        assert_eq!(status.code(), Some(130));

        let kill_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < kill_deadline {
            // SAFETY: Signal 0 only probes process existence.
            if unsafe { libc::kill(runner_pid, 0) } != 0 {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert_ne!(
            unsafe { libc::kill(runner_pid, 0) },
            0,
            "live early-EOF runner pid {runner_pid} survived SIGINT cancellation"
        );
    }

    #[test]
    fn inherited_ignored_sigchld_completes_normal_trial_cleanly() {
        let temp = tempfile::tempdir().unwrap();
        let strat_file = temp.path().join("dummy.ts");
        fs::write(&strat_file, "export default {};\n").unwrap();

        let payload_file = temp.path().join("valid_runner_output.json");
        let valid_json = serde_json::json!({
            "status": "completed",
            "summary": {
                "start_time_ms": T0,
                "end_time_ms": T0 + 10_000,
                "frames": 10,
                "initial_balance": "100.00000000 USDC",
                "final_balance": "110.00000000 USDC",
                "final_equity": "110.00000000 USDC",
                "realized_pnl": "10",
                "unrealized_pnl": "0",
                "total_fees": "0",
                "fill_count": 1,
                "max_drawdown": "5",
                "pending_unsubmitted_commands": 0
            },
            "strategies": [],
            "return_stats": {
                "bucket_ms": 1000,
                "sample_count": 10,
                "mean_return": 0.01,
                "std_dev": 0.005,
                "annualization_periods_per_year": 31536000.0,
                "sharpe": 5.0,
                "sharpe_unavailable_reason": null,
                "peak_drawdown_pct": "5"
            }
        });
        fs::write(&payload_file, serde_json::to_string(&valid_json).unwrap()).unwrap();

        let wrapper = temp.path().join("ok_wrapper.sh");
        fs::write(
            &wrapper,
            format!("#!/bin/sh\ncat \"{}\"\nexit 0\n", payload_file.display()),
        )
        .unwrap();
        let mut perms = fs::metadata(&wrapper).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper, perms).unwrap();

        let mut cmd = Command::new(velo_bin());
        cmd.env("VELO_RUNNER", &wrapper).args([
            "backtest",
            "opt",
            "--parquet",
            fixture_parquet().to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 10_000).to_string(),
            "--strategy",
            strat_file.to_str().unwrap(),
            "--param",
            "bias=1",
            "--jobs",
            "1",
            "--json",
        ]);
        // Start `velo backtest opt` with `SIGCHLD` explicitly ignored (which survives `exec` on
        // Linux and causes kernel auto-reaping unless the optimizer resets `SIGCHLD` to `SIG_DFL`).
        // SAFETY: `sigemptyset` and `sigaction` are async-signal-safe per POSIX `signal-safety(7)`.
        unsafe {
            cmd.pre_exec(|| {
                let mut action: libc::sigaction = mem::zeroed();
                if libc::sigemptyset(&mut action.sa_mask) != 0 {
                    return Err(io::Error::last_os_error());
                }
                action.sa_flags = 0;
                action.sa_sigaction = libc::SIG_IGN;
                if libc::sigaction(libc::SIGCHLD, &action, ptr::null_mut()) != 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "expected exit 0 under inherited SIGCHLD=SIG_IGN: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["status"], "completed");
        assert_eq!(report["completed_trials"], 1);
        assert_eq!(report["failed_trials"], 0);
        assert_eq!(report["trials"][0]["status"], "completed");
        assert_eq!(report["trials"][0]["train"]["frames"], 10);
        assert_eq!(report["trials"][0]["train"]["net_pnl"], "10");
    }
}
