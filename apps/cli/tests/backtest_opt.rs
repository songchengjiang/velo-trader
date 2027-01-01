// Synthetic fundingHistory proves settlement before the short BTC windows.
const FUNDING_CATALOG: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../crates/velo-backtest/tests/fixtures/short-funding"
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

fn daemon_bin() -> PathBuf {
    let bin = velo_bin().with_file_name(format!("velot{}", std::env::consts::EXE_SUFFIX));
    assert!(
        bin.is_file(),
        "Expected {} next to velo; run `cargo build --locked --workspace --bins`",
        bin.display()
    );
    bin
}

fn fixture_parquet() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/velo-backtest/tests/fixtures/opt_l2.parquet");
    assert!(path.is_file(), "Missing fixture {}", path.display());
    path
}

#[test]
fn backtest_opt_deterministic_parallel_and_strict_holdout_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("directional_bias");
    velo_command::test_project::write_test_strategy_project(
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
      // The validation window opens at 120.5 and the next ask is 123.5.
      void ctx.trade.market({ side: "BUY", amount: (b * 0.01).toFixed(5), slippage_bps: 250 });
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

    let run_opt = |jobs: &str, extra: &[&str]| -> Value {
        let mut cmd = Command::new(velo_bin());
        if jobs == "1" {
            cmd.arg("--json");
        }
        let out = cmd
            .env("VELO_VELOT_BIN", daemon_bin())
            .args([
                "strat",
                "bt",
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
            ])
            .args((jobs != "1").then_some("--json"))
            .args(extra)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "velo strat bt opt --jobs {jobs} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let mut envelope = velo_command::test_project::bt_envelope(&out);
        assert_eq!(envelope["command"], "strat.bt.opt");
        envelope["data"].take()
    };

    let report_j1 = run_opt("1", &[]);
    let report_j2 = run_opt("2", &[]);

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
        .env("VELO_VELOT_BIN", daemon_bin())
        .args(["strat", "bt", "opt", "--parquet"])
        .arg(&parquet)
        .args(["--from", &from_s, "--to", &to_s, "--strategy"])
        .arg(&strat)
        .args(["--param", "bias=1,2", "--jobs", "2", "--json"])
        .output()
        .unwrap();
    assert!(!no_clock.status.success());
    let rejected: Value = velo_command::test_project::bt_report(&no_clock);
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
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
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
    let strat = dir.path().join("faulting_param");
    velo_command::test_project::write_test_strategy_project(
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
    void ctx.trade.market({ side: "BUY", amount: amt, slippage_bps: 250 });
  },
});
"#,
    )
    .unwrap();

    let parquet = fixture_parquet();
    let out = Command::new(velo_bin())
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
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
    let report: Value = velo_command::test_project::bt_report(&out);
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
    let strat = dir.path().join("dummy");
    velo_command::test_project::write_test_strategy_project(&strat, "export default {};\n")
        .unwrap();

    // Top-level opt is not a supported entry point.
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

    // 2. Retired spellings fail locally, including help.
    for alias in ["backtest", "bt", "indicator"] {
        let retired = Command::new(velo_bin())
            .args([alias, "--help"])
            .output()
            .unwrap();
        assert_eq!(retired.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&retired.stderr).contains("removed"));
    }
    {
        let opt_help = Command::new(velo_bin())
            .args(["strat", "bt", "opt", "--help"])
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
            "strat",
            "bt",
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
    assert_eq!(multi_strat.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&multi_strat.stderr).contains("single --strategy"),
        "stderr={}",
        String::from_utf8_lossy(&multi_strat.stderr)
    );

    // 4. Reject grid exceeding --max-trials before spawning
    let over_limit = Command::new(velo_bin())
        .args([
            "strat",
            "bt",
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
    assert_eq!(over_limit.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&over_limit.stderr).contains("--max-trials"),
        "stderr={}",
        String::from_utf8_lossy(&over_limit.stderr)
    );
}

#[test]
fn holdout_total_and_partial_failures_report_explicit_status_exit_code_and_human_output() {
    let dir = tempfile::tempdir().unwrap();
    let holdout_start_ms = T0 + 24_000;

    // 1. Total holdout failure: every top-K trial throws only in the holdout window.
    let total_strat = dir.path().join("total_holdout_fail");
    velo_command::test_project::write_test_strategy_project(
        &total_strat,
        format!(
            r#"
import {{ VeloStrategy }} from "@velo/strategy-sdk";

const HOLDOUT_START_MS = {holdout_start_ms};
let entered = false;
export default VeloStrategy({{
  params: {{
    bias: {{ type: "integer", default: 1, min: 1, max: 3 }},
  }},
  on_quote(ctx, q) {{
    if (q.ts_event >= HOLDOUT_START_MS) {{
      throw new Error("holdout_only_boom");
    }}
    if (entered) return;
    entered = true;
    const b = ctx.params.bias as number;
    void ctx.trade.market({{ side: "BUY", amount: (b * 0.01).toFixed(5), slippage_bps: 250 }});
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
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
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
    let mut envelope = velo_command::test_project::bt_envelope(&total_json_out);
    assert_eq!(envelope["error"]["code"], "strategy_error");
    let total_json = envelope["data"].take();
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
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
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
    let partial_strat = dir.path().join("partial_holdout_fail");
    velo_command::test_project::write_test_strategy_project(
        &partial_strat,
        format!(
            r#"
import {{ VeloStrategy }} from "@velo/strategy-sdk";

const HOLDOUT_START_MS = {holdout_start_ms};
let entered = false;
export default VeloStrategy({{
  params: {{
    bias: {{ type: "integer", default: 1, min: 1, max: 3 }},
  }},
  on_quote(ctx, q) {{
    const b = ctx.params.bias as number;
    if (q.ts_event >= HOLDOUT_START_MS && b === 2) {{
      throw new Error("partial_holdout_boom");
    }}
    if (entered) return;
    entered = true;
    void ctx.trade.market({{ side: "BUY", amount: (b * 0.01).toFixed(5), slippage_bps: 250 }});
  }},
}});
"#
        ),
    )
    .unwrap();

    let partial_json_out = Command::new(velo_bin())
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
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
    let partial_json: Value = velo_command::test_project::bt_report(&partial_json_out);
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
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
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
    let strat = dir.path().join("simple");
    velo_command::test_project::write_test_strategy_project(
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
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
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
    let report: Value = velo_command::test_project::bt_report(&out);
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
fn backtest_run_realistic_sim_flags_and_export_trades_csv() {
    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("maker_taker");
    let report = dir.path().join("report");

    velo_command::test_project::write_test_strategy_project(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let placed = false;
export default VeloStrategy({
  on_quote(ctx, q) {
    if (placed) return;
    placed = true;
    ctx.log.debug("placing",{qty:2});
    void ctx.trade.market({ side: "BUY", amount: "0.02000" });
    void ctx.trade.limit({ side: "SELL", amount: "0.02000", price: (q.ask_price + 1).toFixed(1) });
  },
});
"#,
    )
    .unwrap();

    let parquet = fixture_parquet();
    let out = Command::new(velo_bin())
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
            "run",
            "--funding",
            "disabled",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 18_000).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--prob-fill-on-limit",
            "0.95",
            "--prob-slippage",
            "0.0",
            "--latency-insert-ms",
            "5",
            "--latency-update-ms",
            "5",
            "--latency-cancel-ms",
            "5",
            "--maker-fee",
            "-0.0002",
            "--taker-fee",
            "0.0005",
            "--default-leverage",
            "5",
            "--log-level",
            "debug",
            "--export-logs",
            dir.path().join("logs.jsonl").to_str().unwrap(),
            "--report-dir",
            report.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "bt run with sim flags failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let payload: Value = velo_command::test_project::bt_report(&out);
    assert_eq!(payload["status"], "completed");
    let s = &payload["summary"];
    assert!(s["fill_count"].as_u64().unwrap() >= 1);
    assert!(s["order_count"].as_u64().unwrap() >= 2);
    assert!(s["turnover_notional"].as_str().is_some());
    assert!(s["order_to_trade_ratio"].as_str().is_some());
    assert!(s["maker_volume_ratio"].as_str().is_some());

    let row: Value =
        serde_json::from_slice(&fs::read(dir.path().join("logs.jsonl")).unwrap()).unwrap();
    assert_eq!(row["v"], 1);
    assert_eq!(row["level"], "debug");
    assert_eq!(row["fields"]["qty"], 2);
    assert_eq!(row["hook"], "on_quote");
    let analytics = &payload["analytics"];
    assert_eq!(analytics["schema_version"], 1);
    assert_eq!(analytics["performance"]["bucket_ms"], 3_600_000);
    assert_eq!(
        analytics["costs"]["slippage_basis"],
        "arrival_bbo_touch_vs_fill_px"
    );
    assert!(analytics["costs"]["taker_slippage_usdc"].is_string());
    assert!(payload.get("return_stats").is_none());
    let text = fs::read_to_string(report.join("summary.json")).unwrap();
    assert!(!text.contains(" USDC"));
    let package: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(package["summary"]["currency"], "USDC");
    assert!(package.get("data").is_none() && package.get("ok").is_none());
    assert_eq!(package["analytics_version"], 1);
    assert_eq!(package["analytics"], *analytics);
    assert_eq!(package["summary"], *s);
    assert_eq!(s["currency"], "USDC");
    for field in [
        "initial_balance",
        "final_balance",
        "final_available_balance",
        "final_equity",
    ] {
        let value = s[field].as_str().unwrap();
        assert!(
            value.parse::<rust_decimal::Decimal>().is_ok(),
            "{field}={value}"
        );
    }
    assert_eq!(
        package["provenance"]["source_tree_sha256"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    let curve = fs::read_to_string(report.join("equity.csv")).unwrap();
    assert_eq!(
        curve.lines().next().unwrap(),
        "ts_ms,equity,balance,unrealized_pnl,realized_pnl,cum_fees,cum_funding,drawdown_abs,drawdown_pct,gross_exposure,open_positions"
    );
    let samples = package["equity_curve"].as_array().unwrap();
    assert_eq!(samples.len() + 1, curve.lines().count());
    let mut peak = 0f64;
    let mut dd = 0f64;
    let mut pct = 0f64;
    for (p, line) in samples.iter().zip(curve.lines().skip(1)) {
        let fields: Vec<_> = line.split(',').collect();
        assert_eq!(fields.len(), 11);
        assert_eq!(p["equity"], fields[1]);
        let eq = fields[1].parse::<f64>().unwrap();
        peak = peak.max(eq);
        dd = dd.max(peak - eq);
        pct = pct.max(100. * (peak - eq) / peak);
    }
    assert!((dd - s["max_drawdown"].as_str().unwrap().parse::<f64>().unwrap()).abs() < 1e-9);
    assert!(
        (pct - analytics["drawdown"]["max_drawdown_pct"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap())
        .abs()
            < 1e-9
    );
    assert_eq!(
        fs::read_to_string(report.join("positions.csv"))
            .unwrap()
            .lines()
            .next()
            .unwrap(),
        "cycle_id,instrument,side,ts_opened_ms,ts_closed_ms,duration_ms,peak_qty,avg_px_open,avg_px_close,gross_pnl,commission,net_pnl,return_bps"
    );
    assert!(
        fs::read_to_string(report.join("report.html"))
            .unwrap()
            .contains("velo-report-data")
    );
    let csv = fs::read_to_string(report.join("trades.csv")).unwrap();
    let mut lines = csv.lines();
    assert_eq!(
        lines.next(),
        Some(
            "trade_id,ts_event_ms,instrument,side,liquidity_side,qty,price,commission,client_order_id,venue_order_id"
        )
    );
    assert!(
        lines.next().is_some(),
        "expected at least one exported fill row: {csv}"
    );

    let mut individual = Command::new(velo_bin());
    individual
        .current_dir(&strat)
        .env("VELO_VELOT_BIN", daemon_bin())
        .args([
            "strat",
            "bt",
            "run",
            "--funding",
            "disabled",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 18_000).to_string(),
            "--equity-sample-ms",
            "100",
            "--return-bucket-ms",
            "2000",
            "--json",
        ]);
    for (_, flag, file) in velo_command::jobs::REPORT_FILES {
        individual.arg(flag).arg(dir.path().join(file));
    }
    let out = individual.output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let payload: Value = velo_command::test_project::bt_report(&out);
    let text = fs::read_to_string(dir.path().join("summary.json")).unwrap();
    assert!(!text.contains(" USDC"));
    let native: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(native["summary"]["currency"], "USDC");
    assert!(native.get("data").is_none() && native.get("ok").is_none());
    assert_eq!(native["analytics_version"], 1);
    assert_eq!(native["summary"], payload["summary"]);
    assert_eq!(native["analytics"], payload["analytics"]);
    assert_eq!(payload["return_stats"]["bucket_ms"], 2000);
    assert_eq!(payload["analytics"]["performance"]["bucket_ms"], 2000);
    for (_, _, file) in velo_command::jobs::REPORT_FILES {
        assert!(dir.path().join(file).is_file())
    }
}

#[test]
fn bt_json_usage_help_and_preparation_failures() {
    use velo_command::test_project::{bt_envelope, write_test_strategy_project};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("demo");
    write_test_strategy_project(&root, "export default {};").unwrap();
    let invoke = |args: &[&str]| {
        Command::new(velo_bin())
            .current_dir(dir.path())
            .env("VELO_VELOT_BIN", daemon_bin())
            .args(args)
            .output()
            .unwrap()
    };
    for args in [
        &["strat", "bt", "--help", "--json"][..],
        &["--json", "strat", "bt", "run", "-h"],
        &["strat", "bt", "opt", "--help", "--json"],
        &["strat bt run --help --json"],
        &["strat", "bt", "opt", "-V", "--json"],
        &["strat bt --version --json"],
    ] {
        let out = invoke(args);
        assert!(
            out.status.success() && out.stderr.is_empty(),
            "{args:?} {out:?}"
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("velo"));
        assert!(!out.stdout.starts_with(b"{"));
    }
    for (line, command) in [
        ("strat bt --json", "strat.bt"),
        ("strat bt bad --json", "strat.bt"),
        ("strat bt run --strategy --json", "strat.bt.run"),
        (
            "strat bt run --strategy demo --report-dir out --export-json x --json",
            "strat.bt.run",
        ),
        (
            "strat bt run --strategy demo --export-json x --export-logs x --json",
            "strat.bt.run",
        ),
        (
            "strat bt opt --strategy demo --bad-option --json",
            "strat.bt.opt",
        ),
        (
            "strat bt run --strategy demo --from invalid --json",
            "strat.bt.run",
        ),
        (
            "strat bt run --strategy demo --json -- --help --version --export-json x",
            "strat.bt.run",
        ),
    ] {
        let out = invoke(&[line]);
        assert_eq!(out.status.code(), Some(2), "{line}: {out:?}");
        assert_eq!(bt_envelope(&out)["command"], command);
    }
    assert!(!dir.path().join("out").exists() && !dir.path().join("x").exists());
    let literal = invoke(&["strat", "bt", "run", "--strategy", "demo", "--", "--json"]);
    assert!(!literal.status.success() && literal.stdout.is_empty());
    let absent = Command::new(velo_bin())
        .current_dir(dir.path())
        .env(
            "VELO_IPC_NAMESPACE",
            format!("absent-{}", std::process::id()),
        )
        .env("VELO_DATA_DIR", dir.path())
        .env("VELO_VELOT_BIN", dir.path().join("absent"))
        .args(["strat", "bt", "run", "--strategy", "demo", "--json"])
        .output()
        .unwrap();
    assert_eq!(absent.status.code(), Some(1));
    let unavailable = bt_envelope(&absent);
    assert_eq!(unavailable["error"]["category"], "daemon_unavailable");
    assert_eq!(unavailable["error"]["retryable"], true);
    let missing = invoke(&["--json", "strat", "bt", "run", "--strategy", "missing"]);
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(
        bt_envelope(&missing)["error"]["code"],
        "ERR_EXPECTED_PROJECT_ROOT"
    );
    fs::write(
        root.join("src/index.ts"),
        "export default {on_start() {eval('1')}}",
    )
    .unwrap();
    let failed = invoke(&["strat bt opt --strategy demo --json"]);
    let envelope = bt_envelope(&failed);
    assert_eq!(failed.status.code(), Some(1));
    assert_eq!(envelope["error"]["category"], "strategy_error");
    assert_eq!(envelope["error"]["retryable"], false);
    assert!(envelope.get("data").is_none());
}

#[test]
fn bt_semantic_errors_are_usage_failures_but_corrupt_data_and_strategy_faults_are_not() {
    use velo_command::test_project::{bt_envelope, write_test_strategy_project};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write_test_strategy_project(
        root.join("demo"),
        r#"export default {
        params: {bias: {type:"integer", default:1}},
        on_quote() { throw new Error("run failed"); }
    }"#,
    )
    .unwrap();
    fs::copy(fixture_parquet(), root.join("book.parquet")).unwrap();
    fs::write(root.join("broken.parquet"), b"not parquet").unwrap();
    fs::write(root.join("catalog.json"), b"{").unwrap();
    let invoke = |mode: &str, options: &str| {
        let out = Command::new(velo_bin())
            .current_dir(root)
            .env("VELO_VELOT_BIN", daemon_bin())
            .args(["strat", "bt", mode, "--strategy", "demo", "--json"])
            .args(options.split_whitespace())
            .output()
            .unwrap();
        let value = bt_envelope(&out);
        assert_eq!(value["command"], format!("strat.bt.{mode}"));
        (out.status.code(), value)
    };
    let usage = |mode: &str, options: &str| {
        let (code, value) = invoke(mode, options);
        assert_eq!(code, Some(2), "{mode} {options}: {value}");
        assert_eq!(value["error"]["code"], "invalid_input", "{value}");
    };

    let market = format!("--parquet book.parquet --from {T0} --to {}", T0 + 30_000);
    for flags in [
        "--chunk-frames 0",
        "--param oops",
        "--param =123",
        "--param bias=1 --param bias=2",
        "--strategy demo --param bias=1",
        "--queue-position",
        "--symbol ETH",
        "--bars 2m",
        "--balance 1.00000000000000001",
        "--prob-slippage 1.1",
        "--log-level trace",
    ] {
        usage("run", &format!("{market} {flags}"));
    }
    for flags in [
        "--param bias=1 --split 60/0/20",
        "--param oops",
        "--param bias=1..2:0",
        "--param bias=1 --jobs 9999999",
        "--param bias=1 --chunk-frames 0",
        "--param bias=1 --funding disabled",
        "--param bias=1 --strategy demo",
        "--param bias=1 --queue-position",
        "--param bias=1 --bars 2m",
        "--param bias=1 --symbol ETH",
        "--param bias=1 --prob-fill-on-limit 2",
        "--param bias=1 --balance 1.00000000000000001",
        "--param bias=1,2 --param other=1,2 --max-trials 3",
    ] {
        usage("opt", &format!("{market} {flags}"));
    }
    for (mode, params) in [("run", ""), ("opt", "--param bias=1")] {
        for flags in [
            "",
            "--parquet book.parquet --from 1",
            "--parquet book.parquet --to 1",
            "--parquet book.parquet --from 2 --to 1",
            "--parquet absent --from 1 --to 2",
            "--data-dir absent --symbols BTC --from 1 --to 2",
            "--data-dir . --from 1 --to 2",
            "--data-dir . --symbols BTC --from 2 --to 2",
            "--data-dir . --symbols BTC --from 1 --to 2 --warmup-ms 2",
            "--data-dir . --bind a= --from 1 --to 2",
        ] {
            usage(mode, &format!("{params} {flags}"));
        }
        for source in ["--parquet broken.parquet", "--data-dir . --symbols BTC"] {
            let (code, value) = invoke(mode, &format!("{params} {source} --from 1 --to 2"));
            assert_eq!(code, Some(1), "{value}");
            assert_eq!(value["error"]["code"], "internal_error", "{value}");
            assert!(value.get("data").is_none());
        }
    }
    let (code, value) = invoke("run", &format!("{market} --funding disabled"));
    assert_eq!(code, Some(1), "{value}");
    assert_eq!(value["error"]["code"], "strategy_error");
    assert_eq!(value["data"]["status"], "failed");
}

#[test]
fn bt_run_streams_json_with_build_warnings_and_quoted_arguments() {
    use velo_command::test_project::{bt_envelope, write_test_strategy_project};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("demo");
    write_test_strategy_project(
        &root,
        format!(
            "export default {{on_start(ctx) {{ctx.log('{}'.length.toString())}}}}",
            "x".repeat(530_000)
        ),
    )
    .unwrap();
    fs::copy(fixture_parquet(), dir.path().join("book.parquet")).unwrap();
    let line = "strat bt run --strategy demo --parquet book.parquet --funding disabled --from 1704083260000 --to 1704083278000";
    let invoke = |args: &[&str]| {
        let out = Command::new(velo_bin())
            .env("VELO_VELOT_BIN", daemon_bin())
            .current_dir(dir.path())
            .args(args)
            .output()
            .unwrap();
        let envelope = bt_envelope(&out);
        assert_eq!(envelope["command"], "strat.bt.run");
        assert!(out.status.success(), "{envelope}");
        envelope
    };
    let mut args = vec!["--json"];
    args.extend(line.split_whitespace());
    let first = invoke(&args);
    assert!(
        first["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap().contains("512 KiB"))
    );
    let quoted = invoke(&[&format!("{line} --json")]);
    assert_eq!(first["data"]["summary"], quoted["data"]["summary"]);
    let manifest = root.join("velo.strategy.json");
    let mut project: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    project["bundle"] = serde_json::json!({"tier": "extended"});
    fs::write(manifest, project.to_string()).unwrap();
    let extended = invoke(&args);
    assert_eq!(extended["warnings"][0], "strategy demo [extended]");
}

#[test]
fn opt_revalidates_replaced_parquet_with_unchanged_size_and_timestamp() {
    let dir = tempfile::Builder::new().prefix("opt-").tempdir().unwrap();
    let path = dir.path().join("history.parquet");
    fs::copy(fixture_parquet(), &path).unwrap();
    let strategy = dir.path().join("idle");
    velo_command::test_project::write_test_strategy_project(
        &strategy,
        r#"import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
 params: { bias: {type:"integer",default:1,min:1,max:2} }, on_quote() {}
});"#,
    )
    .unwrap();
    // Reuse one private engine to exercise its in-memory window cache.
    struct Service<'a>(&'a Path);
    impl Service<'_> {
        fn cli(&self) -> Command {
            let mut cmd = Command::new(velo_bin());
            cmd.env("VELO_IPC_NAMESPACE", self.0.file_name().unwrap())
                .env("VELO_DATA_DIR", self.0)
                .env("VELO_VELOT_BIN", daemon_bin());
            cmd
        }
    }
    impl Drop for Service<'_> {
        fn drop(&mut self) {
            let _ = self
                .cli()
                .args(["stop", "--environment", "backtest"])
                .output();
        }
    }
    let service = Service(dir.path());
    let run = || {
        service
            .cli()
            .args(["strat", "bt", "opt"])
            .arg("--funding-catalog")
            .arg(FUNDING_CATALOG)
            .arg("--parquet")
            .arg(&path)
            .arg("--strategy")
            .arg(&strategy)
            .args([
                "--param",
                "bias=1..2:1",
                "--from",
                &T0.to_string(),
                "--to",
                &(T0 + 18_000).to_string(),
                "--json",
            ])
            .output()
            .unwrap()
    };
    let a = run();
    assert!(a.status.success(), "{a:?}");
    let modified = path.metadata().unwrap().modified().unwrap();
    let mut buf = fs::read(&path).unwrap();
    *buf.last_mut().unwrap() ^= 1;
    fs::write(&path, buf).unwrap();
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    assert_eq!(path.metadata().unwrap().modified().unwrap(), modified);
    let b = run();
    assert!(!b.status.success());
    assert!(
        velo_command::test_project::bt_error(&b).contains("history.parquet"),
        "{}",
        velo_command::test_project::bt_error(&b)
    );
}
