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
    assert_eq!(report_j1["windows"]["train"]["from_ms"], T0);
    assert_eq!(report_j1["windows"]["train"]["to_ms"], T0 + 18_000);
    assert_eq!(report_j1["windows"]["validate"]["from_ms"], T0 + 18_000);
    assert_eq!(report_j1["windows"]["validate"]["to_ms"], T0 + 24_000);
    assert_eq!(report_j1["windows"]["holdout"]["from_ms"], T0 + 24_000);
    assert_eq!(report_j1["windows"]["holdout"]["to_ms"], T0 + 30_000);
    assert_eq!(report_j1["sharpe_methodology"]["bucket_ms"], 1000);
    assert_eq!(
        report_j1["sharpe_methodology"]["basis"],
        "24x7_365d_simple_bucket_returns"
    );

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
    assert!(trials[1]["holdout"].is_object(), "rank 2 must have holdout");
    assert!(
        trials[2]["holdout"].is_null(),
        "rank 3 must NOT be evaluated on holdout: {}",
        trials[2]
    );
    assert!(
        trials[3]["holdout"].is_null(),
        "rank 4 (holdout-favored short) must NOT be evaluated on holdout: {}",
        trials[3]
    );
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
        human_out.contains("24x7_365d_simple_bucket_returns"),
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
