"""Compare two local runner builds using the exact opt fixture from perf_benchmarks.

Set VELO_BENCH_FIXTURES to an empty directory when running the release SLO tests.
Give both velo CLI builds and their corresponding perf_benchmarks executables to this script.
Timings include child startup. The original Rust SLO tests remain mandatory.
"""

import argparse
import hashlib
import json
import random
import re
import statistics
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "crates/velo-backtest/tests/fixtures/short-funding"


def run_opt(binary, data, jobs):
    cmd = [
        binary, "strat", "bt", "opt", "--funding-catalog", CATALOG,
        "--parquet", data / "opt_30k.parquet", "--from", "1704083260000",
        "--to", "1704083560000", "--strategy", data / "grid_strat",
        "--param", "bias=1..20:1", "--return-bucket-ms", "1000", "--json",
    ]
    if jobs:
        cmd.extend(["--jobs", str(jobs)])
    start = time.perf_counter_ns()
    output = subprocess.run(cmd, capture_output=True, timeout=120)
    elapsed = (time.perf_counter_ns() - start) / 1e6
    # An archived reference build can still emit the original bare opt report.
    if output.returncode and not output.stdout:
        raise RuntimeError(output.stderr.decode(errors="replace")[-800:])
    report = json.loads(output.stdout)
    if "ok" in report:
        if (report["ok"] is not True or report.get("command") != "strat.bt.opt"
                or report.get("schema_version") != 1 or report.get("environment") != "backtest"):
            raise RuntimeError(f"invalid or failed optimization: {report.get('error')}")
        report = report["data"]
    if output.returncode:
        raise RuntimeError(f"optimization exited with code {output.returncode}")
    if report["completed_trials"] != 20 or report["failed_trials"] != 0:
        raise RuntimeError("incomplete trials")
    results = [report[key] for key in ("windows", "trials", "top_trials")]
    digest = hashlib.sha256(json.dumps(results, sort_keys=True).encode()).hexdigest()
    return elapsed, report["jobs"], digest


def run_micro(binary):
    process = subprocess.run(
        [binary, "--ignored", "--nocapture", "--test-threads=1", "bench_100k", "bench_risk"],
        capture_output=True, timeout=90,
    )
    output = process.stdout.decode(errors="replace")
    if output.count("[SLO ") != 2:
        raise RuntimeError("missing benchmark measurements: " + output[-500:])
    return {
        "micro_exit": process.returncode,
        "l2_ms": float(re.search(r"optimized=([\d.]+) ms", output)[1]),
        "risk_p50_us": float(re.search(r"p50=([\d.]+) us", output)[1]),
        "risk_p99_us": float(re.search(r"p99=([\d.]+) us", output)[1]),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("fixtures", "base", "candidate"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--micro", nargs=2, type=Path)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--pairs", type=int, default=10)
    args = parser.parse_args()
    if args.jobs < 1 or args.pairs < 1:
        parser.error("jobs and pairs must be positive")
    reference = None
    pairs = []
    micro_failed = False
    for index in range(args.pairs + 1):
        pair = {}
        for build in ([0, 1] if index % 2 else [1, 0]):
            binary = [args.base, args.candidate][build].resolve()
            sample = {}
            for jobs in ([1, None, args.jobs] if index == 0 else [None, args.jobs]):
                ms, actual, digest = run_opt(binary, args.fixtures.resolve(), jobs)
                if reference is None:
                    reference = digest
                if digest != reference:
                    raise RuntimeError(f"trial results or ranking changed for {binary}, jobs={actual}")
                key = "native" if jobs is None else f"jobs_{jobs}"
                sample[key + "_ms"] = round(ms, 3)
                sample[key + "_workers"] = actual
            if args.micro:
                sample.update(run_micro(args.micro[build].resolve()))
                micro_failed |= bool(sample["micro_exit"])
            pair[["base", "candidate"][build]] = sample
        print(json.dumps({"pair": index, "warmup": not index, "sha256": reference, **pair}), flush=True)
        if index:
            pairs.append(pair)
    rng = random.Random(42)
    for key in pairs[0]["base"]:
        if key.endswith(("_workers", "_exit")):
            continue
        a = [pair["base"][key] for pair in pairs]
        b = [pair["candidate"][key] for pair in pairs]
        ratios = [y / x for x, y in zip(a, b)]
        bootstrap = sorted(statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(10000))
        result = {"metric": key, "base": statistics.median(a),
                  "candidate": statistics.median(b), "time_ratio": statistics.median(ratios),
                  "ci95": [bootstrap[249], bootstrap[9749]]}
        if key.endswith("_ms"):
            load = 100_000 if key == "l2_ms" else 20
            result["base_per_sec"] = load * 1000 / result["base"]
            result["candidate_per_sec"] = load * 1000 / result["candidate"]
            result["throughput_ci95"] = [1 / bootstrap[9749], 1 / bootstrap[249]]
        print(json.dumps(result))

    if micro_failed:
        raise SystemExit("one or more Rust benchmark assertions failed, see micro_exit")


if __name__ == "__main__":
    main()
