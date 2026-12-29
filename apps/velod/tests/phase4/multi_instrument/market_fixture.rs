use super::*;

pub(super) fn write_stream(root: &Path, source: &str, times: &[i64], visible: &[i64]) -> Value {
    let n = times.len();
    let prices = || {
        Arc::new(StringArray::from_iter_values(
            (0..n).map(|i| (50000 + i * 10).to_string()),
        ))
    };
    let mut cols: Vec<(&str, arrow_array::ArrayRef)> = Vec::new();
    let mut shard = json!({"source":source, "time_unit":"ms", "from":1, "to":360000});
    let name = if source == "quotes" {
        cols.push(("time", Arc::new(Int64Array::from(times.to_vec()))));
        cols.push(("bid_px", prices()));
        cols.push((
            "ask_px",
            Arc::new(StringArray::from_iter_values(
                (0..n).map(|i| (50002 + i * 10).to_string()),
            )),
        ));
        for k in ["bid_sz", "ask_sz"] {
            cols.push((k, Arc::new(StringArray::from(vec!["1"; n]))));
        }
        "quotes.parquet".to_owned()
    } else if source == "trades" {
        cols.push(("time", Arc::new(Int64Array::from(times.to_vec()))));
        cols.push((
            "tid",
            Arc::new(StringArray::from_iter_values(
                (1..=n).map(|i| i.to_string()),
            )),
        ));
        cols.push(("side", Arc::new(StringArray::from(vec!["B"; n]))));
        cols.push(("px", prices()));
        cols.push(("sz", Arc::new(StringArray::from(vec!["1"; n]))));
        "trades.parquet".to_owned()
    } else {
        let period = times[0];
        shard["interval_ms"] = json!(period);
        cols.push((
            "t",
            Arc::new(Int64Array::from_iter_values(
                times.iter().map(|t| t - period),
            )),
        ));
        cols.push((
            "T",
            Arc::new(Int64Array::from_iter_values(times.iter().map(|t| t - 1))),
        ));
        cols.push(("ts_visible", Arc::new(Int64Array::from(visible.to_vec()))));
        cols.push(("closed", Arc::new(BooleanArray::from(vec![true; n]))));
        for key in ["o", "h", "l", "c"] {
            cols.push((key, prices()));
        }
        cols.push(("v", Arc::new(StringArray::from(vec!["10"; n]))));
        format!("bars-{period}.parquet")
    };
    let path = root.join(&name);
    let batch = RecordBatch::try_from_iter(cols).unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    shard["sha256"] = json!(format!("{:x}", Sha256::digest(fs::read(path).unwrap())));
    shard["path"] = json!(name);
    shard
}

pub(super) fn setup(root: &Path, shards: &[Value], strategy: &str) {
    let data = json!({"version":1,"instruments":[{
        "instrument_id":"BTC-USD-PERP.HYPERLIQUID","aliases":["BTC"],
        "specs":[{"version":1,"from":0,"to":360000,"szDecimals":5}], "shards":shards
    }]});
    fs::write(root.join("catalog.json"), data.to_string()).unwrap();
    velo_command::test_project::write_test_strategy_project(root.join("alpha"), strategy).unwrap();
    fs::write(
        root.join("run.json"),
        json!({
            "version":1,"data_dir":".","strategy":"alpha","symbols":["BTC"],"from":1,"to":360000
        })
        .to_string(),
    )
    .unwrap();
}

pub(super) fn opt(args: &[&str], jobs: &str) -> Value {
    let out = background_command(velo_cli_bin())
        .args(["strat", "bt", "opt"])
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
}
