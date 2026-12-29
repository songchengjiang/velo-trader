use super::*;

#[test]
fn same_strategy_only_receives_callbacks_for_selected_market_streams() {
    let dir = tempfile::tempdir().unwrap();
    dataset(dir.path(), &["BTC"]);
    let strategy = dir.path().join("alpha");
    velo_command::test_project::write_test_strategy_project(
        &strategy,
        r#"
export default {
  on_book_deltas(ctx) { ctx.log("book"); },
  on_quote(ctx) { ctx.log("quote"); },
  on_trade(ctx) { ctx.log("trade"); },
  on_bar(ctx) { ctx.log("bar"); }
};
"#,
    )
    .unwrap();

    // Two L2 frames share a timestamp at the shard boundary. The trade is
    // visible before the delayed bar, then two more L2 frames arrive.
    let l2 = ["book", "quote"].repeat(4);
    let all = [&l2[..4], &["trade", "bar"], &l2[4..]].concat();
    for (selection, expected) in [
        (Some("l2"), l2.as_slice()),
        (Some("trades"), &["trade"]),
        (Some("bar:1m"), &["bar"]),
        (Some("trades,bar:1m"), &["trade", "bar"]),
        (Some("l2,trades,bar:1m"), all.as_slice()),
        (None, all.as_slice()),
    ] {
        let mut args = vec![
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--symbols",
            "BTC",
            "--strategy",
            strategy.to_str().unwrap(),
            "--chunk-frames",
            "1",
        ];
        if let Some(data) = selection {
            args.extend(["--data", data]);
        }
        let result = run_headless_backtest_json(&args);
        let status = &result["strategies"][0];
        assert_eq!(
            status["recent_logs"],
            json!(expected),
            "{selection:?} {result}"
        );
        for (event, counter) in [
            ("book", "book_updates_processed"),
            ("quote", "quotes_processed"),
            ("trade", "trades_processed"),
            ("bar", "bars_processed"),
        ] {
            let count = expected.iter().filter(|&&name| name == event).count();
            assert_eq!(status[counter], count, "{selection:?} {counter} {result}");
        }
    }
}

#[test]
fn single_file_l2_run_keeps_an_unavailable_bar_callback_dormant() {
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("book.parquet");
    write_l2_parquet(&parquet, &[(1000, "50000.0", "50001.0")]);
    let strategy = dir.path().join("bars");
    velo_command::test_project::write_test_strategy_project(
        &strategy,
        r#"
export default {
  on_start(ctx) { ctx.log("started"); },
  on_bar() { throw new Error("unexpected bar from L2"); },
  on_stop(ctx) { ctx.log("stopped"); }
};
"#,
    )
    .unwrap();
    let result = run_headless_backtest_json(&[
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        "1000",
        "--to",
        "1001",
        "--strategy",
        strategy.to_str().unwrap(),
    ]);
    assert_eq!(result["summary"]["frames"], 1);
    let status = &result["strategies"][0];
    assert_eq!(status["recent_logs"], json!(["started", "stopped"]));
    assert_eq!(status["bars_processed"], 0);
    assert_eq!(status["quotes_processed"], 0);
}
