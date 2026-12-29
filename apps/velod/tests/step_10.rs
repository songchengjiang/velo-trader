//! End-to-end acceptance test covering `velod` (Paper) + `velo` CLI + typed `Command` IPC v8.0.

use std::{
    fs::File,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;

#[test]
fn e2e_backtest_charges_hourly_funding_once() {
    use arrow_array::ArrayRef;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let tmp = tempfile::tempdir().unwrap();
    let cat_dir = tmp.path().join("catalog");
    std::fs::create_dir_all(&cat_dir).unwrap();

    // Window [3_599_000, 3_602_000) crosses the 1h boundary at 3_600_000 ms!
    let l2_path = cat_dir.join("l2.parquet");
    {
        use arrow_array::{
            Int64Array, RecordBatch,
            builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
        };
        use arrow_schema::{DataType, Field};
        use parquet::arrow::ArrowWriter;

        let rows: &[(i64, &str, &str)] = &[
            (3_599_000, "50000.0", "50001.0"),
            (3_599_200, "50000.0", "50001.0"),
            (3_599_500, "50000.0", "50001.0"),
            (3_599_800, "50000.0", "50001.0"),
            (3_600_100, "50000.0", "50001.0"),
            (3_600_500, "50000.0", "50001.0"),
            (3_601_500, "50000.0", "50001.0"),
            (3_602_500, "50000.0", "50001.0"),
            (3_603_500, "50000.0", "50001.0"),
        ];
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            rows.len() * 2,
        )));
        for &(_, b, a) in rows {
            for px in [b, a] {
                let s = levels.values();
                let l = s.values();
                l.field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(px);
                l.field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value("5.00000");
                l.field_builder::<Int32Builder>(2).unwrap().append_value(1);
                l.append(true);
                s.append(true);
            }
            levels.append(true);
        }
        let times: Vec<i64> = rows.iter().map(|r| r.0).collect();
        let batch = RecordBatch::try_from_iter([
            ("time", Arc::new(Int64Array::from(times)) as ArrayRef),
            ("levels", Arc::new(levels.finish()) as ArrayRef),
        ])
        .unwrap();
        let mut w =
            ArrowWriter::try_new(File::create(&l2_path).unwrap(), batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    let hash_file = |p: &Path| format!("{:x}", Sha256::digest(std::fs::read(p).unwrap()));

    // Funding rate shard (rate = 0.001 at 3_600_000) & settlement oracle receipt (oracle = 50000.0)
    let fr_path = cat_dir.join("funding.json");
    std::fs::write(
        &fr_path,
        serde_json::to_vec(&json!([
            {"coin": "BTC", "time": 3_600_000, "fundingRate": "0.001"}
        ]))
        .unwrap(),
    )
    .unwrap();
    let receipt_path = cat_dir.join("receipt.json");
    std::fs::write(
        &receipt_path,
        serde_json::to_vec(&json!({
            "instrument": "BTC-USD-PERP.HYPERLIQUID",
            "event_ns": 3_600_000_000_000_u64,
            "block": 100,
            "settlement_oracle_price": "50000.0",
            "currency": "USD"
        }))
        .unwrap(),
    )
    .unwrap();
    let px_path = cat_dir.join("oracle.json");
    std::fs::write(
        &px_path,
        serde_json::to_vec(&json!([{
            "period_ms": 3_600_000,
            "event_ms": 3_600_000,
            "visible_ms": 3_600_000,
            "rate_visible_ms": 3_600_000,
            "basis": "settlement_event",
            "source": "https://api.hyperliquid.xyz/info",
            "path": "receipt.json",
            "sha256": hash_file(&receipt_path)
        }]))
        .unwrap(),
    )
    .unwrap();

    let catalog = json!({
        "version": 1,
        "instruments": [{
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "aliases": ["BTC"],
            "specs": [{"version": 1, "from": 3_599_000, "to": 3_604_000, "szDecimals": 5}],
            "shards": [
                {"source": "l2_book", "from": 3_599_000, "to": 3_604_000, "path": "l2.parquet", "sha256": hash_file(&l2_path), "time_unit": "ms"},
                {"source": "funding", "from": 3_599_000, "to": 3_604_000, "path": "funding.json", "sha256": hash_file(&fr_path), "time_unit": "ms"},
                {"source": "settlement_oracle", "from": 3_599_000, "to": 3_604_000, "path": "oracle.json", "sha256": hash_file(&px_path), "time_unit": "ms"}
            ]
        }]
    });
    std::fs::write(
        cat_dir.join("catalog.json"),
        serde_json::to_vec(&catalog).unwrap(),
    )
    .unwrap();

    let strategy = tmp.path().join("funding");
    velo_command::test_project::write_test_strategy_project(
        &strategy,
        r#"
        import { VeloStrategy } from "@velo/strategy-sdk";
        export default VeloStrategy({
            on_start(ctx) { ctx.trade.limit({side:"BUY",amount:"0.1",price:"50001.0",tif:"gtc"}); }
        });
    "#,
    )
    .unwrap();
    let cli = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
    let output = Command::new(cli)
        .args([
            "strat",
            "bt",
            "run",
            "--data-dir",
            cat_dir.to_str().unwrap(),
            "--symbols",
            "BTC",
            "--from",
            "3599000",
            "--to",
            "3604000",
            "--balance",
            "100000",
            "--strategy",
            strategy.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["summary"]["fill_count"], 1, "{report}");
    let amount = &report["summary"]["funding_cashflow"];
    assert_eq!(
        amount
            .as_str()
            .unwrap_or(&amount.to_string())
            .parse::<f64>()
            .unwrap(),
        -5.0,
        "{report}"
    );
}

#[test]
fn e2e_multi_instrument_hft_ts_strategy_isomorphic_across_paper_and_backtest() {
    use arrow_array::ArrayRef;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let tmp = tempfile::tempdir().unwrap();
    let workdir = tmp.path().join("workspace");
    let strat_dir = workdir.join("strategies");
    std::fs::create_dir_all(&strat_dir).unwrap();
    let strat_path = strat_dir.join("mm_isomorphic");
    let strat_src = r#"
import { VeloStrategy } from "@velo/strategy-sdk";

const activeIds: Record<string, string[]> = {};
let timerHits = 0;
let bookHits = 0;
let markFundingHits = 0;
let modifiedOnce = false;
let acceptedCount = 0;

export default VeloStrategy({
  roles: [
    { name: "leg_a", permission: "trade", inputs: ["quote"] },
    { name: "leg_b", permission: "trade", inputs: ["quote"] },
  ],
  timer_ms: 100,
  on_quote(ctx, q) {
    const book = ctx.book(q.instrument_id, 2);
    if (book && book.bids.length > 0 && book.asks.length > 0) {
      bookHits += 1;
    }
    if (!activeIds[q.instrument_id]) {
      const id1 = ctx.trade.limit({
        instrument: q.instrument_id,
        side: "BUY",
        amount: "0.01",
        price: (q.bid_price - 500).toFixed(1),
        tif: "gtc",
        ttl_ms: 10000,
      });
      const id2 = ctx.trade.limit({
        instrument: q.instrument_id,
        side: "SELL",
        amount: "0.01",
        price: (q.ask_price + 500).toFixed(1),
        tif: "gtc",
        ttl_ms: 10000,
      });
      activeIds[q.instrument_id] = [id1, id2];
    }
  },
  on_timer(ctx, _now_ms) {
    timerHits += 1;
    const btcId = "BTC-USD-PERP.HYPERLIQUID";
    if (!modifiedOnce && activeIds[btcId]) {
      modifiedOnce = true;
      const [id1, id2] = activeIds[btcId];
      ctx.trade.batchModify({
        instrument: btcId,
        modifies: [
          { order_id: id1, price: "49600.0" },
          { order_id: id2, price: "50600.0" },
        ],
        ttl_ms: 5000,
      });
    }
  },
  on_mark_funding(_ctx, ev) {
    if (ev.mark_price > 0 && Number.isFinite(ev.funding_rate)) {
      markFundingHits += 1;
    }
  },
  on_order_event(_ctx, ev) {
    if (ev.type === "OrderAccepted") {
      acceptedCount += 1;
    }
  },
  on_stop(ctx) {
    ctx.log(
      `MM_SUMMARY:timer=${timerHits},book=${bookHits},mf=${markFundingHits},mod=${modifiedOnce},acc=${acceptedCount},insts=${Object.keys(activeIds).length}`,
    );
  },
});
"#;
    velo_command::test_project::write_test_strategy_project(&strat_path, strat_src).unwrap();

    // Build canonical 2-instrument (BTC + ETH) Catalog v1 with L2 books + hourly funding crossing 3_600_000 ms.
    let cat_dir = tmp.path().join("catalog");
    std::fs::create_dir_all(&cat_dir).unwrap();
    let write_l2 = |path: &Path, rows: &[(i64, &str, &str)]| {
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            rows.len() * 2,
        )));
        for &(_, b, a) in rows {
            for px in [b, a] {
                let s = levels.values();
                let l = s.values();
                l.field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(px);
                l.field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value("5.0000");
                l.field_builder::<Int32Builder>(2).unwrap().append_value(1);
                l.append(true);
                s.append(true);
            }
            levels.append(true);
        }
        let times: Vec<i64> = rows.iter().map(|r| r.0).collect();
        let batch = RecordBatch::try_from_iter([
            ("time", Arc::new(Int64Array::from(times)) as ArrayRef),
            ("levels", Arc::new(levels.finish()) as ArrayRef),
        ])
        .unwrap();
        let mut w =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    };
    let hash_file = |p: &Path| format!("{:x}", Sha256::digest(std::fs::read(p).unwrap()));

    let btc_l2 = cat_dir.join("btc_l2.parquet");
    let eth_l2 = cat_dir.join("eth_l2.parquet");
    write_l2(
        &btc_l2,
        &[
            (3_599_500, "50000.0", "50001.0"),
            (3_599_700, "50000.0", "50001.0"),
            (3_599_900, "50000.0", "50001.0"),
            (3_600_100, "50000.0", "50001.0"),
            (3_600_300, "50000.0", "50001.0"),
            (3_600_500, "50000.0", "50001.0"),
        ],
    );
    write_l2(
        &eth_l2,
        &[
            (3_599_550, "3000.0", "3001.0"),
            (3_599_750, "3000.0", "3001.0"),
            (3_599_950, "3000.0", "3001.0"),
            (3_600_150, "3000.0", "3001.0"),
            (3_600_350, "3000.0", "3001.0"),
            (3_600_550, "3000.0", "3001.0"),
        ],
    );
    let write_funding = |coin: &str, inst: &str, oracle: &str| {
        let fr = cat_dir.join(format!("{coin}_funding.json"));
        std::fs::write(
            &fr,
            serde_json::to_vec(
                &json!([{"coin": coin, "time": 3_600_000, "fundingRate": "0.0001"}]),
            )
            .unwrap(),
        )
        .unwrap();
        let rc = cat_dir.join(format!("{coin}_receipt.json"));
        std::fs::write(
            &rc,
            serde_json::to_vec(&json!({
                "instrument": inst,
                "event_ns": 3_600_000_000_000_u64,
                "block": 100,
                "settlement_oracle_price": oracle,
                "currency": "USD"
            }))
            .unwrap(),
        )
        .unwrap();
        let ox = cat_dir.join(format!("{coin}_oracle.json"));
        std::fs::write(
            &ox,
            serde_json::to_vec(&json!([{
                "period_ms": 3_600_000,
                "event_ms": 3_600_000,
                "visible_ms": 3_600_000,
                "rate_visible_ms": 3_600_000,
                "basis": "settlement_event",
                "source": "https://api.hyperliquid.xyz/info",
                "path": format!("{coin}_receipt.json"),
                "sha256": hash_file(&rc)
            }]))
            .unwrap(),
        )
        .unwrap();
        (fr, ox)
    };
    let (btc_fr, btc_ox) = write_funding("BTC", "BTC-USD-PERP.HYPERLIQUID", "50000.0");
    let (eth_fr, eth_ox) = write_funding("ETH", "ETH-USD-PERP.HYPERLIQUID", "3000.0");

    let catalog = json!({
        "version": 1,
        "instruments": [
            {
                "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
                "aliases": ["BTC"],
                "specs": [{"version": 1, "from": 3_599_500, "to": 3_601_000, "szDecimals": 5}],
                "shards": [
                    {"source": "l2_book", "from": 3_599_500, "to": 3_601_000, "path": "btc_l2.parquet", "sha256": hash_file(&btc_l2), "time_unit": "ms"},
                    {"source": "funding", "from": 3_599_500, "to": 3_601_000, "path": "BTC_funding.json", "sha256": hash_file(&btc_fr), "time_unit": "ms"},
                    {"source": "settlement_oracle", "from": 3_599_500, "to": 3_601_000, "path": "BTC_oracle.json", "sha256": hash_file(&btc_ox), "time_unit": "ms"}
                ]
            },
            {
                "instrument_id": "ETH-USD-PERP.HYPERLIQUID",
                "aliases": ["ETH"],
                "specs": [{"version": 1, "from": 3_599_500, "to": 3_601_000, "szDecimals": 4}],
                "shards": [
                    {"source": "l2_book", "from": 3_599_500, "to": 3_601_000, "path": "eth_l2.parquet", "sha256": hash_file(&eth_l2), "time_unit": "ms"},
                    {"source": "funding", "from": 3_599_500, "to": 3_601_000, "path": "ETH_funding.json", "sha256": hash_file(&eth_fr), "time_unit": "ms"},
                    {"source": "settlement_oracle", "from": 3_599_500, "to": 3_601_000, "path": "ETH_oracle.json", "sha256": hash_file(&eth_ox), "time_unit": "ms"}
                ]
            }
        ]
    });
    std::fs::write(
        cat_dir.join("catalog.json"),
        serde_json::to_vec(&catalog).unwrap(),
    )
    .unwrap();

    let assert_summary_line = |mode: &str, logs: &[String]| {
        let line = logs
            .iter()
            .find(|l| l.contains("MM_SUMMARY:"))
            .unwrap_or_else(|| panic!("[{mode}] missing MM_SUMMARY in logs: {logs:?}"));
        let parse_val = |key: &str| -> String {
            line.split("MM_SUMMARY:")
                .nth(1)
                .unwrap()
                .split(',')
                .find_map(|kv| kv.strip_prefix(&format!("{key}=")))
                .unwrap_or_else(|| panic!("[{mode}] missing {key} in {line}"))
                .to_owned()
        };
        assert!(
            parse_val("timer").parse::<u64>().unwrap() >= 1,
            "[{mode}] timer=0: {line}"
        );
        assert!(
            parse_val("book").parse::<u64>().unwrap() >= 1,
            "[{mode}] book=0: {line}"
        );
        assert!(
            parse_val("mf").parse::<u64>().unwrap() >= 1,
            "[{mode}] mf=0: {line}"
        );
        assert_eq!(
            parse_val("mod"),
            "true",
            "[{mode}] batchModify did not fire: {line}"
        );
        assert!(
            parse_val("acc").parse::<u64>().unwrap() >= 4,
            "[{mode}] expected >=4 accepted orders: {line}"
        );
        assert_eq!(
            parse_val("insts"),
            "2",
            "[{mode}] expected 2 instruments (BTC+ETH): {line}"
        );
    };

    // 1. BACKTEST mode (`velo strat bt run` with `--leverage`, `--submit-latency-ms`, `--cancel-latency-ms`, `--bind`).
    let runner_bin = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
    let bt_out = Command::new(&runner_bin)
        .args(["strat", "bt"])
        .args([
            "run",
            "--data-dir",
            cat_dir.to_str().unwrap(),
            "--bind",
            "leg_a=BTC,leg_b=ETH",
            "--from",
            "3599500",
            "--to",
            "3601000",
            "--strategy",
            strat_path.to_str().unwrap(),
            "--leverage",
            "5",
            "--submit-latency-ms",
            "5",
            "--cancel-latency-ms",
            "5",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        bt_out.status.success(),
        "backtest failed: stderr={} stdout={}",
        String::from_utf8_lossy(&bt_out.stderr),
        String::from_utf8_lossy(&bt_out.stdout)
    );
    let bt_json: serde_json::Value = serde_json::from_slice(&bt_out.stdout).unwrap();
    let bt_logs: Vec<String> = bt_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
        .collect();
    assert_summary_line("backtest", &bt_logs);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        async fn send_req<S>(
            conn: &mut S,
            line: &str,
            workdir: Option<std::path::PathBuf>,
        ) -> velo_command::protocol::Reply
        where
            S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        {
            let mut cmd = velo_command::command::Command::parse_repl(line).unwrap();
            if let Some(root) = workdir {
                velo_command::test_project::bind_start(&mut cmd, &root.join("strategies"));
            }
            velo_command::ipc::write_frame(
                conn,
                &velo_command::protocol::IpcRequest::Command(velo_command::protocol::Request {
                    command: cmd,
                    instrument: None,
                    project_scoped: false,
                }),
            )
            .await
            .unwrap();
            velo_command::ipc::read_frame::<_, velo_command::protocol::Reply>(conn)
                .await
                .unwrap()
                .unwrap()
        }

        // 2. PAPER mode (`velod --environment paper --offline` + `VELO_PAPER_SIM=1` + `velo-backtest` subprocess).
        {
            let ns = format!("step10-iso-paper-{}", std::process::id());
            let data_dir = tmp.path().join("paper-data");
            let mut child = Command::new(env!("CARGO_BIN_EXE_velod"))
                .args(["--environment", "paper", "--offline"])
                .env("VELO_PAPER_SIM", "1")
                .env("VELO_IPC_NAMESPACE", &ns)
                .env("VELO_DATA_DIR", &data_dir)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();

            let ep = velo_command::ipc::Endpoint::with_namespace(
                velo_command::protocol::Environment::Paper,
                &ns,
            )
            .unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            let mut conn = loop {
                if let Ok(c) = velo_command::ipc::connect(&ep).await {
                    break c;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "paper velod did not bind"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            };

            let start_rep = send_req(
                &mut conn,
                "strat start mm_isomorphic --bind leg_a=BTC,leg_b=ETH",
                Some(workdir.clone()),
            )
            .await;
            let run_id = match start_rep {
                velo_command::protocol::Reply::CommandResult { result, .. } => {
                    match result.exchange {
                        Some(velo_command::protocol::ExchangeResult::StrategyRuns(mut runs)) => {
                            runs.remove(0).run_id
                        }
                        other => panic!("paper strat start unexpected exchange: {other:?}"),
                    }
                }
                other => panic!("paper strat start failed: {other:?}"),
            };

            // Let multi-instrument quotes, on_timer (100ms), batchModify, and on_mark_funding execute!
            tokio::time::sleep(Duration::from_millis(750)).await;
            let stop_rep = send_req(
                &mut conn,
                &format!("strat stop {run_id}"),
                Some(workdir.clone()),
            )
            .await;
            let logs = match stop_rep {
                velo_command::protocol::Reply::CommandResult { result, .. } => {
                    match result.exchange {
                        Some(velo_command::protocol::ExchangeResult::StrategyRuns(mut runs)) => {
                            runs.remove(0).recent_logs
                        }
                        other => panic!("paper strat stop unexpected exchange: {other:?}"),
                    }
                }
                other => panic!("paper strat stop failed: {other:?}"),
            };
            assert_summary_line("paper", &logs);

            velo_command::ipc::write_frame(
                &mut conn,
                &velo_command::protocol::IpcRequest::Control(
                    velo_command::protocol::ControlRequest::Shutdown,
                ),
            )
            .await
            .unwrap();
            let _ =
                velo_command::ipc::read_frame::<_, velo_command::protocol::Reply>(&mut conn).await;
            assert!(child.wait().unwrap().success());
        }
    });
}
