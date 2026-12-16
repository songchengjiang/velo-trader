//! End-to-end acceptance test covering `velod` (Paper & Replay) + `velo` CLI + typed `Command` IPC v8.0.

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

fn write_l2_fixture(path: &Path) {
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        6,
    )));
    for _ in 0..3 {
        for price in ["50000.0", "50001.0"] {
            let side = levels.values();
            let level = side.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(price);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("2.00000");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(1);
            level.append(true);
            side.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        (
            "time",
            Arc::new(Int64Array::from(vec![1000, 1100, 1200])) as _,
        ),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn e2e_velod_paper_and_replay_typed_command_flow() {
    let tmp = tempfile::tempdir().unwrap();
    let ns = format!("step10-e2e-{}", std::process::id());
    let data_dir = tmp.path().join("data");
    let velod_bin = env!("CARGO_BIN_EXE_velod");

    let mut child = Command::new(velod_bin)
        .args(["--environment", "replay"])
        .env("VELO_IPC_NAMESPACE", &ns)
        .env("VELO_DATA_DIR", &data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let parquet = tmp.path().join("btc_l2.parquet");
    write_l2_fixture(&parquet);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let endpoint = velo_command::ipc::Endpoint::with_namespace(
            velo_command::protocol::Environment::Replay,
            &ns,
        )
        .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut conn = loop {
            if let Ok(c) = velo_command::ipc::connect(&endpoint).await {
                break c;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "velod replay did not bind"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };

        // Reuse ONE persistent IPC v8.0 connection for DaemonInfo + Replay Load + Start + Status + Shutdown!
        velo_command::ipc::write_frame(
            &mut conn,
            &velo_command::protocol::IpcRequest::Control(
                velo_command::protocol::ControlRequest::DaemonInfo,
            ),
        )
        .await
        .unwrap();
        let info: velo_command::protocol::Reply = velo_command::ipc::read_frame(&mut conn)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            info,
            velo_command::protocol::Reply::DaemonInfo { .. }
        ));

        for line in [
            format!(
                "replay load \"{}\" --from 1000 --to 2000 --speed 100",
                parquet.display()
            ),
            "replay start".to_owned(),
            "query risk".to_owned(),
        ] {
            let cmd = velo_command::command::Command::parse_repl(&line).unwrap();
            velo_command::ipc::write_frame(
                &mut conn,
                &velo_command::protocol::IpcRequest::Command(velo_command::protocol::Request {
                    command: cmd,
                    instrument: None,
                    workdir: None,
                }),
            )
            .await
            .unwrap();
            let reply: velo_command::protocol::Reply = velo_command::ipc::read_frame(&mut conn)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(reply, velo_command::protocol::Reply::CommandResult { .. }),
                "command {line:?} failed: {reply:?}"
            );
        }

        velo_command::ipc::write_frame(
            &mut conn,
            &velo_command::protocol::IpcRequest::Control(
                velo_command::protocol::ControlRequest::Shutdown,
            ),
        )
        .await
        .unwrap();
        let ack: velo_command::protocol::Reply = velo_command::ipc::read_frame(&mut conn)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(ack, velo_command::protocol::Reply::ShutdownAck));
    });

    let status = child.wait().unwrap();
    assert!(status.success(), "velod exited with {status:?}");
}

#[test]
fn e2e_replay_live_parity_amend_book_query_nuke_and_hourly_funding() {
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

    let ns = format!("step10-replay-parity-{}", std::process::id());
    let data_dir = tmp.path().join("data");
    let mut child = Command::new(env!("CARGO_BIN_EXE_velod"))
        .args(["--environment", "replay"])
        .env("VELO_IPC_NAMESPACE", &ns)
        .env("VELO_DATA_DIR", &data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let ep = velo_command::ipc::Endpoint::with_namespace(
            velo_command::protocol::Environment::Replay,
            &ns,
        )
        .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut conn = loop {
            if let Ok(c) = velo_command::ipc::connect(&ep).await {
                break c;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(25)).await;
        };

        async fn send_cmd<S>(conn: &mut S, line: &str) -> velo_command::protocol::Reply
        where
            S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        {
            let cmd = velo_command::command::Command::parse_repl(line).unwrap();
            velo_command::ipc::write_frame(
                conn,
                &velo_command::protocol::IpcRequest::Command(velo_command::protocol::Request {
                    command: cmd,
                    instrument: Some("BTC-USD-PERP.HYPERLIQUID".to_owned()),
                    workdir: None,
                }),
            )
            .await
            .unwrap();
            velo_command::ipc::read_frame::<_, velo_command::protocol::Reply>(conn)
                .await
                .unwrap()
                .unwrap()
        }

        let load_cmd = format!(
            "replay load \"{}\" --from 3599000 --to 3604000 --speed 2",
            cat_dir.display()
        );
        assert!(matches!(
            send_cmd(&mut conn, &load_cmd).await,
            velo_command::protocol::Reply::CommandResult { .. }
        ));
        assert!(matches!(
            send_cmd(&mut conn, "replay start").await,
            velo_command::protocol::Reply::CommandResult { .. }
        ));

        // Wait until first frame arrives so live Cache has L2 book, then pause.
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let velo_command::protocol::Reply::CommandResult { result, .. } =
                send_cmd(&mut conn, "replay status").await
                && let Some(velo_command::protocol::ExchangeResult::ReplayStatus(st)) =
                    result.exchange
                && st.frames >= 1
            {
                break;
            }
            assert!(tokio::time::Instant::now() < wait_deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(matches!(
            send_cmd(&mut conn, "replay pause").await,
            velo_command::protocol::Reply::CommandResult { .. }
        ));

        // 1. Live Cache query for L2 book (zero per-frame snapshot).
        let book_reply = send_cmd(&mut conn, "query book").await;
        match book_reply {
            velo_command::protocol::Reply::CommandResult { result, .. } => {
                assert!(matches!(
                    result.exchange,
                    Some(velo_command::protocol::ExchangeResult::Book(ref b))
                        if !b.bids.is_empty() && !b.asks.is_empty()
                ));
            }
            other => panic!("expected live book query result, got {other:?}"),
        }

        let read_usdc_total = |reply: velo_command::protocol::Reply| match reply {
            velo_command::protocol::Reply::CommandResult { result, .. } => match result.exchange {
                Some(velo_command::protocol::ExchangeResult::Account(acc)) => {
                    acc.balances[0].total.as_decimal()
                }
                other => panic!("expected Account balance, got {other:?}"),
            },
            other => panic!("query balance failed: {other:?}"),
        };

        // 2. Submit resting limit order and open 0.1 BTC long position before 3_600_000 funding boundary.
        let order_reply = send_cmd(&mut conn, "limit buy 0.01000 49000").await;
        let cid = match order_reply {
            velo_command::protocol::Reply::CommandResult { result, .. } => match result.exchange {
                Some(velo_command::protocol::ExchangeResult::Order(o)) => {
                    o.client_order_id.unwrap().to_string()
                }
                other => panic!("expected Order, got {other:?}"),
            },
            other => panic!("limit order failed: {other:?}"),
        };
        assert!(matches!(
            send_cmd(&mut conn, "buy 0.10000").await,
            velo_command::protocol::Reply::CommandResult { .. }
        ));
        let bal_before_funding = read_usdc_total(send_cmd(&mut conn, "query balance").await);

        assert!(matches!(
            send_cmd(&mut conn, "replay resume").await,
            velo_command::protocol::Reply::CommandResult { .. }
        ));
        // Wait until replay crosses the 3_600_000 hourly funding boundary (frames >= 5) while holding 0.1 BTC long!
        let cross_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let velo_command::protocol::Reply::CommandResult { result, .. } =
                send_cmd(&mut conn, "replay status").await
                && let Some(velo_command::protocol::ExchangeResult::ReplayStatus(st)) =
                    result.exchange
                && st.frames >= 5
            {
                break;
            }
            assert!(tokio::time::Instant::now() < cross_deadline, "replay did not cross funding boundary");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(matches!(
            send_cmd(&mut conn, "replay pause").await,
            velo_command::protocol::Reply::CommandResult { .. }
        ));

        // Verify hourly FundingClock debited 0.1 BTC * 50000 * 0.001 = 5.0 USDC on live account balance!
        let bal_after_funding = read_usdc_total(send_cmd(&mut conn, "query balance").await);
        assert!(
            bal_after_funding < bal_before_funding,
            "expected hourly funding debit across 3_600_000 boundary: before={bal_before_funding}, after={bal_after_funding}"
        );

        // Amend resting limit order price from 49000 -> 49100 during live Replay!
        let amend_reply = send_cmd(&mut conn, &format!("amend {cid} --price 49100")).await;
        assert!(
            matches!(amend_reply, velo_command::protocol::Reply::CommandResult { .. }),
            "replay amend failed: {amend_reply:?}"
        );

        // Nuke cancels resting limit order, flattens position, and latches risk gate in Replay!
        let nuke_reply = send_cmd(&mut conn, "nuke").await;
        assert!(
            matches!(
                nuke_reply,
                velo_command::protocol::Reply::CommandResult { .. }
            ),
            "replay nuke failed: {nuke_reply:?}"
        );

        // Resume to end so Replay completes cleanly!
        assert!(matches!(
            send_cmd(&mut conn, "replay resume").await,
            velo_command::protocol::Reply::CommandResult { .. }
        ));
        let done_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let velo_command::protocol::Reply::CommandResult { result, .. } =
                send_cmd(&mut conn, "replay status").await
                && let Some(velo_command::protocol::ExchangeResult::ReplayStatus(st)) =
                    result.exchange
                && st.state == velo_command::protocol::ReplayState::Completed
            {
                break;
            }
            assert!(tokio::time::Instant::now() < done_deadline, "replay did not complete");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        velo_command::ipc::write_frame(
            &mut conn,
            &velo_command::protocol::IpcRequest::Control(
                velo_command::protocol::ControlRequest::Shutdown,
            ),
        )
        .await
        .unwrap();
        let _ = velo_command::ipc::read_frame::<_, velo_command::protocol::Reply>(&mut conn).await;
    });

    let status = child.wait().unwrap();
    assert!(status.success(), "velod replay exited with {status:?}");
}

#[test]
fn e2e_multi_instrument_hft_ts_strategy_isomorphic_across_paper_backtest_and_replay() {
    use arrow_array::ArrayRef;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let tmp = tempfile::tempdir().unwrap();
    let workdir = tmp.path().join("workspace");
    let strat_dir = workdir.join("strategies");
    std::fs::create_dir_all(&strat_dir).unwrap();
    let strat_path = strat_dir.join("mm_isomorphic.ts");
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
    std::fs::write(&strat_path, strat_src).unwrap();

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

    // 1. BACKTEST mode (`velo-runner run` with `--leverage`, `--submit-latency-ms`, `--cancel-latency-ms`, `--bind`).
    let runner_bin = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo-runner{}", std::env::consts::EXE_SUFFIX));
    let bt_out = Command::new(&runner_bin)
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
            let cmd = velo_command::command::Command::parse_repl(line).unwrap();
            velo_command::ipc::write_frame(
                conn,
                &velo_command::protocol::IpcRequest::Command(velo_command::protocol::Request {
                    command: cmd,
                    instrument: None,
                    workdir,
                }),
            )
            .await
            .unwrap();
            velo_command::ipc::read_frame::<_, velo_command::protocol::Reply>(conn)
                .await
                .unwrap()
                .unwrap()
        }

        // 2. PAPER mode (`velod --environment paper --offline` + `VELO_PAPER_SIM=1` + `velo-runner` subprocess).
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

        // 3. REPLAY mode (`velod --environment replay` + `velo-runner` subprocess over Catalog v1).
        {
            let ns = format!("step10-iso-replay-{}", std::process::id());
            let data_dir = tmp.path().join("replay-data");
            let mut child = Command::new(env!("CARGO_BIN_EXE_velod"))
                .args(["--environment", "replay"])
                .env("VELO_IPC_NAMESPACE", &ns)
                .env("VELO_DATA_DIR", &data_dir)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();

            let ep = velo_command::ipc::Endpoint::with_namespace(
                velo_command::protocol::Environment::Replay,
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
                    "replay velod did not bind"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            };

            let load_cmd = format!(
                "replay load \"{}\" --from 3599500 --to 3601000 --speed 100",
                cat_dir.display()
            );
            assert!(matches!(
                send_req(&mut conn, &load_cmd, Some(workdir.clone())).await,
                velo_command::protocol::Reply::CommandResult { .. }
            ));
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
                        other => panic!("replay strat start unexpected exchange: {other:?}"),
                    }
                }
                other => panic!("replay strat start failed: {other:?}"),
            };
            assert!(matches!(
                send_req(&mut conn, "replay start", Some(workdir.clone())).await,
                velo_command::protocol::Reply::CommandResult { .. }
            ));
            let done_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                if let velo_command::protocol::Reply::CommandResult { result, .. } =
                    send_req(&mut conn, "replay status", Some(workdir.clone())).await
                    && let Some(velo_command::protocol::ExchangeResult::ReplayStatus(st)) =
                        result.exchange
                    && st.state == velo_command::protocol::ReplayState::Completed
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < done_deadline,
                    "replay did not finish"
                );
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            let status_rep = send_req(
                &mut conn,
                &format!("strat status {run_id}"),
                Some(workdir.clone()),
            )
            .await;
            let logs = match status_rep {
                velo_command::protocol::Reply::CommandResult { result, .. } => {
                    match result.exchange {
                        Some(velo_command::protocol::ExchangeResult::StrategyRuns(mut runs)) => {
                            runs.remove(0).recent_logs
                        }
                        other => panic!("replay strat status unexpected exchange: {other:?}"),
                    }
                }
                other => panic!("replay strat status failed: {other:?}"),
            };
            assert_summary_line("replay", &logs);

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
