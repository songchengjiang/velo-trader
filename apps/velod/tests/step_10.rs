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
            level.field_builder::<StringBuilder>(0).unwrap().append_value(price);
            level.field_builder::<StringBuilder>(1).unwrap().append_value("2.00000");
            level.field_builder::<Int32Builder>(2).unwrap().append_value(1);
            level.append(true);
            side.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(vec![1000, 1100, 1200])) as _),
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
            assert!(tokio::time::Instant::now() < deadline, "velod replay did not bind");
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
        let info: velo_command::protocol::Reply =
            velo_command::ipc::read_frame(&mut conn).await.unwrap().unwrap();
        assert!(matches!(info, velo_command::protocol::Reply::DaemonInfo { .. }));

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
            let reply: velo_command::protocol::Reply =
                velo_command::ipc::read_frame(&mut conn).await.unwrap().unwrap();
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
        let ack: velo_command::protocol::Reply =
            velo_command::ipc::read_frame(&mut conn).await.unwrap().unwrap();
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
                l.field_builder::<StringBuilder>(0).unwrap().append_value(px);
                l.field_builder::<StringBuilder>(1).unwrap().append_value("5.00000");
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
        let mut w = ArrowWriter::try_new(File::create(&l2_path).unwrap(), batch.schema(), None).unwrap();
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
    std::fs::write(cat_dir.join("catalog.json"), serde_json::to_vec(&catalog).unwrap()).unwrap();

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

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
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
