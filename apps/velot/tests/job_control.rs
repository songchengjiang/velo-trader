// SPDX-License-Identifier: LGPL-3.0-or-later
//! Cancel a real export while the reader is paused, then disconnect a second
//! exporter mid-stream. A separate client must still be able to complete work.
use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;
use std::{fs, path::Path, sync::Arc};

use std::{process::Stdio, time::Duration};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};
use velo_command::{
    ipc::{Endpoint, connect, read_frame, write_frame},
    jobs::*,
    protocol::{ControlRequest, Environment, IpcRequest, Reply},
};

fn write_l2_parquet(path: &Path, rows: &[(i64, &str, &str)]) {
    let times: Vec<i64> = rows.iter().map(|(t, _, _)| *t).collect();
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        rows.len() * 2,
    )));
    for &(_, bid, ask) in rows {
        for px in [bid, ask] {
            let sides = levels.values();
            let level = sides.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(px);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("2.00000");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(1);
            level.append(true);
            sides.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(times)) as _),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

async fn read_first_chunk(
    pipe: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin),
    id: u64,
) {
    assert!(matches!(
        read_frame(pipe).await.unwrap(),
        Some(JobEvent::BacktestAccepted { job_id }) if job_id == id
    ));
    loop {
        match read_frame::<_, JobEvent>(pipe).await.unwrap().unwrap() {
            // The real CLI keeps the control side alive during computation.
            // A slow debug build may take longer than FRAME_TIMEOUT to export.
            JobEvent::Heartbeat => write_frame(pipe, &JobControl::Heartbeat).await.unwrap(),
            JobEvent::Chunk {
                job_id,
                kind: StreamKind::Trades,
                seq: 0,
                data,
            } => {
                assert_eq!(job_id, id);
                assert_eq!(data.len(), CHUNK_BYTES);
                return;
            }
            JobEvent::Finished { error, .. } => panic!("job ended early: {error:?}"),
            _ => panic!("expected a trades chunk"),
        }
    }
}

#[tokio::test]
async fn slow_export_supports_peer_jobs_cancel_and_disconnect() {
    let temp = tempfile::tempdir().unwrap();
    let rows: Vec<_> = (1..=7500).map(|n| (n * 10, "50000.0", "50001.0")).collect();
    write_l2_parquet(&temp.path().join("book.parquet"), &rows);
    velo_command::test_project::write_test_strategy_project(
        temp.path().join("trade"),
        r#"import { VeloStrategy } from "@velo/strategy-sdk";
let n = 0;
export default VeloStrategy({
    on_quote(ctx) {
        ctx.trade.market({side: ++n % 2 ? "BUY" : "SELL", amount: "0.00100"});
    }
});"#,
    )
    .unwrap();
    let namespace = format!("export-audit-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Backtest, &namespace).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_velot"))
        .env("VELO_IPC_NAMESPACE", &namespace)
        .env("VELO_DATA_DIR", temp.path())
        .args(["serve", "--idle-timeout-secs", "60"])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let exercise = async {
        let mut control = loop {
            if let Ok(conn) = connect(&endpoint).await {
                break conn;
            }
            assert!(child.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(40)).await;
        };
        write_frame(
            &mut control,
            &IpcRequest::Control(ControlRequest::DaemonInfo),
        )
        .await
        .unwrap();
        let Some(Reply::DaemonInfo { info }) = read_frame(&mut control).await.unwrap() else {
            panic!("no daemon info")
        };
        assert_eq!(info.active_jobs, Some(0));
        drop(control);
        let request = |request_id, export| {
            let args = if export {
                "run --parquet book.parquet --strategy trade --from 10 --to 75010 \
                 --funding disabled --json --export-trades local.csv"
            } else {
                "run --help"
            };
            IpcRequest::Backtest(JobRequest {
                bundles: vec![velo_command::test_project::bundle(
                    temp.path().join("trade"),
                )],
                server_instance_id: info.server_instance_id.clone().unwrap(),
                session_id: format!("export-{request_id}"),
                request_id,
                args: args.split_whitespace().map(str::to_owned).collect(),
                cwd: temp.path().to_owned(),
            })
        };
        // Direct IPC still carries a bare report. Verify the compact bytes
        // before exercising backpressure and cancellation on the long run.
        let mut short = connect(&endpoint).await.unwrap();
        let IpcRequest::Backtest(mut job) = request(5, true) else {
            unreachable!()
        };
        *job.args.iter_mut().find(|a| *a == "75010").unwrap() = "40".into();
        write_frame(&mut short, &IpcRequest::Backtest(job))
            .await
            .unwrap();
        let mut report = Vec::new();
        let mut verified = false;
        loop {
            match read_frame(&mut short).await.unwrap().unwrap() {
                JobEvent::Chunk {
                    kind: StreamKind::Report,
                    data,
                    ..
                } => report.extend(data),
                JobEvent::End {
                    kind: StreamKind::Report,
                    total_bytes,
                    sha256,
                    ..
                } => {
                    use sha2::{Digest, Sha256};
                    assert_eq!(total_bytes, report.len() as u64);
                    assert_eq!(sha256, format!("{:x}", Sha256::digest(&report)));
                    verified = true;
                }
                JobEvent::Finished { code: 0, .. } => break,
                failure @ (JobEvent::Finished { .. } | JobEvent::BacktestCanceled { .. }) => {
                    panic!("{failure:?}")
                }
                _ => {}
            }
        }
        assert!(verified && report.ends_with(b"\n"));
        assert!(!report[..report.len() - 1].contains(&b'\n'));
        let value: serde_json::Value = serde_json::from_slice(&report).unwrap();
        assert_eq!(value["status"], "completed");
        assert!(value.get("data").is_none());
        drop(short);
        for id in [1, 3] {
            let mut heavy = connect(&endpoint).await.unwrap();
            write_frame(&mut heavy, &request(id, true)).await.unwrap();
            read_first_chunk(&mut heavy, id).await;
            let mut query = connect(&endpoint).await.unwrap();
            write_frame(&mut query, &IpcRequest::Control(ControlRequest::DaemonInfo))
                .await
                .unwrap();
            let Some(Reply::DaemonInfo { info }) = read_frame(&mut query).await.unwrap() else {
                panic!("missing job count");
            };
            assert!(info.active_jobs.is_some_and(|n| n >= 1));
            drop(query);
            // Stop reading while the other client runs. Do not consume the
            // export until the helper has received its own terminal event.
            sleep(Duration::from_millis(150)).await;
            if id == 1 {
                write_frame(&mut heavy, &JobControl::Cancel { job_id: id })
                    .await
                    .unwrap();
            }
            let mut other = connect(&endpoint).await.unwrap();
            write_frame(&mut other, &request(id + 1, false))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                loop {
                    match read_frame::<_, JobEvent>(&mut other)
                        .await
                        .unwrap()
                        .unwrap()
                    {
                        JobEvent::Finished {
                            job_id, code: 0, ..
                        } if job_id == id + 1 => break,
                        JobEvent::Finished { .. } | JobEvent::BacktestCanceled { .. } => {
                            panic!("peer interrupted")
                        }
                        _ => {}
                    }
                }
            })
            .await
            .expect("peer stalled behind a slow export");
            if id == 3 {
                drop(heavy);
                break;
            }
            let mut ack = false;
            loop {
                match read_frame::<_, JobEvent>(&mut heavy)
                    .await
                    .unwrap()
                    .unwrap()
                {
                    JobEvent::CancelAck { job_id } if job_id == id => {
                        assert!(!ack);
                        ack = true;
                    }
                    JobEvent::BacktestCanceled { job_id, .. } if job_id == id => {
                        assert!(ack);
                        break;
                    }
                    JobEvent::Heartbeat => {}
                    JobEvent::Chunk { job_id, .. } if job_id == id && !ack => {}
                    _ => panic!("unexpected event during export cancellation"),
                }
            }
        }
        // Two full exports can outlive the idle control-frame timeout on
        // slower hosts. Shutdown is a separate request on a fresh connection.
        let mut control = connect(&endpoint).await.unwrap();
        write_frame(&mut control, &IpcRequest::Control(ControlRequest::Shutdown))
            .await
            .unwrap();
        assert!(matches!(
            read_frame(&mut control).await.unwrap(),
            Some(Reply::ShutdownAck)
        ));
        assert!(child.wait().await.unwrap().success());
        assert!(!temp.path().join("local.csv").exists());
    };
    timeout(Duration::from_secs(60), exercise)
        .await
        .expect("service failed to drain the disconnected exporter");
}
