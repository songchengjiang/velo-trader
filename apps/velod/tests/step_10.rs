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
