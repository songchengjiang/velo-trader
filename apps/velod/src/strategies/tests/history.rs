use crate::strategies::{SupervisorBackend, VeloStrategySupervisor, history::HistoryWriter};
use std::{fs, time::Duration};
use tokio::{task::LocalSet, time::timeout};
use velo_command::{command::StratCmd, strategy::StrategyState};
use velo_storage::run_history::RunHistory;

#[tokio::test]
async fn shutdown_flushes_metadata_but_restart_has_no_run_or_resume_authority() {
    LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let base = dir.path().join("config/runs.json");
            let launch = || {
                let supervisor =
                    VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
                let history = RunHistory::open(base.clone(), "fixture").unwrap();
                supervisor.runs.borrow_mut().history = Some(HistoryWriter::spawn(history));
                supervisor
            };
            fs::create_dir(dir.path().join("strategies")).unwrap();
            velo_command::test_project::write_test_strategy_project(
                dir.path().join("strategies/sample"),
                r#"
            export default {
                params: { spread: { type: "number", default: 5, min: 1, max: 50 } },
                on_start(ctx) { ctx.log("PRIVATE"); },
                on_quote() {}
            };
        "#,
            )
            .unwrap();
            let supervisor = launch();
            let cmd = StratCmd::Start {
                artifact: None,
                expected_ipc_schema_version: Some(1),
                expected_engine_parity_version: Some(1),
                expected_sdk_sha256: Some(velo_command::sdk_assets::SDK_SHA256.clone()),
                decision_log: Default::default(),
                decision_sample: 1,
                log_level: Default::default(),
                prebuilt: false,
                bundle: Some(Box::new(velo_command::test_project::bundle(
                    dir.path().join("strategies").join("sample"),
                ))),
                name: "sample".into(),
                symbol: Some("BTC".into()),
                bind: vec![],
                candle: None,
                bar_source: None,
                params: vec![],
            };
            let initial = supervisor
                .handle(&cmd, None, false)
                .await
                .unwrap()
                .remove(0);
            let mut status = supervisor.runs.borrow().entries[0].status.clone();
            let state = timeout(
                Duration::from_secs(5),
                status.wait_for(|s| s.state != StrategyState::Starting),
            )
            .await
            .unwrap()
            .unwrap()
            .state;
            assert_eq!(state, StrategyState::Running);
            supervisor
                .set_params(&initial.run_id, &["spread=7".parse().unwrap()], Some(1))
                .await
                .unwrap();
            // Simulate a second supervisor aborted before delivering terminal
            // status. A surviving run handle must not hold the writer open.
            let abandoned = supervisor.runs.borrow_mut().register().unwrap();
            let mut pending = initial.clone();
            pending.run_id.clone_from(&abandoned.id);
            abandoned.record_start(&pending, &[], Default::default());
            timeout(Duration::from_secs(5), supervisor.shutdown())
                .await
                .unwrap();
            drop(abandoned);

            let path = fs::read_dir(base.parent().unwrap())
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let bytes = fs::read_to_string(path).unwrap();
            assert!(!bytes.contains("PRIVATE") && !bytes.contains("spread"));
            let file: serde_json::Value = serde_json::from_str(&bytes).unwrap();
            assert_eq!(file["schema_version"], 1);
            let records = file["runs"].as_array().unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0]["run_id"], pending.run_id);
            assert_eq!(records[0]["interrupted"], true);
            let r = &records[1];
            assert_eq!(r["run_id"], initial.run_id);
            assert_eq!(r["strategy_id"], format!("VELO-STRAT-{}", initial.run_id));
            assert_eq!(r["source_sha256"], initial.version);
            assert_eq!(r["param_version"], 2);
            assert_eq!(r["state"], "stopped");
            assert_eq!(r["interrupted"], false);

            let restarted = launch();
            assert!(
                restarted
                    .handle(&StratCmd::List, None, false)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let resume = StratCmd::Resume {
                target: initial.run_id,
            };
            assert_eq!(
                restarted
                    .handle(&resume, None, false)
                    .await
                    .unwrap_err()
                    .code,
                "strategy_not_found"
            );
            restarted.shutdown().await;
        })
        .await;
}
