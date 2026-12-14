use super::*;
use velo_command::protocol::SmartOrderSummary;

#[path = "reviewer_edges.rs"]
mod reviewer_edges;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    FirstWrite,
    BackgroundRetry,
    RepeatCancel,
    WaitingCancel,
    FrozenOwner,
    ReplacedOwner,
    HardKill,
}

const CRASH_ROOT: &str = "VELO_TEST_S3_CRASH_ROOT";

#[test]
fn publishes_on_first_terminal_commit() {
    check_publication(Commit::FirstWrite);
}

#[test]
fn hides_terminal_through_failed_background_writes_then_publishes_once() {
    check_publication(Commit::BackgroundRetry);
}

#[test]
fn publishes_on_repeat_cancel_commit() {
    check_publication(Commit::RepeatCancel);
}

#[test]
fn publishes_on_waiting_cancel_commit() {
    check_publication(Commit::WaitingCancel);
}

#[test]
fn retry_does_not_publish_to_frozen_owner() {
    check_publication(Commit::FrozenOwner);
}

#[test]
fn retry_does_not_publish_to_original_or_same_name_replacement() {
    check_publication(Commit::ReplacedOwner);
}

#[test]
fn hard_kill_during_failed_terminal_commit_recovers_without_replay() {
    if std::env::var_os(CRASH_ROOT).is_some() {
        check_publication(Commit::HardKill);
        unreachable!("the parent process must kill the faulted child");
    }
    run_isolated_local_test(|| async {
        let root = TempDir::new().unwrap();
        let ready = root.path().join("terminal-pending");
        let log = std::fs::File::create(root.path().join("child.log")).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "terminal_publication::hard_kill_during_failed_terminal_commit_recovers_without_replay",
                "--nocapture",
            ])
            .current_dir(root.path())
            .env(CRASH_ROOT, root.path())
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0800_0000);
        }
        let mut child = tokio::process::Command::from(command)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        wait_for(|| {
            assert!(
                child.try_wait().unwrap().is_none(),
                "faulted process exited early: {}",
                std::fs::read_to_string(root.path().join("child.log")).unwrap()
            );
            ready.is_file()
        })
        .await;
        child.kill().await.unwrap();
        assert!(!child.wait().await.unwrap().success());
        let parent_id = std::fs::read_to_string(ready).unwrap();

        let db_path = root.path().join("terminal_publication.sqlite");
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let committed = || {
            raw.query_row(
                "SELECT status, filled_qty FROM smart_order_parents WHERE parent_id = ?1",
                [&parent_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .unwrap()
        };
        let (status, filled) = committed();
        assert_eq!(status, "canceling");
        assert_eq!(dec(&filled), dec("0.005"));
        raw.execute_batch("DROP TRIGGER reject_terminal").unwrap();

        let state = MockVenueState::new("50000", "50010");
        state.apply_fill("BTC", "B", dec("0.005"));
        let next_oid = state.next_oid.load(Ordering::SeqCst);
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let sid = StrategyId::from("VELO-STRAT-publication");
        let epoch = ctx.owner_epoch();
        let inst = ctx.resolve_instrument("BTC").unwrap();
        let (_, mut rx) = attach_live_strategy_instance(&ctx, sid, inst.id(), 2, true);
        mgr.recover_from_db().await.unwrap();
        wait_for(|| committed().0 == "canceled").await;
        assert_eq!(dec(&committed().1), dec("0.005"));
        let algos = mgr.query_parents(Some("BTC")).unwrap();
        assert_eq!(algos.len(), 1);
        assert_eq!(algos[0].parent_id, parent_id);
        assert_eq!(algos[0].status, "canceled");
        assert!(algos[0].active_child_id.is_none());
        assert!(!mgr.has_active_parents());
        assert!(!ctx.risk_gate.has_parent_algo_reservation(&parent_id));
        assert!(
            mgr.query_parents_for_strategy(sid, epoch, 2, None)
                .unwrap()
                .is_empty()
        );
        assert!(drain_updates(&mut rx, &parent_id).is_empty());
        assert_eq!(state.next_oid.load(Ordering::SeqCst), next_oid);
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

fn drain_updates(
    rx: &mut mpsc::UnboundedReceiver<StrategyExecutionEvent>,
    parent_id: &str,
) -> Vec<SmartOrderSummary> {
    let mut updates = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if let StrategyExecutionEvent::SmartOrderUpdated(event) = event
            && event.parent.parent_id == parent_id
        {
            updates.push(event.parent);
        }
    }
    updates
}

async fn wait_for(mut condition: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fixture did not reach the expected state");
}

fn check_publication(commit: Commit) {
    run_isolated_local_test(move || async move {
        let tmp = (commit != Commit::HardKill).then(|| TempDir::new().unwrap());
        let crash_root = std::env::var_os(CRASH_ROOT).map(PathBuf::from);
        let root = tmp
            .as_ref()
            .map(TempDir::path)
            .or(crash_root.as_deref())
            .unwrap();
        let db_path = root.join("terminal_publication.sqlite");
        let state = MockVenueState::new("50000", "50010");
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let inst = ctx.resolve_instrument("BTC").unwrap();
        let sid = StrategyId::from("VELO-STRAT-publication");
        let epoch = ctx.owner_epoch();
        let (_, mut rx) = attach_live_strategy_instance(&ctx, sid, inst.id(), 1, true);
        let submitted = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: "49000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected a smart order");
        };
        let parent_id = parent.parent_id.as_str();
        let owned_query = || {
            let mut algos = mgr
                .query_parents_for_strategy(sid, epoch, 1, Some("BTC"))
                .unwrap();
            assert_eq!(algos.len(), 1);
            let summary = algos.pop().unwrap();
            assert_eq!(summary.parent_id, parent_id);
            summary
        };
        assert!(
            drain_updates(&mut rx, parent_id)
                .iter()
                .any(|p| p.status == "active")
        );
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let oid = state.open_orders.lock().unwrap()[0].oid;
        let next_oid = state.next_oid.load(Ordering::SeqCst);
        state.inject_fill_by_oid(oid, dec("0.005"), 1_700_000_020_000);
        wait_for(|| owned_query().filled_qty == dec("0.005")).await;

        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let committed_status = || {
            raw.query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [parent_id],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
        };
        if commit != Commit::FirstWrite {
            raw.execute_batch(
                "CREATE TRIGGER reject_terminal BEFORE UPDATE ON smart_order_parents
                 WHEN NEW.status = 'canceled'
                 BEGIN SELECT RAISE(ABORT, 'fixture rejected terminal commit'); END;",
            )
            .unwrap();
        }
        let mut cancel = std::pin::pin!(mgr.cancel_strategy_parent(sid, 1, parent_id));
        assert!(futures::poll!(&mut cancel).is_pending());
        wait_for(|| state.cancel_request_count.load(Ordering::SeqCst) == 1).await;
        assert_eq!(committed_status(), "canceling");
        assert!(
            drain_updates(&mut rx, parent_id)
                .iter()
                .any(|p| p.status == "canceling")
        );
        let fence = ctx.intent_db().unwrap().persistence_fence();
        let mut seq = fence.current_seq() + 1;
        state.inject_cancel_by_oid(oid, 1_700_000_021_000);

        let mut replacement_rx = None;
        if commit != Commit::FirstWrite {
            timeout(WAIT, async {
                let mut rejected = 0;
                while rejected < 3 {
                    if let Err(error) = fence.wait_persisted(seq).await
                        && error.contains("fixture rejected terminal commit")
                    {
                        rejected += 1;
                    }
                    seq += 1;
                }
            })
            .await
            .expect("initial commit and two driver retries must reach the fault");
            assert_eq!(committed_status(), "canceling");
            let reply = ctx
                .execute_manual_command(&parse_command("query algos for BTC").unwrap(), None)
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrders(manual)) = reply.exchange else {
                panic!("expected manual query algos");
            };
            assert_eq!(manual.len(), 1);
            assert_eq!(manual[0].parent_id, parent_id);
            let owned = owned_query();
            let early = drain_updates(&mut rx, parent_id);
            eprintln!(
                "{commit:?}: SQLite=canceling, manual={}, strategy={}, early updates={:?}",
                manual[0].status,
                owned.status,
                early.iter().map(|p| p.status.as_str()).collect::<Vec<_>>()
            );
            assert_eq!(
                (
                    manual[0].status.as_str(),
                    owned.status.as_str(),
                    early.len()
                ),
                ("canceling", "canceling", 0),
                "neither query nor the matching strategy channel may publish an uncommitted terminal"
            );
            assert!(mgr.has_active_parents());
            assert!(ctx.risk_gate.has_parent_algo_reservation(parent_id));
            assert_eq!(ctx.risk_gate.parent_algo_release_count(parent_id), 0);
            assert_eq!(state.next_oid.load(Ordering::SeqCst), next_oid);
            assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 1);
            if commit != Commit::WaitingCancel {
                let error = cancel.as_mut().await.unwrap_err();
                assert_eq!(error.code, "algo_persist_failed");
            }
            if commit == Commit::HardKill {
                let staged = root.join("terminal-pending.tmp");
                std::fs::write(&staged, parent_id).unwrap();
                std::fs::rename(staged, root.join("terminal-pending")).unwrap();
                std::future::pending::<()>().await;
            }
            match commit {
                Commit::FrozenOwner => mgr.fence_strategy_parents(sid, epoch, 1),
                Commit::ReplacedOwner => {
                    mgr.fence_strategy_parents(sid, epoch, 1);
                    assert!(ctx.unregister_strategy_instance(sid, epoch, 1));
                    ctx.remove_strategy(&sid).unwrap();
                    let (_, new_rx) = attach_live_strategy_instance(&ctx, sid, inst.id(), 2, true);
                    replacement_rx = Some(new_rx);
                    assert!(
                        mgr.query_parents_for_strategy(sid, epoch, 2, None)
                            .unwrap()
                            .is_empty()
                    );
                }
                _ => {}
            }
            raw.execute_batch("DROP TRIGGER reject_terminal").unwrap();
        }

        // Explicit retry and resuming the parked cancel are polled before yielding to the driver.
        match commit {
            Commit::FirstWrite | Commit::WaitingCancel => {
                assert_eq!(cancel.await.unwrap().status, "canceled");
            }
            Commit::RepeatCancel => {
                let retry = mgr.cancel_strategy_parent(sid, 1, parent_id);
                let mut retry = std::pin::pin!(retry);
                let std::task::Poll::Ready(result) = futures::poll!(&mut retry) else {
                    panic!("repeat cancel must commit without waiting for the driver");
                };
                assert_eq!(result.unwrap().status, "canceled");
            }
            _ => wait_for(|| committed_status() == "canceled").await,
        }
        assert_eq!(committed_status(), "canceled");
        assert_eq!(owned_query().status, "canceled");
        assert_eq!(owned_query().filled_qty, dec("0.005"));
        let updates = drain_updates(&mut rx, parent_id);
        if matches!(commit, Commit::FrozenOwner | Commit::ReplacedOwner) {
            assert!(updates.is_empty());
        } else {
            assert_eq!(updates.len(), 1);
            assert_eq!(updates[0].status, "canceled");
            assert_eq!(updates[0].filled_qty, dec("0.005"));
        }
        assert!(!mgr.has_active_parents());
        assert!(!ctx.risk_gate.has_parent_algo_reservation(parent_id));
        assert_eq!(ctx.risk_gate.parent_algo_release_count(parent_id), 1);
        assert_eq!(
            mgr.cancel_parent(parent_id).await.unwrap().status,
            "canceled"
        );
        assert_eq!(owned_query().status, "canceled");
        tokio::time::sleep(Duration::from_millis(75)).await;
        assert!(drain_updates(&mut rx, parent_id).is_empty());
        if let Some(mut rx) = replacement_rx {
            assert!(drain_updates(&mut rx, parent_id).is_empty());
        }
        assert_eq!(ctx.risk_gate.parent_algo_release_count(parent_id), 1);
        assert_eq!(state.next_oid.load(Ordering::SeqCst), next_oid);
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 1);

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}
