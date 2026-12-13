use super::*;
use velo_engine_core::smart_order_planner::parent_to_summary;
use velod::nuke_manager::EmergencyStopParticipant;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Edge {
    NukeRepeatCancel,
    HandoverWake,
    OutsideHistory,
    ReadUnavailable,
}

#[test]
fn repeated_cancel_reaches_unconfirmed_child_during_nuke_write_fault() {
    check_edge(Edge::NukeRepeatCancel);
}

#[test]
fn manual_retry_wakes_parked_handover_without_other_state_events() {
    check_edge(Edge::HandoverWake);
}

#[test]
fn pending_final_fill_uses_committed_snapshot_outside_history_window() {
    check_edge(Edge::OutsideHistory);
}

#[test]
fn pending_final_fill_uses_committed_snapshot_when_sqlite_read_fails() {
    check_edge(Edge::ReadUnavailable);
}

fn check_edge(edge: Edge) {
    run_isolated_local_test(move || async move {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("terminal-review.sqlite");
        let state = MockVenueState::new("50000", "50010");
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.set_test_clock_ms(Some(100_000));
        mgr.attach_context(&ctx);
        let instrument = ctx.resolve_instrument("BTC").unwrap();
        let sid = StrategyId::from("VELO-STRAT-terminal-review");
        let (_, mut rx) = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);
        let submitted = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: "49000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected a smart order");
        };
        let parent_id = parent.parent_id.as_str();
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let child_oid = state.open_orders.lock().unwrap()[0].oid;
        let next_oid = state.next_oid.load(Ordering::SeqCst);
        state.inject_fill_by_oid(child_oid, dec("0.005"), 1_700_000_020_000);

        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let committed_parent = || {
            let state_json: String = raw
                .query_row(
                    "SELECT state_json FROM smart_order_parents WHERE parent_id = ?1",
                    [parent_id],
                    |row| row.get(0),
                )
                .unwrap();
            serde_json::from_str::<SmartOrderParent>(&state_json).unwrap()
        };
        wait_for(|| committed_parent().filled_qty == dec("0.005")).await;
        let previous = committed_parent();
        assert!(previous.active_child_id.is_some());
        assert!(
            drain_updates(&mut rx, parent_id)
                .iter()
                .any(|p| p.status == "active")
        );

        if edge == Edge::OutsideHistory {
            let db = ctx.intent_db().unwrap();
            let mut historical = previous.clone();
            historical.halt(101_000, "fixture historical row");
            historical.active_child_id = None;
            historical.owner_strategy_id = None;
            for i in 0..200 {
                historical.parent_id = format!("ALGO-history-{i}");
                db.upsert_smart_order_parent(&parent_to_persisted(&historical).unwrap())
                    .unwrap();
            }
            let recent = db.load_smart_order_parents(200).unwrap();
            assert_eq!(recent.len(), 200);
            assert!(recent.iter().all(|row| row.parent_id != parent_id));
        }
        let terminal = match edge {
            Edge::NukeRepeatCancel => "halted",
            Edge::HandoverWake => "canceled",
            Edge::OutsideHistory | Edge::ReadUnavailable => "completed",
        };
        raw.execute_batch(&format!(
            "CREATE TRIGGER reject_review_terminal BEFORE UPDATE ON smart_order_parents
             WHEN NEW.status = '{terminal}'
             BEGIN SELECT RAISE(ABORT, 'review fixture rejected terminal'); END;"
        ))
        .unwrap();
        let fence = ctx.intent_db().unwrap().persistence_fence();
        let mut seq = fence.current_seq() + 1;
        mgr.set_test_clock_ms(Some(101_000));

        match edge {
            Edge::NukeRepeatCancel => {
                let frozen = mgr.freeze_and_cancel_pending().await;
                assert_eq!(frozen.frozen_ids, [parent_id]);
                assert_eq!(frozen.canceled_pending_count, 1);
                assert_eq!(frozen.errors.len(), 1);
                wait_for(|| state.cancel_request_count.load(Ordering::SeqCst) == 1).await;
                assert_eq!(committed_parent().status, SmartOrderStatus::Active);

                let mut repeated = std::pin::pin!(mgr.cancel_parent(parent_id));
                let first_poll = futures::poll!(&mut repeated);
                assert!(
                    first_poll.is_pending(),
                    "repeat cancel must reach the resting child while halted write is rejected: {first_poll:?}"
                );
                wait_for(|| state.cancel_request_count.load(Ordering::SeqCst) >= 2).await;
                assert_eq!(state.open_orders.lock().unwrap().len(), 1);
                assert_eq!(state.open_orders.lock().unwrap()[0].oid, child_oid);
                assert!(ctx.risk_gate.has_parent_algo_reservation(parent_id));
                assert_eq!(ctx.risk_gate.parent_algo_release_count(parent_id), 0);
                assert_eq!(state.next_oid.load(Ordering::SeqCst), next_oid);
                assert!(drain_updates(&mut rx, parent_id).is_empty());
                state.inject_cancel_by_oid(child_oid, 1_700_000_021_000);
                assert_eq!(repeated.await.unwrap_err().code, "algo_persist_failed");
            }
            Edge::HandoverWake => {
                let mut initial = std::pin::pin!(mgr.cancel_parent(parent_id));
                assert!(futures::poll!(&mut initial).is_pending());
                wait_for(|| state.cancel_request_count.load(Ordering::SeqCst) == 1).await;
                assert_eq!(committed_parent().status, SmartOrderStatus::Canceling);
                assert!(
                    drain_updates(&mut rx, parent_id)
                        .iter()
                        .any(|p| p.status == "canceling")
                );
                state.inject_cancel_by_oid(child_oid, 1_700_000_021_000);
                assert_eq!(initial.await.unwrap_err().code, "algo_persist_failed");
            }
            Edge::OutsideHistory | Edge::ReadUnavailable => {
                state.inject_fill_by_oid(child_oid, dec("0.015"), 1_700_000_021_000);
            }
        }

        timeout(WAIT, async {
            loop {
                if let Err(error) = fence.wait_persisted(seq).await
                    && error.contains("review fixture rejected terminal")
                {
                    break;
                }
                seq += 1;
            }
        })
        .await
        .expect("terminal SQLite rejection");
        assert!(mgr.has_active_parents());
        assert!(ctx.risk_gate.has_parent_algo_reservation(parent_id));
        assert_eq!(ctx.risk_gate.parent_algo_release_count(parent_id), 0);
        assert!(drain_updates(&mut rx, parent_id).is_empty());

        if matches!(edge, Edge::OutsideHistory | Edge::ReadUnavailable) {
            let expected = parent_to_summary(&previous);
            assert_eq!(parent_to_summary(&committed_parent()), expected);
            if edge == Edge::ReadUnavailable {
                raw.execute_batch(
                    "ALTER TABLE smart_order_parents RENAME TO smart_order_parents_fixture_parked;",
                )
                .unwrap();
                assert!(
                    ctx.intent_db()
                        .unwrap()
                        .load_smart_order_parents(200)
                        .is_err()
                );
            }
            let manual = ctx
                .execute_manual_command(&parse_command("query algos for BTC").unwrap(), None)
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrders(manual)) = manual.exchange else {
                panic!("expected manual query algos");
            };
            let manual = manual.iter().find(|p| p.parent_id == parent_id).unwrap();
            let owned = mgr
                .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, Some("BTC"))
                .unwrap();
            assert_eq!(owned.len(), 1);
            eprintln!(
                "committed: {}/{:?}, manual: {}/{:?}, strategy: {}/{:?}",
                expected.filled_qty,
                expected.active_child_id,
                manual.filled_qty,
                manual.active_child_id,
                owned[0].filled_qty,
                owned[0].active_child_id
            );
            assert_eq!((manual, &owned[0]), (&expected, &expected));
            if edge == Edge::ReadUnavailable {
                raw.execute_batch(
                    "ALTER TABLE smart_order_parents_fixture_parked RENAME TO smart_order_parents;",
                )
                .unwrap();
            }
        }

        if edge == Edge::HandoverWake {
            let mut handover = std::pin::pin!(mgr.cancel_strategy_parents_for_stop_or_handover(
                sid,
                Some((ctx.owner_epoch(), 1)),
                tokio::time::Instant::now() + Duration::from_secs(3),
                true,
                false,
            ));
            let wakes = Arc::new(WakeCounter(AtomicUsize::new(0)));
            let waker = std::task::Waker::from(Arc::clone(&wakes));
            let mut task = std::task::Context::from_waker(&waker);
            assert!(handover.as_mut().poll(&mut task).is_pending());
            let before = wakes.0.load(Ordering::SeqCst);
            raw.execute_batch("DROP TRIGGER reject_review_terminal")
                .unwrap();
            let mut retry = std::pin::pin!(mgr.cancel_parent(parent_id));
            let std::task::Poll::Ready(result) = futures::poll!(&mut retry) else {
                panic!("manual retry must complete on this poll");
            };
            assert_eq!(result.unwrap().status, terminal);
            assert_eq!(committed_parent().status.as_str(), terminal);
            assert!(
                wakes.0.load(Ordering::SeqCst) > before,
                "manual commit must wake parked handover without a driver tick"
            );
            let std::task::Poll::Ready(result) = handover.as_mut().poll(&mut task) else {
                panic!("handover must resume without waiting for its deadline");
            };
            assert_eq!(result.unwrap(), 1);
        } else {
            raw.execute_batch("DROP TRIGGER reject_review_terminal")
                .unwrap();
            assert_eq!(mgr.cancel_parent(parent_id).await.unwrap().status, terminal);
        }

        let committed = committed_parent();
        assert_eq!(committed.status.as_str(), terminal);
        assert!(committed.active_child_id.is_none());
        assert!(!mgr.has_active_parents());
        assert!(!ctx.risk_gate.has_parent_algo_reservation(parent_id));
        assert_eq!(ctx.risk_gate.parent_algo_release_count(parent_id), 1);
        assert_eq!(state.next_oid.load(Ordering::SeqCst), next_oid);
        let cancels = match edge {
            Edge::NukeRepeatCancel => 2,
            Edge::HandoverWake => 1,
            Edge::OutsideHistory | Edge::ReadUnavailable => 0,
        };
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), cancels);
        let events = drain_updates(&mut rx, parent_id);
        if matches!(edge, Edge::OutsideHistory | Edge::ReadUnavailable) {
            assert_eq!(events, [parent_to_summary(&committed)]);
            assert_eq!(committed.filled_qty, dec("0.02"));
        } else {
            assert!(events.is_empty());
            assert_eq!(committed.filled_qty, dec("0.005"));
        }

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

struct WakeCounter(AtomicUsize);

impl std::task::Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn pause_reply_order_and_inflight_halt_latch_preserve_paused_across_restart() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("pause-reply-order.sqlite");
        let state = MockVenueState::new("50000", "50010");
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            ctx.set_risk_paused_async(true).await.unwrap();

            let raw = rusqlite::Connection::open(&db_path).unwrap();
            let stored_paused = || {
                raw.query_row("SELECT paused FROM account_risk_settings", [], |r| {
                    r.get::<_, bool>(0)
                })
                .unwrap()
            };
            assert!(stored_paused());

            // Part A: Earlier `resume` commits to SQLite, then a later `halt` is armed while SQLite
            // is write-locked. Even if the earlier `resume` future finishes while `halt` is STILL
            // in-flight, the fail-closed in-flight halt latch MUST keep opening gates closed and
            // reject opening orders with `risk_paused`.
            let mut resume_a = std::pin::pin!(ctx.set_risk_paused_async(false));
            assert!(futures::poll!(&mut resume_a).is_pending());
            wait_for(|| !stored_paused()).await;

            let (locked_tx, locked_rx) = std::sync::mpsc::channel();
            let (unlock_tx, unlock_rx) = std::sync::mpsc::channel();
            let lock_path = db_path.clone();
            let lock_thread = std::thread::spawn(move || {
                let locker = rusqlite::Connection::open(lock_path).unwrap();
                locker.execute_batch("BEGIN IMMEDIATE").unwrap();
                locked_tx.send(()).unwrap();
                let _ = unlock_rx.recv_timeout(Duration::from_secs(5));
                locker.execute_batch("ROLLBACK").unwrap();
            });
            locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

            let mut halt_a = std::pin::pin!(ctx.set_risk_paused_async(true));
            assert!(futures::poll!(&mut halt_a).is_pending());
            // Opening gate is closed immediately BEFORE SQLite commits `halt`.
            assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
            assert!(ctx.risk_gate.is_paused_or_halting());

            // Older `resume_a` completes while `halt_a` is STILL in-flight: opening MUST stay blocked!
            resume_a.await.unwrap();
            assert!(
                !ctx.opening_gate.as_ref().unwrap().state().ready,
                "in-flight halt latch must keep opening gate closed when older resume completes"
            );
            let btc = ctx.resolve_instrument("BTC").unwrap();
            let blocked_err = ctx
                .risk_gate
                .reserve_parent_algo(
                    "ALGO-INFLIGHT-HALT-CHECK",
                    btc.id(),
                    dec("100"),
                    &ctx.cache.borrow(),
                    Some(dec("50000")),
                )
                .expect_err("opening reservation must be blocked while halt is in flight");
            assert_eq!(blocked_err.code, "risk_paused");

            unlock_tx.send(()).unwrap();
            lock_thread.join().unwrap();
            halt_a.await.unwrap();
            assert!(stored_paused());
            assert!(ctx.risk_gate.settings().paused);
            assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);

            // Part B: Reverse reply completion order (earlier `resume` completes AFTER later `halt`
            // has already committed and returned): stale `resume` MUST NOT overwrite memory or reopen
            // the opening gate.
            let mut resume_b = std::pin::pin!(ctx.set_risk_paused_async(false));
            assert!(futures::poll!(&mut resume_b).is_pending());
            wait_for(|| !stored_paused()).await;
            ctx.set_risk_paused_async(true).await.unwrap();
            assert!(stored_paused());
            resume_b.await.unwrap();
            assert!(ctx.risk_gate.settings().paused);
            assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
            assert!(stored_paused());

            // Part C: Full restart loads `paused == true` with opening gate closed.
            hosted.stop_and_dispose().await.unwrap();
        }

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();
        assert!(ctx2.risk_gate.settings().paused);
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        hosted2.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn cancel_parent_preserves_later_partial_fill_and_canceling_durability() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("cancel-after-fill.sqlite");
        let state = MockVenueState::new("50000", "50010");
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
        let mgr = Rc::new(SmartOrderManager::new());
        mgr.set_test_clock_ms(Some(100_000));
        mgr.attach_context(&ctx);
        let instrument = ctx.resolve_instrument("BTC").unwrap();
        let sid = StrategyId::from("VELO-STRAT-cancel-fill-race");
        let (_, mut rx) = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);
        let result = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: "49000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = result.exchange else {
            panic!("expected order");
        };
        let parent_id = parent.parent_id.as_str();
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let child_oid = state.open_orders.lock().unwrap()[0].oid;
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let committed = || {
            let data: String = raw
                .query_row(
                    "SELECT state_json FROM smart_order_parents WHERE parent_id=?1",
                    [parent_id],
                    |r| r.get(0),
                )
                .unwrap();
            serde_json::from_str::<SmartOrderParent>(&data).unwrap()
        };
        state.inject_fill_by_oid(child_oid, dec("0.005"), 1_700_000_020_000);
        wait_for(|| committed().filled_qty == dec("0.005")).await;
        let _ = drain_updates(&mut rx, parent_id);

        let db = ctx.intent_db().unwrap().clone();
        let writes = db.write_count();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let lock_path = db_path.clone();
        let lock_db = db.clone();
        let barrier = std::thread::spawn(move || {
            let locker = rusqlite::Connection::open(lock_path).unwrap();
            locker.execute_batch("BEGIN IMMEDIATE").unwrap();
            locked_tx.send(()).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while lock_db.write_count() < writes + 3 && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(2));
            }
            let observed = lock_db.write_count() >= writes + 3;
            locker.execute_batch("ROLLBACK").unwrap();
            observed
        });
        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let mut risk_write = std::pin::pin!(ctx.set_risk_paused_async(false));
        assert!(futures::poll!(&mut risk_write).is_pending());
        wait_for(|| db.write_count() > writes).await;

        let mut cancel = std::pin::pin!(mgr.cancel_parent(parent_id));
        assert!(futures::poll!(&mut cancel).is_pending());
        wait_for(|| db.write_count() >= writes + 2).await;

        // While cancel persistence is still awaiting SQLite, visible summary must remain last
        // committed (`active`), never leaking uncommitted `canceling`.
        let during_lock_strat = mgr
            .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, Some("BTC"))
            .unwrap();
        assert_eq!(during_lock_strat[0].status, "active");

        // Inject a partial fill advancing 0.005 -> 0.010 while `cancel_parent` is suspended.
        state.inject_fill_by_oid(child_oid, dec("0.005"), 1_700_000_021_000);
        wait_for(|| committed().filled_qty == dec("0.010")).await;
        assert!(barrier.join().unwrap(), "fill write queued while lock held");

        risk_write.await.unwrap();
        assert!(
            futures::poll!(&mut cancel).is_pending(),
            "cancel waits for venue confirmation"
        );
        wait_for(|| state.cancel_request_count.load(Ordering::SeqCst) == 1).await;

        // ALL views (strategy `ctx.algos()`, manual `query algos`, independent SQLite) must agree
        // on `0.010` + `canceling` (never reverting to `0.005` or `active`).
        let strat_snap = mgr
            .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, Some("BTC"))
            .unwrap();
        let manual_snap = mgr.query_parents(Some("BTC")).unwrap();
        let manual_parent = manual_snap
            .iter()
            .find(|p| p.parent_id == parent_id)
            .unwrap();
        let durable = committed();
        assert_eq!(strat_snap[0].filled_qty, dec("0.010"));
        assert_eq!(strat_snap[0].status, "canceling");
        assert_eq!(manual_parent.filled_qty, dec("0.010"));
        assert_eq!(manual_parent.status, "canceling");
        assert_eq!(durable.filled_qty, dec("0.010"));
        assert_eq!(durable.status, SmartOrderStatus::Canceling);

        state.inject_cancel_by_oid(child_oid, 1_700_000_022_000);
        let final_summary = cancel.await.unwrap();
        assert_eq!(final_summary.status, "canceled");
        assert_eq!(final_summary.filled_qty, dec("0.010"));
        let final_durable = committed();
        assert_eq!(final_durable.status, SmartOrderStatus::Canceled);
        assert_eq!(final_durable.filled_qty, dec("0.010"));

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn stop_and_handover_offload_cancel_persistence_while_db_locked() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("stop-handover-offload.sqlite");
        let state = MockVenueState::new("50000", "50010");
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
        let mgr = Rc::new(SmartOrderManager::new());
        mgr.set_test_clock_ms(Some(100_000));
        mgr.attach_context(&ctx);
        let instrument = ctx.resolve_instrument("BTC").unwrap();
        let sid = StrategyId::from("VELO-STRAT-stop-offload");
        let (_, _rx) = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);
        let result = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: "49000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = result.exchange else {
            panic!("expected smart order");
        };
        let parent_id = parent.parent_id.as_str();
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let child_oid = state.open_orders.lock().unwrap()[0].oid;

        // Hold SQLite write lock so stop/handover persistence MUST offload off `LocalSet`.
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (unlock_tx, unlock_rx) = std::sync::mpsc::channel();
        let lock_path = db_path.clone();
        let lock_thread = std::thread::spawn(move || {
            let locker = rusqlite::Connection::open(lock_path).unwrap();
            locker.execute_batch("BEGIN IMMEDIATE").unwrap();
            locked_tx.send(()).unwrap();
            let _ = unlock_rx.recv_timeout(Duration::from_secs(5));
            locker.execute_batch("ROLLBACK").unwrap();
        });
        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let mut stop_fut = std::pin::pin!(mgr.cancel_strategy_parents_for_stop_or_handover(
            sid,
            Some((ctx.owner_epoch(), 1)),
            tokio::time::Instant::now() + Duration::from_secs(5),
            true,
            false,
        ));
        assert!(
            futures::poll!(&mut stop_fut).is_pending(),
            "stop/handover must yield off LocalSet while SQLite is write-locked"
        );
        // `LocalSet` stays responsive while stop/handover awaits SQLite persistence, and zero
        // venue cancels have been dispatched before SQLite confirms `canceling`.
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);
        let q = mgr
            .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, Some("BTC"))
            .unwrap();
        assert_eq!(q.len(), 1);
        assert_eq!(q[0].parent_id, parent_id);
        assert_eq!(q[0].status, "active");

        // Release SQLite lock -> stop/handover persists `canceling`, dispatches venue cancel,
        // and finishes cleanly once venue confirms cancel.
        unlock_tx.send(()).unwrap();
        lock_thread.join().unwrap();
        let cancel_driver = tokio::task::spawn_local(async move {
            wait_for(|| state.cancel_request_count.load(Ordering::SeqCst) == 1).await;
            state.inject_cancel_by_oid(child_oid, 1_700_000_023_000);
        });
        let settled = stop_fut.await.unwrap();
        cancel_driver.await.unwrap();
        assert_eq!(settled, 1);

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn degraded_non_terminal_partial_fill_advances_committed_snapshot_before_terminal_fault() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("degraded-non-terminal-ack.sqlite");
        let state = MockVenueState::new("50000", "50010");
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.set_test_clock_ms(Some(100_000));
        mgr.attach_context(&ctx);
        let instrument = ctx.resolve_instrument("BTC").unwrap();
        let sid = StrategyId::from("VELO-STRAT-degraded-ack");
        let (_, mut rx) = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);
        let submitted = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: "49000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected smart order");
        };
        let parent_id = parent.parent_id.as_str();
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let child_oid = state.open_orders.lock().unwrap()[0].oid;

        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let committed_parent = || {
            let state_json: String = raw
                .query_row(
                    "SELECT state_json FROM smart_order_parents WHERE parent_id = ?1",
                    [parent_id],
                    |row| row.get(0),
                )
                .unwrap();
            serde_json::from_str::<SmartOrderParent>(&state_json).unwrap()
        };
        wait_for(|| committed_parent().active_child_id.is_some()).await;
        assert_eq!(committed_parent().filled_qty, dec("0"));

        // Enter degraded mode (startup intent cleanup blocked + in-flight blocking DB op simulated
        // via a lock-blocked `set_risk_paused_async` that unlocks once the partial fill queues)
        // so the non-terminal partial fill takes the async FIFO enqueue path.
        ctx.risk_gate.set_startup_intent_cleanup_blocked(true);
        let db = ctx.intent_db().unwrap();
        let writes_before = db.write_count();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let lock_path = db_path.clone();
        let lock_db = db.clone();
        let barrier = std::thread::spawn(move || {
            let locker = rusqlite::Connection::open(lock_path).unwrap();
            locker.execute_batch("BEGIN IMMEDIATE").unwrap();
            locked_tx.send(()).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while lock_db.write_count() < writes_before + 2 && std::time::Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(2));
            }
            locker.execute_batch("ROLLBACK").unwrap();
        });
        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let mut paused_op = std::pin::pin!(ctx.set_risk_paused_async(false));
        assert!(futures::poll!(&mut paused_op).is_pending());

        // Inject non-terminal partial fill (0.005) during degraded mode -> commits to SQLite!
        state.inject_fill_by_oid(child_oid, dec("0.005"), 1_700_000_020_000);
        wait_for(|| committed_parent().filled_qty == dec("0.005")).await;
        barrier.join().unwrap();
        paused_op.await.unwrap();
        let committed_partial = committed_parent();
        let expected_partial = parent_to_summary(&committed_partial);
        assert_eq!(expected_partial.filled_qty, dec("0.005"));
        assert_eq!(expected_partial.status, "active");
        let _ = drain_updates(&mut rx, parent_id);

        // Now inject write failure on the subsequent terminal (`completed`) write!
        raw.execute_batch(
            "CREATE TRIGGER reject_degraded_terminal BEFORE UPDATE ON smart_order_parents
             WHEN NEW.status = 'completed'
             BEGIN SELECT RAISE(ABORT, 'injected_degraded_terminal_fail'); END;",
        )
        .unwrap();
        let fence = db.persistence_fence();
        let mut seq = fence.current_seq() + 1;
        state.inject_fill_by_oid(child_oid, dec("0.015"), 1_700_000_021_000);
        timeout(WAIT, async {
            loop {
                if let Err(err) = fence.wait_persisted(seq).await
                    && err.contains("injected_degraded_terminal_fail")
                {
                    break;
                }
                seq += 1;
            }
        })
        .await
        .expect("terminal SQLite write rejection");

        // BOTH manual `query algos` AND strategy `ctx.algos()` MUST match the independent SQLite
        // read field-for-field: committed partial fill (`0.005`, `active`), NOT the older pre-fill
        // (`0.000`) snapshot and NOT the uncommitted terminal (`0.020`, `completed`) state!
        let manual = ctx
            .execute_manual_command(&parse_command("query algos for BTC").unwrap(), None)
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrders(manual_list)) = manual.exchange else {
            panic!("expected manual query algos");
        };
        let manual_row = manual_list
            .iter()
            .find(|p| p.parent_id == parent_id)
            .unwrap();
        let strategy_rows = mgr
            .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, Some("BTC"))
            .unwrap();
        assert_eq!(strategy_rows.len(), 1);
        assert_eq!(parent_to_summary(&committed_parent()), expected_partial);
        assert_eq!(manual_row, &expected_partial);
        assert_eq!(&strategy_rows[0], &expected_partial);

        // Drop fault trigger -> terminal write commits cleanly and releases reservation.
        raw.execute_batch("DROP TRIGGER reject_degraded_terminal;")
            .unwrap();
        ctx.risk_gate.set_startup_intent_cleanup_blocked(false);
        wait_for(|| committed_parent().status == SmartOrderStatus::Completed).await;
        wait_for(|| !mgr.has_active_parents()).await;
        assert_eq!(committed_parent().filled_qty, dec("0.02"));
        assert!(!ctx.risk_gate.has_parent_algo_reservation(parent_id));

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}
