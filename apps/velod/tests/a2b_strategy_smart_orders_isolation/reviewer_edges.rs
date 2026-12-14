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
            let db = ctx.intent_db().unwrap();
            let row = db
                .load_smart_order_parents(1_000)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == parent_id)
                .unwrap();
            velod::persisted_to_parent(&row).unwrap()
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
        let committed = || {
            let db = ctx.intent_db().unwrap();
            let row = db
                .load_smart_order_parents_readonly(1_000)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == parent_id)
                .unwrap();
            velod::persisted_to_parent(&row).unwrap()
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
            let db = ctx.intent_db().unwrap();
            let row = db
                .load_smart_order_parents_readonly(1_000)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == parent_id)
                .unwrap();
            velod::persisted_to_parent(&row).unwrap()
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

#[test]
fn r4_failed_older_cancel_never_rolls_back_newer_committed_cancel() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r4-older-cancel-fail.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r4-cancel-rev");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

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
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected smart order parent");
        };
        let parent_id = parent.parent_id;
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let child_oid = state.open_orders.lock().unwrap()[0].oid;
        let next_oid_before = state.next_oid.load(Ordering::SeqCst);

        let db = ctx.intent_db().unwrap().clone();
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let durable_status = || {
            raw.query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [parent_id.as_str()],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
        };
        let memory_status = || {
            mgr.query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .unwrap()
                .status
        };

        // Fail ONLY the first cancel attempt (t=101_000), allow the second (t=102_000) to commit.
        raw.execute_batch(
            "CREATE TRIGGER r4_fail_first_cancel BEFORE UPDATE ON smart_order_parents
             WHEN NEW.status = 'canceling' AND NEW.updated_at_ms = 101000
             BEGIN SELECT RAISE(ABORT, 'injected_first_cancel_failure'); END;
             BEGIN IMMEDIATE;",
        )
        .unwrap();

        let writes = db.write_count();
        let mut blocker = std::pin::pin!(ctx.set_risk_paused_async(false));
        assert!(futures::poll!(&mut blocker).is_pending());
        wait_for(|| db.write_count() > writes).await;

        mgr.set_test_clock_ms(Some(101_000));
        let mut first_cancel = std::pin::pin!(mgr.cancel_parent(&parent_id));
        assert!(futures::poll!(&mut first_cancel).is_pending());
        wait_for(|| db.write_count() >= writes + 2).await;

        mgr.set_test_clock_ms(Some(102_000));
        let mut second_cancel = std::pin::pin!(mgr.cancel_parent(&parent_id));
        assert!(futures::poll!(&mut second_cancel).is_pending());
        wait_for(|| db.write_count() >= writes + 3).await;

        raw.execute_batch("ROLLBACK").unwrap();
        blocker.await.unwrap();
        wait_for(|| durable_status() == "canceling").await;

        // Drive the newer cancel past SQLite commit so it dispatches cancel to the mock venue.
        for _ in 0..50 {
            assert!(futures::poll!(&mut second_cancel).is_pending());
            if state.cancel_request_count.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 1);

        // Now resolve the older failed cancel last: it MUST return `algo_persist_failed` and MUST
        // NOT roll back either in-memory state or SQLite from `canceling` back to `active`.
        let err = first_cancel.await.unwrap_err();
        assert_eq!(err.code, "algo_persist_failed");
        db.flush_writes().unwrap();
        assert_eq!(memory_status(), "canceling");
        assert_eq!(durable_status(), "canceling");

        // Confirm venue cancel -> parent finishes cleanly in `canceled` with zero resubmitted child.
        state.inject_cancel_by_oid(child_oid, 1_700_000_030_000);
        let settled = second_cancel.await.unwrap();
        assert_eq!(settled.status, "canceled");
        wait_for(|| durable_status() == "canceled").await;
        assert_eq!(state.next_oid.load(Ordering::SeqCst), next_oid_before);

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r4_double_failed_concurrent_cancels_roll_back_to_active() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r4-double-cancel-fail.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r4-cancel-2fail");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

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
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected smart order parent");
        };
        let parent_id = parent.parent_id;
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;

        let db = ctx.intent_db().unwrap().clone();
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let durable_status = || {
            raw.query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [parent_id.as_str()],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
        };
        let durable_parent = || {
            let row = db
                .load_smart_order_parents_readonly(1_000)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == parent_id)
                .unwrap();
            velod::persisted_to_parent(&row).unwrap()
        };
        wait_for(|| durable_parent().active_child_id.is_some()).await;

        raw.execute_batch(
            "CREATE TRIGGER r4_fail_both_cancels BEFORE UPDATE ON smart_order_parents
             WHEN NEW.status = 'canceling'
             BEGIN SELECT RAISE(ABORT, 'injected_all_cancels_fail'); END;
             BEGIN IMMEDIATE;",
        )
        .unwrap();

        let writes = db.write_count();
        let mut blocker = std::pin::pin!(ctx.set_risk_paused_async(false));
        assert!(futures::poll!(&mut blocker).is_pending());
        wait_for(|| db.write_count() > writes).await;

        let mut cancel_a = std::pin::pin!(mgr.cancel_parent(&parent_id));
        assert!(futures::poll!(&mut cancel_a).is_pending());
        let mut cancel_b = std::pin::pin!(mgr.cancel_parent(&parent_id));
        assert!(futures::poll!(&mut cancel_b).is_pending());
        wait_for(|| db.write_count() >= writes + 3).await;

        raw.execute_batch("ROLLBACK").unwrap();
        blocker.await.unwrap();

        // Both overlapping cancel attempts fail; Call 1 finishes first while Call 2 is still
        // pending, then Call 2 finishes last and MUST restore the original `active` baseline.
        assert_eq!(cancel_a.await.unwrap_err().code, "algo_persist_failed");
        assert_eq!(cancel_b.await.unwrap_err().code, "algo_persist_failed");
        db.flush_writes().unwrap();

        let mem_status = mgr
            .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == parent_id)
            .unwrap()
            .status;
        assert_eq!(mem_status, "active");
        assert_eq!(durable_status(), "active");
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r4_multi_parent_handover_preserves_concurrent_partial_fill() {
    use nautilus_model::{identifiers::ClientOrderId, orders::Order};

    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r4-multi-parent-handover.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r4-handover-fill");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

        for target in ["49000", "48000"] {
            ctx.execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: target.into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &instrument,
            )
            .await
            .unwrap();
        }
        wait_for(|| state.open_orders.lock().unwrap().len() == 2).await;

        let mut parents = mgr
            .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
            .unwrap();
        parents.sort_by(|a, b| a.parent_id.cmp(&b.parent_id));
        let second_parent_id = parents[1].parent_id.clone();
        let second_cid = ClientOrderId::from(parents[1].active_child_id.as_deref().unwrap());
        wait_for(|| {
            ctx.cache
                .borrow()
                .order(&second_cid)
                .is_some_and(|o| o.venue_order_id().is_some())
        })
        .await;
        let second_oid: u64 = ctx
            .cache
            .borrow()
            .order(&second_cid)
            .unwrap()
            .venue_order_id()
            .unwrap()
            .as_str()
            .parse()
            .unwrap();

        let db = ctx.intent_db().unwrap().clone();
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let read_second_row = || {
            let (status, filled): (String, String) = raw
                .query_row(
                    "SELECT status, filled_qty FROM smart_order_parents WHERE parent_id = ?1",
                    [second_parent_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            (status, dec(&filled))
        };

        let writes_before = db.write_count();
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut handover = std::pin::pin!(mgr.cancel_strategy_parents_for_stop_or_handover(
            sid,
            Some((ctx.owner_epoch(), 1)),
            tokio::time::Instant::now() + WAIT,
            true,
            false,
        ));
        assert!(futures::poll!(&mut handover).is_pending());
        // Both parents' Canceling writes are enqueued synchronously before any `.await`.
        wait_for(|| db.write_count() >= writes_before + 2).await;

        // Inject a partial fill on parent #2 while SQLite is locked and handover awaits acks.
        state.inject_fill_by_oid(second_oid, dec("0.005"), 1_700_000_040_000);
        wait_for(|| db.write_count() >= writes_before + 3).await;
        raw.execute_batch("ROLLBACK").unwrap();
        wait_for(|| read_second_row().1 == dec("0.005")).await;

        // Drive handover until both cancels reach the mock venue.
        for _ in 0..75 {
            assert!(futures::poll!(&mut handover).is_pending());
            if state.cancel_request_count.load(Ordering::SeqCst) == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 2);
        db.flush_writes().unwrap();

        // Independent SQLite read MUST still have filled_qty == 0.005 and status == canceling!
        let (status_during_cancel, fill_during_cancel) = read_second_row();
        assert_eq!(status_during_cancel, "canceling");
        assert_eq!(fill_during_cancel, dec("0.005"));

        // Confirm both venue cancels -> handover resolves cleanly and SQLite preserves 0.005 fill.
        let open = state.open_orders.lock().unwrap().clone();
        for order in open {
            state.inject_cancel_by_oid(order.oid, 1_700_000_041_000);
        }
        handover.await.unwrap();
        db.flush_writes().unwrap();
        let (final_status, final_fill) = read_second_row();
        assert_eq!(final_status, "canceled");
        assert_eq!(final_fill, dec("0.005"));

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r4_deadline_expiry_during_db_lock_submits_zero_children() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r4-deadline-db-lock.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r4-deadline");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);
        let db = ctx.intent_db().unwrap().clone();
        let raw = rusqlite::Connection::open(&db_path).unwrap();

        let durable_row = |pid: &str| {
            let row = db
                .load_smart_order_parents_readonly(1_000)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == pid)
                .unwrap();
            let parsed = velod::persisted_to_parent(&row).unwrap();
            (parsed.status.as_str().to_owned(), parsed.active_child_id)
        };

        // Part A: Clock passes Chase deadline (104_000 -> 105_000) while seed SQLite write awaits
        // a DB lock -> 0 venue orders submitted, parent transitions cleanly to `expired`.
        let oid_before_a = state.next_oid.load(Ordering::SeqCst);
        let writes_a = db.write_count();
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let chase = StrategyTrade::Chase {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            side: OrderSide::Buy,
            amount: "0.02".into(),
            target: "49000".into(),
            duration_ms: Some(4_000),
            repeg_threshold_ticks: Some(10),
            reduce_only: false,
        };
        let mut submit_a =
            std::pin::pin!(ctx.execute_strategy_trade_with_epoch(sid, 1, &chase, &instrument));
        timeout(WAIT, async {
            while db.write_count() <= writes_a {
                assert!(futures::poll!(&mut submit_a).is_pending());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        mgr.set_test_clock_ms(Some(105_000));
        raw.execute_batch("ROLLBACK").unwrap();
        let res_a = submit_a.await.unwrap();
        let Some(ExchangeResult::SmartOrder(parent_a)) = res_a.exchange else {
            panic!("expected Chase smart order");
        };
        assert_eq!(parent_a.deadline_ms, Some(104_000));
        wait_for(|| durable_row(&parent_a.parent_id).0 == "expired").await;
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_before_a,
            "expired Chase parent must submit zero child orders after seed lock"
        );
        assert_eq!(durable_row(&parent_a.parent_id).1, None);
        assert!(
            !ctx.risk_gate
                .has_parent_algo_reservation(&parent_a.parent_id)
        );

        // Part B: Clock passes LocalTwap deadline (115_000 -> 120_000) while slice #1's
        // pre-dispatch persistence write awaits a DB lock in `execute_actions` -> slice #1 is
        // rolled back cleanly, 0 venue orders sent for slice #1, and parent expires cleanly.
        let twap = StrategyTrade::LocalTwap {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            side: OrderSide::Buy,
            amount: "0.002".into(),
            duration_ms: Some(10_000),
            slices: 2,
            limit_price: Some("50100".into()),
            reduce_only: false,
        };
        let res_b = ctx
            .execute_strategy_trade_with_epoch(sid, 1, &twap, &instrument)
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent_b)) = res_b.exchange else {
            panic!("expected LocalTwap smart order");
        };
        assert_eq!(parent_b.deadline_ms, Some(115_000));
        wait_for(|| state.open_orders.lock().unwrap().len() == 1).await;
        let slice0_oid = state.open_orders.lock().unwrap()[0].oid;
        state.inject_fill_by_oid(slice0_oid, dec("0.001"), 1_700_000_050_000);
        wait_for(|| state.open_orders.lock().unwrap().is_empty()).await;
        wait_for(|| durable_row(&parent_b.parent_id).1.is_none()).await;

        let oid_before_slice1 = state.next_oid.load(Ordering::SeqCst);
        let writes_b = db.write_count();
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        // Trigger slice #1 pre-dispatch write at 110_000 (before deadline 115_000).
        mgr.set_test_clock_ms(Some(110_000));
        wait_for(|| db.write_count() > writes_b).await;
        // Advance clock past deadline 115_000 BEFORE releasing the DB lock.
        mgr.set_test_clock_ms(Some(120_000));
        raw.execute_batch("ROLLBACK").unwrap();

        wait_for(|| durable_row(&parent_b.parent_id).0 == "expired").await;
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_before_slice1,
            "slice #1 must NOT dispatch to venue after clock passes deadline during pre-dispatch DB lock"
        );
        assert_eq!(durable_row(&parent_b.parent_id).1, None);
        assert!(
            !ctx.risk_gate
                .has_parent_algo_reservation(&parent_b.parent_id)
        );

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r4_superseded_halt_and_resume_skip_stale_side_effects() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r4-stale-halt-resume.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r4-halt-resume");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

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
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected smart order parent");
        };
        let parent_id = parent.parent_id;
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;

        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let stored_paused = || {
            raw.query_row(
                "SELECT coalesce((SELECT paused FROM account_risk_settings), 0)",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
        };
        let parent_status = || {
            mgr.query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .unwrap()
                .status
        };

        let halt_cmd = parse_command("halt").unwrap();
        let resume_cmd = parse_command("resume").unwrap();

        // Case 1: Earlier `halt` commits first, newer `resume` commits second and returns first,
        // then earlier `halt` ack finishes -> MUST NOT pause the active smart-order parent.
        let mut stale_halt = std::pin::pin!(ctx.execute_manual_command(&halt_cmd, None));
        assert!(futures::poll!(&mut stale_halt).is_pending());
        wait_for(stored_paused).await;

        ctx.execute_manual_command(&resume_cmd, None).await.unwrap();
        assert!(!stored_paused());

        stale_halt.await.unwrap();
        assert!(!ctx.risk_gate.settings().paused);
        assert!(ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(parent_status(), "active");

        // Case 2: Start paused so `stale_resume` genuinely commits `paused=false` to SQLite first,
        // then newer `halt` commits second (`paused=true`) and returns first (pausing the parent),
        // then earlier `stale_resume` ack finishes -> MUST NOT resume the paused smart-order parent.
        ctx.execute_manual_command(&halt_cmd, None).await.unwrap();
        assert!(stored_paused());
        assert_eq!(parent_status(), "paused");

        let mut stale_resume = std::pin::pin!(ctx.execute_manual_command(&resume_cmd, None));
        timeout(WAIT, async {
            while stored_paused() {
                assert!(futures::poll!(&mut stale_resume).is_pending());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();

        ctx.execute_manual_command(&halt_cmd, None).await.unwrap();
        assert!(stored_paused());
        assert_eq!(parent_status(), "paused");

        stale_resume.await.unwrap();
        assert!(ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(parent_status(), "paused");

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r4_pause_resume_reused_cid_stale_submit_task_cannot_steal_slot() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r4-stale-submit-token.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r4-submit-token");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

        let submitted = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::LocalTwap {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.002".into(),
                    slices: 2,
                    duration_ms: Some(20_000),
                    limit_price: Some("50100".into()),
                    reduce_only: false,
                },
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected LocalTwap smart order");
        };
        let parent_id = parent.parent_id;
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let slice0_oid = state.open_orders.lock().unwrap()[0].oid;
        state.inject_fill_by_oid(slice0_oid, dec("0.001"), 1_700_000_060_000);
        wait_for(|| {
            mgr.query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .is_some_and(|p| p.filled_qty == dec("0.001") && p.active_child_id.is_none())
        })
        .await;

        let raw = rusqlite::Connection::open(&db_path).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER r4_fail_pre_pause_slice1 BEFORE UPDATE ON smart_order_parents
             WHEN NEW.updated_at_ms = 110000
             BEGIN SELECT RAISE(ABORT, 'injected_pre_pause_slice1_fail'); END;
             BEGIN IMMEDIATE;",
        )
        .unwrap();

        let db = ctx.intent_db().unwrap().clone();
        let w0 = db.write_count();
        // Trigger slice #1 pre-dispatch write at 110_000 (token #1, will fail on SQLite trigger).
        mgr.set_test_clock_ms(Some(110_000));
        wait_for(|| db.write_count() > w0).await;

        // Pause at 111_000 -> aborts token #1 and rolls back slice #1 cleanly.
        mgr.set_test_clock_ms(Some(111_000));
        mgr.pause_strategy_parents(sid, ctx.owner_epoch(), 1);

        // Resume at 112_000 -> re-emits slice #1 with reused cid under token #2 (valid write).
        mgr.set_test_clock_ms(Some(112_000));
        let w_before_resume = db.write_count();
        mgr.resume_strategy_parents(sid, ctx.owner_epoch(), 1);
        wait_for(|| db.write_count() >= w_before_resume + 2).await;

        raw.execute_batch("ROLLBACK").unwrap();

        // Resumed token #2 MUST commit and dispatch slice #1 to mock venue; stale token #1 MUST
        // NOT steal token #2's slot or fail the parent.
        wait_for(|| state.open_orders.lock().unwrap().len() == 1).await;
        let summary = mgr
            .query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == parent_id)
            .unwrap();
        assert_eq!(summary.status, "active");
        assert_eq!(summary.last_error, None);
        assert!(summary.active_child_id.is_some());

        // Complete slice #1 fill -> parent finishes cleanly in `completed`.
        let slice1_oid = state.open_orders.lock().unwrap()[0].oid;
        state.inject_fill_by_oid(slice1_oid, dec("0.001"), 1_700_000_061_000);
        wait_for(|| {
            mgr.query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .is_some_and(|p| p.status == "completed" && p.filled_qty == dec("0.002"))
        })
        .await;

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r5_resume_after_superseded_halt_completes_when_old_halt_latch_releases() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r5-resume-superseded-halt.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r5-resume-drain");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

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
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected smart-order parent");
        };
        let parent_id = parent.parent_id;
        let current_parent = || {
            mgr.query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
                .unwrap()
                .into_iter()
                .find(|item| item.parent_id == parent_id)
                .unwrap()
        };
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let stored_status = || -> String {
            raw.query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [&parent_id],
                |row| row.get(0),
            )
            .unwrap()
        };

        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let first_oid = state.open_orders.lock().unwrap()[0].oid;
        let halt = parse_command("halt").unwrap();
        let resume = parse_command("resume").unwrap();

        // Pause the Chase parent and confirm its prior child order is canceled.
        ctx.execute_manual_command(&halt, None).await.unwrap();
        state.inject_cancel_by_oid(first_oid, 1_700_000_070_000);
        wait_for(|| current_parent().active_child_id.is_none()).await;
        assert_eq!(current_parent().status, "paused");
        wait_for(|| stored_status() == "paused").await;

        // Part A: Older `halt` commits while SQLite lock is released, newer `resume` commits and
        // returns first, then older `halt` ack finishes (`Superseded`) -> opening gate opens,
        // parent resumes to `active` in memory & SQLite, and mock venue receives a new child slice!
        mgr.set_test_clock_ms(Some(105_000));
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut old_halt = std::pin::pin!(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut old_halt).is_pending());
        assert!(ctx.risk_gate.is_paused_or_halting());
        raw.execute_batch("ROLLBACK").unwrap();

        let next_oid_a = state.next_oid.load(Ordering::SeqCst);
        ctx.execute_manual_command(&resume, None).await.unwrap();
        assert!(!ctx.risk_gate.settings().paused);
        assert!(
            !ctx.opening_gate.as_ref().unwrap().state().ready,
            "opening gate stays fail-closed until older in-flight halt latch releases"
        );
        assert_eq!(current_parent().status, "paused");

        old_halt.await.unwrap();
        assert!(ctx.opening_gate.as_ref().unwrap().state().ready);
        wait_for(|| state.next_oid.load(Ordering::SeqCst) > next_oid_a).await;
        wait_for(|| stored_status() == "active").await;
        assert_eq!(current_parent().status, "active");
        assert!(
            !state.open_orders.lock().unwrap().is_empty(),
            "resumed Chase parent must place a new child slice on mock venue"
        );

        // Part B: Same interleaving, except older `halt` future is DROPPED before awaiting ->
        // `PreparedPauseTransition::drop` releases the latch and `SmartOrderManager`'s driver
        // fallback completes the deferred `resume` cleanly.
        let second_oid = state.open_orders.lock().unwrap()[0].oid;
        ctx.execute_manual_command(&halt, None).await.unwrap();
        state.inject_cancel_by_oid(second_oid, 1_700_000_071_000);
        wait_for(|| current_parent().active_child_id.is_none()).await;
        wait_for(|| stored_status() == "paused").await;

        mgr.set_test_clock_ms(Some(108_000));
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut dropped_halt = Box::pin(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut dropped_halt).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        let next_oid_b = state.next_oid.load(Ordering::SeqCst);
        ctx.execute_manual_command(&resume, None).await.unwrap();
        assert!(!ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        drop(dropped_halt);

        wait_for(|| ctx.opening_gate.as_ref().unwrap().state().ready).await;
        wait_for(|| state.next_oid.load(Ordering::SeqCst) > next_oid_b).await;
        wait_for(|| stored_status() == "active").await;
        assert_eq!(current_parent().status, "active");

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r5_newer_halt_during_or_after_resume_keeps_parent_paused_with_zero_new_slices() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r5-newer-halt-keeps-paused.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r5-newer-halt");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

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
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected smart-order parent");
        };
        let parent_id = parent.parent_id;
        let current_parent = || {
            mgr.query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
                .unwrap()
                .into_iter()
                .find(|item| item.parent_id == parent_id)
                .unwrap()
        };
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let stored_status = || -> String {
            raw.query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [&parent_id],
                |row| row.get(0),
            )
            .unwrap()
        };

        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let first_oid = state.open_orders.lock().unwrap()[0].oid;
        let halt = parse_command("halt").unwrap();
        let resume = parse_command("resume").unwrap();

        ctx.execute_manual_command(&halt, None).await.unwrap();
        state.inject_cancel_by_oid(first_oid, 1_700_000_080_000);
        wait_for(|| current_parent().active_child_id.is_none()).await;
        wait_for(|| stored_status() == "paused").await;
        assert_eq!(current_parent().status, "paused");

        // Part A: `resume` defers behind `old_halt`, then a NEWER `halt` arrives BEFORE
        // `old_halt` drains -> draining `old_halt` and completing `newer_halt` MUST keep opening
        // blocked, parent `paused` in memory & SQLite, and emit 0 new child slices!
        mgr.set_test_clock_ms(Some(105_000));
        let oid_before_a = state.next_oid.load(Ordering::SeqCst);
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut old_halt = std::pin::pin!(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut old_halt).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        ctx.execute_manual_command(&resume, None).await.unwrap();
        assert!(!ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert!(ctx.risk_gate.has_pending_resume());

        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut newer_halt_a = std::pin::pin!(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut newer_halt_a).is_pending());
        assert!(!ctx.risk_gate.has_pending_resume());

        // Drain the earlier superseded `old_halt` while `newer_halt_a` is still in flight.
        old_halt.await.unwrap();
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(current_parent().status, "paused");

        raw.execute_batch("ROLLBACK").unwrap();
        newer_halt_a.await.unwrap();
        mgr.set_test_clock_ms(Some(106_000));
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(current_parent().status, "paused");
        assert_eq!(stored_status(), "paused");
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_before_a);

        // Part B: A NEWER `halt` arrives WHILE `resume` is still awaiting pre-pause checks
        // (`record_explicit_resume().await`) -> stale `resume` MUST bail out without writing
        // `paused=false`, keeping opening blocked, parent `paused` in memory & SQLite, and
        // emitting 0 new child slices!
        mgr.set_test_clock_ms(Some(108_000));
        let oid_before_b = state.next_oid.load(Ordering::SeqCst);
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut in_flight_resume = std::pin::pin!(ctx.execute_manual_command(&resume, None));
        assert!(futures::poll!(&mut in_flight_resume).is_pending());
        let mut newer_halt_b = std::pin::pin!(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut newer_halt_b).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        in_flight_resume.await.unwrap();
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert!(!ctx.risk_gate.has_pending_resume());
        assert_eq!(current_parent().status, "paused");
        assert_eq!(stored_status(), "paused");

        newer_halt_b.await.unwrap();
        mgr.set_test_clock_ms(Some(109_000));
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(current_parent().status, "paused");
        assert_eq!(stored_status(), "paused");
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_before_b);

        // Part C: A NEWER `halt` arrives AFTER `resume` has ALREADY enqueued `paused=false` on the
        // SQLite FIFO (blocked on DB lock) and BEFORE `resume` finishes `finish_set_paused`, then
        // `resume` returns first -> MUST skip `on_resume()` and NOT arm a deferred resume, keeping
        // opening blocked, parent `paused` in memory & SQLite, and emitting 0 new child slices!
        let db = ctx.intent_db().unwrap().clone();
        mgr.set_test_clock_ms(Some(111_000));
        let oid_before_c = state.next_oid.load(Ordering::SeqCst);
        let writes_before_c = db.write_count();
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut enqueued_resume = std::pin::pin!(ctx.execute_manual_command(&resume, None));
        timeout(WAIT, async {
            while db.write_count() <= writes_before_c {
                assert!(futures::poll!(&mut enqueued_resume).is_pending());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("resume did not enqueue paused=false onto FIFO");

        let mut newer_halt_c = std::pin::pin!(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut newer_halt_c).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        enqueued_resume.await.unwrap();
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert!(!ctx.risk_gate.has_pending_resume());
        assert_eq!(current_parent().status, "paused");
        assert_eq!(stored_status(), "paused");

        newer_halt_c.await.unwrap();
        mgr.set_test_clock_ms(Some(112_000));
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(current_parent().status, "paused");
        assert_eq!(stored_status(), "paused");
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_before_c);

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r6_deferred_resume_waits_for_twap_reconciliation_and_respects_newer_halt() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r6-deferred-resume-twap-reconcile.sqlite");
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
        let sid = StrategyId::from("VELO-STRAT-r6-twap-reconcile");
        let _instance = attach_live_strategy_instance(&ctx, sid, instrument.id(), 1, true);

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
                &instrument,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(parent)) = submitted.exchange else {
            panic!("expected smart-order parent");
        };
        let parent_id = parent.parent_id;
        let current_parent = || {
            mgr.query_parents_for_strategy(sid, ctx.owner_epoch(), 1, None)
                .unwrap()
                .into_iter()
                .find(|item| item.parent_id == parent_id)
                .unwrap()
        };
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let stored_status = || -> String {
            raw.query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [&parent_id],
                |row| row.get(0),
            )
            .unwrap()
        };

        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let first_oid = state.open_orders.lock().unwrap()[0].oid;
        let halt = parse_command("halt").unwrap();
        let resume = parse_command("resume").unwrap();

        ctx.execute_manual_command(&halt, None).await.unwrap();
        state.inject_cancel_by_oid(first_oid, 1_700_000_090_000);
        wait_for(|| current_parent().active_child_id.is_none()).await;
        wait_for(|| stored_status() == "paused").await;
        assert_eq!(current_parent().status, "paused");

        // Part A: Arm winning deferred `resume` while `old_halt` is unwinding, then require
        // native TWAP reconciliation under `max_market_exposure`. Draining `old_halt` MUST NOT
        // consume `pending_resume` or fail the parent; clearing TWAP reconciliation MUST resume
        // the parent cleanly to `active` and submit exactly 1 new child slice.
        mgr.set_test_clock_ms(Some(105_000));
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut old_halt_a = std::pin::pin!(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut old_halt_a).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        let oid_before_a = state.next_oid.load(Ordering::SeqCst);
        ctx.execute_manual_command(&resume, None).await.unwrap();
        assert!(ctx.risk_gate.has_pending_resume());

        ctx.risk_gate.set_twap_reconcile_required(true);
        old_halt_a.await.unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;

        assert!(ctx.risk_gate.account_reconcile_blocking());
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert!(ctx.risk_gate.has_pending_resume());
        let while_blocked = current_parent();
        assert_eq!(while_blocked.status, "paused");
        assert_eq!(while_blocked.last_error, None);
        assert_eq!(stored_status(), "paused");
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_before_a);

        // Clear TWAP reconciliation requirement -> opening gate opens, deferred resume fires once,
        // parent resumes cleanly to `active`, and mock venue receives exactly 1 new child slice.
        ctx.risk_gate.set_twap_reconcile_required(false);
        mgr.set_test_clock_ms(Some(106_000));
        assert!(ctx.opening_gate.as_ref().unwrap().state().ready);
        wait_for(|| state.next_oid.load(Ordering::SeqCst) > oid_before_a).await;
        wait_for(|| stored_status() == "active").await;
        tokio::time::sleep(Duration::from_millis(60)).await;

        assert!(!ctx.risk_gate.has_pending_resume());
        assert_eq!(current_parent().status, "active");
        assert_eq!(stored_status(), "active");
        assert_eq!(state.next_oid.load(Ordering::SeqCst) - oid_before_a, 1);

        // Part B: If a newer `halt` arrives BEFORE TWAP reconciliation clears, clearing TWAP
        // reconciliation MUST NOT resume the parent (0 new slices, remains `paused`).
        wait_for(|| !state.open_orders.lock().unwrap().is_empty()).await;
        let second_oid = state.open_orders.lock().unwrap()[0].oid;
        ctx.execute_manual_command(&halt, None).await.unwrap();
        state.inject_cancel_by_oid(second_oid, 1_700_000_091_000);
        wait_for(|| current_parent().active_child_id.is_none()).await;
        wait_for(|| stored_status() == "paused").await;
        assert_eq!(current_parent().status, "paused");

        mgr.set_test_clock_ms(Some(108_000));
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut old_halt_b = std::pin::pin!(ctx.execute_manual_command(&halt, None));
        assert!(futures::poll!(&mut old_halt_b).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        let oid_before_b = state.next_oid.load(Ordering::SeqCst);
        ctx.execute_manual_command(&resume, None).await.unwrap();
        assert!(ctx.risk_gate.has_pending_resume());

        ctx.risk_gate.set_twap_reconcile_required(true);
        old_halt_b.await.unwrap();
        assert!(ctx.risk_gate.has_pending_resume());
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(current_parent().status, "paused");

        // Newer `halt` arrives before TWAP reconciliation clears -> invalidates `pending_resume`.
        ctx.execute_manual_command(&halt, None).await.unwrap();
        assert!(!ctx.risk_gate.has_pending_resume());
        assert!(ctx.risk_gate.settings().paused);

        ctx.risk_gate.set_twap_reconcile_required(false);
        mgr.set_test_clock_ms(Some(109_000));
        tokio::time::sleep(Duration::from_millis(120)).await;

        assert!(!ctx.risk_gate.has_pending_resume());
        assert!(ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(current_parent().status, "paused");
        assert_eq!(stored_status(), "paused");
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_before_b);

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum R7ParkedHaltOutcome {
    CommitThenResume,
    WriteFails,
    SupersededByNewerResume,
    DroppedBeforeReply,
}

#[test]
fn r7_in_flight_halt_commits_parks_and_pauses_reversibly_without_halting_or_canceling() {
    run_r7_parked_halt_scenario(R7ParkedHaltOutcome::CommitThenResume);
}

#[test]
fn r7_in_flight_halt_write_failure_completes_deferred_startup_recovery_cleanly() {
    run_r7_parked_halt_scenario(R7ParkedHaltOutcome::WriteFails);
}

#[test]
fn r7_in_flight_halt_superseded_by_newer_resume_completes_deferred_startup_recovery() {
    run_r7_parked_halt_scenario(R7ParkedHaltOutcome::SupersededByNewerResume);
}

#[test]
fn r7_dropped_in_flight_halt_completes_deferred_startup_recovery_via_driver() {
    run_r7_parked_halt_scenario(R7ParkedHaltOutcome::DroppedBeforeReply);
}

fn run_r7_parked_halt_scenario(outcome: R7ParkedHaltOutcome) {
    run_isolated_local_test(move || async move {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r7-parked-halt-race.sqlite");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let push_bbo = |bid: &str, ask: &str, _time_ms: u64| {
            let live_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            *state.current_bid_ask.lock().unwrap() = (bid.to_owned(), ask.to_owned());
            let _ = state.ws_push_tx.send(json!({
                "channel": "bbo",
                "data": {
                    "coin": "BTC",
                    "time": live_ms,
                    "bbo": [
                        { "px": bid, "sz": "5.0", "n": 1 },
                        { "px": ask, "sz": "5.0", "n": 1 }
                    ]
                }
            }));
        };

        // Session 1: Create an active manual opening Chase with a resting child order at 50000.0.
        let parent_id = {
            let host1 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("30000")));
            let (ctx1, mut hosted1) = host1.spawn_hosted(None);
            hosted1.wait_until_ready(&ctx1, WAIT).await.unwrap();

            let mgr1 = Rc::new(SmartOrderManager::new());
            mgr1.attach_context(&ctx1);
            let cmd = parse_command("chase buy 0.010 to 50100 for BTC").unwrap();
            let res = ctx1
                .execute_manual_command(&cmd, Some("BTC"))
                .await
                .expect("submit opening chase in session 1");
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder summary");
            };
            assert_eq!(summary.status, "active");
            wait_for(|| state.open_orders.lock().unwrap().len() == 1).await;

            mgr1.shutdown().await;
            hosted1.stop_and_dispose().await.unwrap();
            summary.parent_id
        };

        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
        let original_oid = state.open_orders.lock().unwrap()[0].oid;
        let oid_after_session1 = state.next_oid.load(Ordering::SeqCst);

        // Session 2: Restart with slow startup snapshot (`WaitingForReconciliation`).
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state.cancel_request_count.store(0, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("30000")));
        let (ctx2, hosted2) = host2.spawn_hosted(None);
        ctx2.wait_until_running(WAIT).await.unwrap();
        wait_for(|| ctx2.recovery_gate.as_ref().is_some_and(|g| g.state().ready)).await;
        assert_eq!(
            ctx2.recovery_status().state,
            velo_command::protocol::RecoveryState::WaitingForReconciliation
        );

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        let retrieve_parent = || {
            mgr2.query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .expect("recovered Chase parent must exist")
        };

        let halt_cmd = parse_command("halt").unwrap();
        let resume_cmd = parse_command("resume").unwrap();

        // Pause then resume the parked parent while startup reconciliation is STILL in flight so
        // the parent is `active` in memory/DB yet still parked in `awaiting_startup_reconcile`.
        ctx2.execute_manual_command(&halt_cmd, None).await.unwrap();
        assert_eq!(retrieve_parent().status, "paused");
        ctx2.execute_manual_command(&resume_cmd, None)
            .await
            .unwrap();
        assert_eq!(retrieve_parent().status, "active");
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);
        assert_eq!(
            ctx2.recovery_status().state,
            velo_command::protocol::RecoveryState::WaitingForReconciliation
        );
        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
        assert_eq!(state.open_orders.lock().unwrap()[0].oid, original_oid);
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);

        let raw = rusqlite::Connection::open(&db_path).unwrap();
        if matches!(
            outcome,
            R7ParkedHaltOutcome::WriteFails | R7ParkedHaltOutcome::DroppedBeforeReply
        ) {
            raw.execute_batch(
                "CREATE TRIGGER r7_fail_halt_write BEFORE UPDATE ON account_risk_settings
                 WHEN NEW.paused = 1
                 BEGIN SELECT RAISE(ABORT, 'injected_r7_halt_write_fail'); END;",
            )
            .unwrap();
        }

        // Enqueue a newer `halt` and hold it in flight (`in_flight_halts == 1`, `paused == false`)
        // while startup reconciliation completes to `Ready`.
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut halt_in_flight = Box::pin(ctx2.execute_manual_command(&halt_cmd, None));
        assert!(futures::poll!(&mut halt_in_flight).is_pending());
        if !matches!(
            outcome,
            R7ParkedHaltOutcome::WriteFails | R7ParkedHaltOutcome::DroppedBeforeReply
        ) {
            raw.execute_batch("ROLLBACK").unwrap();
        }

        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();
        wait_for(|| ctx2.recovery_status().state == velo_command::protocol::RecoveryState::Ready)
            .await;

        assert!(ctx2.risk_gate.is_paused_or_halting());
        assert!(ctx2.risk_gate.has_in_flight_halt());
        assert!(!ctx2.risk_gate.settings().paused);

        let before_settle = retrieve_parent();
        assert_eq!(
            before_settle.status, "active",
            "in-flight halt must keep parked parent active (NOT halted) on Ready: {before_settle:?}"
        );
        assert_eq!(before_settle.last_error, None);
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);
        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
        assert_eq!(state.open_orders.lock().unwrap()[0].oid, original_oid);
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_after_session1);

        let empty_cache = nautilus_common::cache::Cache::default();
        match outcome {
            R7ParkedHaltOutcome::CommitThenResume => {
                halt_in_flight.await.unwrap();
                assert!(ctx2.risk_gate.settings().paused);
                assert!(!ctx2.risk_gate.has_in_flight_halt());
                let after_halt = retrieve_parent();
                assert_eq!(
                    after_halt.status, "paused",
                    "committed halt must pause parked parent reversibly (NOT halted): {after_halt:?}"
                );
                assert_eq!(after_halt.last_error, None);
                assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);
                assert_eq!(state.open_orders.lock().unwrap().len(), 1);
                assert_eq!(state.open_orders.lock().unwrap()[0].oid, original_oid);
                assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);
                assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_after_session1);

                // Subsequent `resume` must recover cleanly back to `active`, rebuild risk
                // reservation, preserve resting order until re-peg, and re-peg cleanly to 50020!
                ctx2.execute_manual_command(&resume_cmd, None)
                    .await
                    .unwrap();
            }
            R7ParkedHaltOutcome::WriteFails => {
                raw.execute_batch("ROLLBACK").unwrap();
                let err = halt_in_flight
                    .await
                    .expect_err("injected halt write failure must return Err");
                assert_eq!(err.code, "risk_unavailable");
            }
            R7ParkedHaltOutcome::SupersededByNewerResume => {
                ctx2.execute_manual_command(&resume_cmd, None)
                    .await
                    .unwrap();
                assert!(!ctx2.risk_gate.settings().paused);
                assert!(ctx2.risk_gate.has_in_flight_halt());
                assert!(ctx2.risk_gate.has_pending_resume());
                assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
                assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);
                assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);

                halt_in_flight.await.unwrap();
            }
            R7ParkedHaltOutcome::DroppedBeforeReply => {
                // Case B (write-failure-then-cancel): unblock SQLite so the injected trigger fails
                // the `halt` write while the caller future is dropped before receiving the reply.
                // The detached LocalSet owner task must abort `PreparedPauseTransition`, release
                // `in_flight_halts`, open `opening_gate`, and complete deferred startup recovery.
                raw.execute_batch("ROLLBACK").unwrap();
                drop(halt_in_flight);
                wait_for(|| mgr2.awaiting_startup_reconcile_count() == 0).await;
            }
        }

        // Across ALL outcomes (after resume / failure / superseding resume / drop):
        // opening is unblocked, parent is `active` with 0 errors, `awaiting_startup_reconcile` is
        // drained, resting order `original_oid` was NEVER spuriously canceled, reservation is
        // rebuilt, and a moved BBO triggers a clean re-peg to 50020!
        assert!(!ctx2.risk_gate.settings().paused);
        assert!(!ctx2.risk_gate.is_paused_or_halting());
        assert!(!ctx2.risk_gate.has_pending_resume());
        assert!(ctx2.opening_gate.as_ref().unwrap().state().ready);
        let after_recover = retrieve_parent();
        assert_eq!(
            after_recover.status, "active",
            "parent must recover cleanly to active: {after_recover:?}"
        );
        assert_eq!(after_recover.last_error, None);
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 0);
        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
        assert_eq!(state.open_orders.lock().unwrap()[0].oid, original_oid);
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_after_session1);
        let reserved = ctx2
            .risk_gate
            .parent_algo_reserved_exposure(&empty_cache, btc_id);
        assert!(
            reserved >= Decimal::from(500),
            "RiskAdmissionGate reservation must be rebuilt (got {reserved})"
        );

        push_bbo("50020.0", "50022.0", 1_700_000_006_000);
        wait_for(|| {
            let orders = state.open_orders.lock().unwrap();
            orders.len() == 1 && orders[0].limit_px == "50020"
        })
        .await;
        assert_eq!(retrieve_parent().status, "active");

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r8_dropped_committed_halt_applies_pause_keeps_opening_blocked_and_pauses_parents() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r8-dropped-committed-halt.sqlite");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let push_bbo = |bid: &str, ask: &str, _time_ms: u64| {
            let live_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            *state.current_bid_ask.lock().unwrap() = (bid.to_owned(), ask.to_owned());
            let _ = state.ws_push_tx.send(json!({
                "channel": "bbo",
                "data": {
                    "coin": "BTC",
                    "time": live_ms,
                    "bbo": [
                        { "px": bid, "sz": "5.0", "n": 1 },
                        { "px": ask, "sz": "5.0", "n": 1 }
                    ]
                }
            }));
        };

        // Session 1: Create an active manual opening Chase with a resting child order at 50000.0.
        let parent_id = {
            let host1 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("30000")));
            let (ctx1, mut hosted1) = host1.spawn_hosted(None);
            hosted1.wait_until_ready(&ctx1, WAIT).await.unwrap();

            let mgr1 = Rc::new(SmartOrderManager::new());
            mgr1.attach_context(&ctx1);
            let cmd = parse_command("chase buy 0.010 to 50100 for BTC").unwrap();
            let res = ctx1
                .execute_manual_command(&cmd, Some("BTC"))
                .await
                .expect("submit opening chase in session 1");
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder summary");
            };
            assert_eq!(summary.status, "active");
            wait_for(|| state.open_orders.lock().unwrap().len() == 1).await;

            mgr1.shutdown().await;
            hosted1.stop_and_dispose().await.unwrap();
            summary.parent_id
        };

        let original_oid = state.open_orders.lock().unwrap()[0].oid;
        let oid_after_session1 = state.next_oid.load(Ordering::SeqCst);

        // Session 2: Restart with slow startup snapshot (`WaitingForReconciliation`).
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state.cancel_request_count.store(0, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("30000")));
        let (ctx2, hosted2) = host2.spawn_hosted(None);
        ctx2.wait_until_running(WAIT).await.unwrap();
        wait_for(|| ctx2.recovery_gate.as_ref().is_some_and(|g| g.state().ready)).await;

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        let retrieve_parent = || {
            mgr2.query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .expect("recovered Chase parent must exist")
        };
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let durable_paused = || -> bool {
            raw.query_row("SELECT paused FROM account_risk_settings", [], |row| {
                row.get(0)
            })
            .unwrap()
        };
        let stored_parent_status = || -> String {
            raw.query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [&parent_id],
                |row| row.get(0),
            )
            .unwrap()
        };

        let halt_cmd = parse_command("halt").unwrap();
        let resume_cmd = parse_command("resume").unwrap();

        // Part A: `execute_manual_command("halt")` commits `paused=true` durably in SQLite and is
        // then dropped BEFORE receiving its reply while a parked parent awaits startup recovery.
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut halt_in_flight = Box::pin(ctx2.execute_manual_command(&halt_cmd, None));
        assert!(futures::poll!(&mut halt_in_flight).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();
        wait_for(|| ctx2.recovery_status().state == velo_command::protocol::RecoveryState::Ready)
            .await;
        wait_for(durable_paused).await;
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        assert!(ctx2.risk_gate.has_in_flight_halt());

        drop(halt_in_flight);
        // Zero-gap fail-closed invariant: opening gate stays closed immediately on drop.
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);

        // Detached LocalSet owner task must apply `paused=true`, clear `in_flight_halts`, keep
        // opening gate closed & RiskEngine in Reducing, and run `on_halt()` pausing the parent.
        wait_for(|| ctx2.risk_gate.settings().paused && !ctx2.risk_gate.has_in_flight_halt()).await;
        wait_for(|| stored_parent_status() == "paused").await;
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            ctx2.risk_engine.borrow().trading_state(),
            nautilus_model::enums::TradingState::Reducing
        );
        assert_eq!(retrieve_parent().status, "paused");
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);

        // Moving BBO while paused must NOT open the gate, resume the parent, or emit any order.
        push_bbo("50020.0", "50022.0", 1_700_000_006_000);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        assert!(ctx2.risk_gate.settings().paused);
        assert_eq!(retrieve_parent().status, "paused");
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_after_session1);
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);
        assert_eq!(state.open_orders.lock().unwrap()[0].oid, original_oid);

        // Subsequent explicit `resume` recovers cleanly to `active` and re-pegs to 50020.
        ctx2.execute_manual_command(&resume_cmd, None)
            .await
            .unwrap();
        assert!(!ctx2.risk_gate.settings().paused);
        assert!(ctx2.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 0);
        wait_for(|| {
            let orders = state.open_orders.lock().unwrap();
            orders.len() == 1 && orders[0].limit_px == "50020"
        })
        .await;
        assert_eq!(retrieve_parent().status, "active");

        // Part B: Direct `set_risk_paused_async(true)` dropped AFTER durable SQLite commit on a
        // live (non-parked) active opening parent must STILL keep opening blocked and run
        // `on_halt()` pausing the parent with 0 new venue orders on a subsequent BBO move.
        let oid_before_part_b = state.next_oid.load(Ordering::SeqCst);
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut direct_halt = Box::pin(ctx2.set_risk_paused_async(true));
        assert!(futures::poll!(&mut direct_halt).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();
        wait_for(durable_paused).await;
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        assert!(ctx2.risk_gate.has_in_flight_halt());

        drop(direct_halt);
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        wait_for(|| ctx2.risk_gate.settings().paused && !ctx2.risk_gate.has_in_flight_halt()).await;
        wait_for(|| stored_parent_status() == "paused").await;
        assert_eq!(retrieve_parent().status, "paused");
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            ctx2.risk_engine.borrow().trading_state(),
            nautilus_model::enums::TradingState::Reducing
        );

        push_bbo("50040.0", "50042.0", 1_700_000_007_000);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(state.next_oid.load(Ordering::SeqCst), oid_before_part_b);
        assert_eq!(retrieve_parent().status, "paused");

        let empty_cache = nautilus_common::cache::Cache::default();
        assert!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&empty_cache, btc_id)
                > Decimal::ZERO
        );

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r8_dropped_earlier_halt_superseded_by_newer_resume_completes_deferred_recovery() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r8-dropped-superseded-halt.sqlite");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let parent_id = {
            let host1 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("30000")));
            let (ctx1, mut hosted1) = host1.spawn_hosted(None);
            hosted1.wait_until_ready(&ctx1, WAIT).await.unwrap();

            let mgr1 = Rc::new(SmartOrderManager::new());
            mgr1.attach_context(&ctx1);
            let cmd = parse_command("chase buy 0.010 to 50100 for BTC").unwrap();
            let res = ctx1
                .execute_manual_command(&cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder summary");
            };
            wait_for(|| state.open_orders.lock().unwrap().len() == 1).await;

            mgr1.shutdown().await;
            hosted1.stop_and_dispose().await.unwrap();
            summary.parent_id
        };

        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state.cancel_request_count.store(0, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("30000")));
        let (ctx2, hosted2) = host2.spawn_hosted(None);
        ctx2.wait_until_running(WAIT).await.unwrap();
        wait_for(|| ctx2.recovery_gate.as_ref().is_some_and(|g| g.state().ready)).await;

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        let retrieve_parent = || {
            mgr2.query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .expect("recovered Chase parent must exist")
        };

        let halt_cmd = parse_command("halt").unwrap();
        let resume_cmd = parse_command("resume").unwrap();
        let raw = rusqlite::Connection::open(&db_path).unwrap();

        // Enqueue earlier `halt`, unblock SQLite so it commits, reach `Ready`, then commit a newer
        // `resume` (which defers behind the earlier `halt`'s latch), then DROP the earlier `halt`
        // caller future!
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut earlier_halt = Box::pin(ctx2.execute_manual_command(&halt_cmd, None));
        assert!(futures::poll!(&mut earlier_halt).is_pending());
        raw.execute_batch("ROLLBACK").unwrap();

        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();
        wait_for(|| ctx2.recovery_status().state == velo_command::protocol::RecoveryState::Ready)
            .await;

        ctx2.execute_manual_command(&resume_cmd, None)
            .await
            .unwrap();
        assert!(!ctx2.risk_gate.settings().paused);
        assert!(ctx2.risk_gate.has_in_flight_halt());
        assert!(ctx2.risk_gate.has_pending_resume());
        assert!(!ctx2.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);

        // Case C: Dropping the earlier superseded `halt` future hands off to the detached owner
        // task, which sees `Superseded`, releases `in_flight_halts`, opens `opening_gate`, and
        // completes deferred resume + startup recovery cleanly!
        drop(earlier_halt);
        wait_for(|| {
            ctx2.opening_gate.as_ref().unwrap().state().ready
                && mgr2.awaiting_startup_reconcile_count() == 0
        })
        .await;
        assert!(!ctx2.risk_gate.settings().paused);
        assert!(!ctx2.risk_gate.has_in_flight_halt());
        assert!(!ctx2.risk_gate.has_pending_resume());
        assert_eq!(retrieve_parent().status, "active");

        *state.current_bid_ask.lock().unwrap() = ("50020.0".to_owned(), "50022.0".to_owned());
        let _ = state.ws_push_tx.send(json!({
            "channel": "bbo",
            "data": {
                "coin": "BTC",
                "time": std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64,
                "bbo": [
                    { "px": "50020.0", "sz": "5.0", "n": 1 },
                    { "px": "50022.0", "sz": "5.0", "n": 1 }
                ]
            }
        }));
        wait_for(|| {
            let orders = state.open_orders.lock().unwrap();
            orders.len() == 1 && orders[0].limit_px == "50020"
        })
        .await;

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn r8_dropped_committed_resume_applies_resume_and_resumes_paused_parent() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("r8-dropped-committed-resume.sqlite");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("30000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let cmd = parse_command("chase buy 0.010 to 50100 for BTC").unwrap();
        let res = ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
        let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
            panic!("expected SmartOrder summary");
        };
        let parent_id = summary.parent_id;
        wait_for(|| state.open_orders.lock().unwrap().len() == 1).await;
        let first_oid = state.open_orders.lock().unwrap()[0].oid;

        let halt_cmd = parse_command("halt").unwrap();
        let resume_cmd = parse_command("resume").unwrap();
        ctx.execute_manual_command(&halt_cmd, None).await.unwrap();
        state.inject_cancel_by_oid(first_oid, 1_700_000_010_000);
        let retrieve_parent = || {
            mgr.query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == parent_id)
                .unwrap()
        };
        wait_for(|| retrieve_parent().active_child_id.is_none()).await;
        assert_eq!(retrieve_parent().status, "paused");

        let raw = rusqlite::Connection::open(&db_path).unwrap();
        let durable_paused = || -> bool {
            raw.query_row("SELECT paused FROM account_risk_settings", [], |row| {
                row.get(0)
            })
            .unwrap()
        };
        let oid_before = state.next_oid.load(Ordering::SeqCst);

        // Hold SQLite lock, drive `execute_manual_command("resume")` until it enqueues
        // `paused=false` onto the FIFO, release lock so SQLite commits `paused=false`, then DROP
        // the caller future before awaiting the reply.
        let db = ctx.intent_db().unwrap().clone();
        let writes_before = db.write_count();
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut resume_in_flight = Box::pin(ctx.execute_manual_command(&resume_cmd, None));
        timeout(WAIT, async {
            while db.write_count() <= writes_before {
                assert!(futures::poll!(&mut resume_in_flight).is_pending());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("resume did not enqueue paused=false onto FIFO");
        raw.execute_batch("ROLLBACK").unwrap();
        wait_for(|| !durable_paused()).await;

        drop(resume_in_flight);
        wait_for(|| {
            !ctx.risk_gate.settings().paused && ctx.opening_gate.as_ref().unwrap().state().ready
        })
        .await;
        wait_for(|| state.next_oid.load(Ordering::SeqCst) > oid_before).await;
        assert_eq!(retrieve_parent().status, "active");

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}
