use super::*;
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
            let expected = velo_engine::smart_order_planner::parent_to_summary(&previous);
            assert_eq!(
                velo_engine::smart_order_planner::parent_to_summary(&committed_parent()),
                expected
            );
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
            assert_eq!(
                events,
                [velo_engine::smart_order_planner::parent_to_summary(
                    &committed
                )]
            );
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
