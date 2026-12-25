//! Full emergency path against loopback sockets, including the adapter's
//! shared 2,000 messages/minute limiter and the real order writer.
use super::*;

const DEXES: usize = 299;
const BUDGET: Duration = Duration::from_secs(10);

#[test]
fn force_then_immediate_empty_force_uses_three_complete_rounds() {
    exercise(false);
}

#[test]
fn force_checks_an_independent_image_after_a_filled_close() {
    exercise(true);
}

fn exercise(residual: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            open_owned(&ctx, &state, "0.008").await;
            state.dex.builders.store(DEXES - 1, Ordering::Release);
            if residual {
                state.dex.residual_round.store(2, Ordering::Release);
            }
            let manager = ctx.nuke_manager();
            let report = timeout(BUDGET, manager.execute_nuke(true, true, None))
                .await?
                .unwrap();
            assert_eq!(report.close_attempts.len(), 1, "{report:?}");
            assert_eq!(
                report.close_attempts[0].filled_qty,
                Decimal::new(8, 3),
                "{report:?}"
            );
            assert_eq!(state.dex.rounds.load(Ordering::Relaxed), 2, "{report:?}");
            assert_eq!(state.dex.messages.load(Ordering::Relaxed), 2 * DEXES);
            if residual {
                assert_eq!(
                    report.state,
                    NukeTaskState::HaltedForManualReview,
                    "{report:?}"
                );
                assert!(report.latched && report.verified_at_ms.is_none());
                assert!(
                    report
                        .residual_positions
                        .iter()
                        .any(|p| p.quantity == Decimal::new(1, 3)),
                    "{report:?}"
                );
            } else {
                assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                assert!(report.verified_at_ms.is_some());
                let repeat = timeout(BUDGET, manager.execute_nuke(true, true, None))
                    .await?
                    .unwrap();
                assert_eq!(repeat.state, NukeTaskState::CompletedLatched, "{repeat:?}");
                assert!(
                    repeat.verified_at_ms.is_some()
                        && repeat.close_attempts.is_empty()
                        && repeat.canceled_orders.is_empty()
                );
                assert_eq!(state.dex.rounds.load(Ordering::Relaxed), 3);
                assert_eq!(state.dex.messages.load(Ordering::Relaxed), 3 * DEXES);
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn six_full_images_fit_the_shared_budget_and_still_observe_new_exposure() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            state.dex.builders.store(DEXES - 1, Ordering::Release);
            state.dex.residual_round.store(6, Ordering::Release);
            let manager = ctx.nuke_manager();
            for round in 1..=6 {
                let report = timeout(BUDGET, manager.execute_nuke(true, true, None))
                    .await?
                    .unwrap();
                assert_eq!(state.dex.rounds.load(Ordering::Relaxed), round);
                assert_eq!(state.dex.messages.load(Ordering::Relaxed), round * DEXES);
                assert!(report.close_attempts.is_empty());
                if round == 6 {
                    assert_eq!(
                        report.state,
                        NukeTaskState::HaltedForManualReview,
                        "{report:?}"
                    );
                    assert!(!report.residual_positions.is_empty());
                } else {
                    assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                }
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn cancellation_or_concurrent_change_invalidates_the_sweep() {
    #[derive(Clone, Copy)]
    enum Change {
        CancelOrder,
        CancelTwap,
        Observation,
        Disconnect,
    }
    use Change::*;
    for change in [CancelOrder, CancelTwap, Observation, Disconnect] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                state.dex.builders.store(2, Ordering::Release);
                state.dex.residual_round.store(3, Ordering::Release);
                let manager = ctx.nuke_manager();
                let cancel = matches!(change, CancelOrder | CancelTwap);
                let report = if cancel {
                    if matches!(change, CancelTwap) {
                        place(&ctx, &state, BUY).await;
                        state.native_twap.lock().unwrap().terminate_on_cancel = true;
                    } else {
                        state.native_twap.lock().unwrap().orders.push(json!({
                            "coin":"BTC","oid":87,"side":"B","sz":"0.001","origSz":"0.001",
                            "timestamp":1700000000000u64,"limitPx":"49000"
                        }));
                    }
                    manager.execute_nuke(true, true, None).await
                } else {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let (resume, wait) = tokio::sync::oneshot::channel();
                    state.native_twap.lock().unwrap().pause = Some((tx, wait));
                    tokio::join!(manager.execute_nuke(true, true, None), async {
                        timeout(BUDGET, rx).await.unwrap().unwrap();
                        // The first sweep saw d1. Removing it from both
                        // directory and states must not shrink either reread.
                        if matches!(change, Disconnect) {
                            ctx.venue
                                .adapter
                                .as_ref()
                                .unwrap()
                                .execution_handle()
                                .unwrap()
                                .gates
                                .mark_disconnected();
                        } else {
                            state.dex.builders.store(1, Ordering::Release);
                            // A new venue fact invalidates the sweep. Concurrent
                            // reads of the same empty history do not.
                            {
                                let mut plans = state.native_twap.lock().unwrap();
                                plans.start = Some(1_699_999_999_000);
                                plans.rows = Some(vec![(77, "terminated")]);
                            }
                            query_account_twaps(&ctx).await;
                        }
                        resume.send(()).unwrap();
                    })
                    .0
                }
                .unwrap();
                assert_eq!(
                    report.canceled_orders.len(),
                    usize::from(cancel),
                    "{report:?}"
                );
                assert_eq!(
                    report.state,
                    NukeTaskState::HaltedForManualReview,
                    "{report:?}"
                );
                assert!(report.latched && report.verified_at_ms.is_none());
                if matches!(change, Disconnect) {
                    assert!(
                        report
                            .failure_reasons
                            .iter()
                            .any(|s| s.contains("account_generation")),
                        "{report:?}"
                    );
                    assert!(report.close_attempts.is_empty());
                } else {
                    assert_eq!(state.dex.rounds.load(Ordering::Relaxed), 3, "{report:?}");
                    assert_eq!(state.dex.messages.load(Ordering::Relaxed), 3 * 2 * 3);
                    assert!(!report.residual_positions.is_empty(), "{report:?}");
                }
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn disconnected_symbol_close_cannot_send_after_the_sweep() {
    use velo_command::{command::Command, protocol::CLOSE_UNSUBMITTED_DISCONNECTED_CODE};

    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            open_owned(&ctx, &state, "0.008").await;
            state.dex.builders.store(DEXES - 1, Ordering::Release);
            state.dex.stall_builder.store(true, Ordering::Release);
            let (cancel, receiver) = tokio::sync::watch::channel(false);
            let command = Command::parse_repl("close -s BTC").unwrap();
            let (result, ()) = timeout(BUDGET, async {
                tokio::join!(
                    ctx.execute_manual_command_with_cancel(&command, None, Some(receiver)),
                    async {
                        while state.dex.rounds.load(Ordering::Acquire) == 0 {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        cancel.send_replace(true);
                    }
                )
            })
            .await?;
            assert_eq!(
                result.unwrap_err().code,
                CLOSE_UNSUBMITTED_DISCONNECTED_CODE
            );
            assert_eq!(state.dex.rounds.load(Ordering::Relaxed), 1);
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn missing_builder_times_out_latched_with_ws_and_rest_progress() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            state.dex.builders.store(2, Ordering::Release);
            state.dex.stall_builder.store(true, Ordering::Release);
            // Scope the order sweep so the timeout occurs in read_close_snapshot.
            let btc = ctx.resolve_instrument("BTC").unwrap().id();
            let report = ctx
                .nuke_manager()
                .execute_nuke(false, true, Some(btc))
                .await
                .unwrap();
            assert_eq!(
                report.state,
                NukeTaskState::HaltedForManualReview,
                "{report:?}"
            );
            assert!(report.latched && report.verified_at_ms.is_none());
            let failure = report.failure_reasons.join(" ");
            for field in [
                "venue_positions_timeout",
                "phase=rest_backfill",
                "dex_count=3",
                "ws_received=2",
                "rest_backfill=1",
                "ws_ms=",
                "rest_ms=",
                "ws_timeout=ws_receive",
            ] {
                assert!(failure.contains(field), "missing {field}: {failure}");
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
