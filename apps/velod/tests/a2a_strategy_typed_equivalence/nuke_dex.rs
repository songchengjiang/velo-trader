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
            assert_eq!(state.dex.messages.load(Ordering::Relaxed), DEXES + 1);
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
                assert_eq!(state.dex.messages.load(Ordering::Relaxed), DEXES + 2);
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
                assert_eq!(
                    state.dex.messages.load(Ordering::Relaxed),
                    DEXES - 1 + round
                );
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
                    state.dex.scoped_pause.lock().unwrap().replace((tx, wait));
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
                    assert_eq!(state.dex.messages.load(Ordering::Relaxed), 2 + 3);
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
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, wait) = tokio::sync::oneshot::channel();
            *state.dex.scoped_pause.lock().unwrap() = Some((entered, wait));
            let (cancel, receiver) = tokio::sync::watch::channel(false);
            let command = Command::parse_repl("close -s BTC").unwrap();
            let (result, ()) = timeout(BUDGET, async {
                tokio::join!(
                    ctx.execute_manual_command_with_cancel(&command, None, Some(receiver)),
                    async {
                        started.await.unwrap();
                        assert_eq!(state.dex.rounds.load(Ordering::Acquire), 0);
                        cancel.send_replace(true);
                        let _ = release.send(());
                    }
                )
            })
            .await?;
            assert_eq!(
                result.unwrap_err().code,
                CLOSE_UNSUBMITTED_DISCONNECTED_CODE
            );
            assert_eq!(state.dex.rounds.load(Ordering::Relaxed), 0);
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
            let report = ctx
                .nuke_manager()
                .execute_nuke(false, true, None)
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
                "venue_open_orders_",
                "timeout",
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

#[test]
fn scoped_close_and_nuke_bypass_299_dex_fanout_with_dex_count_one() {
    use velo_command::command::Command;
    for action in ["close -s BTC", "nuke -s BTC", "nuke -s BTC --force"] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _market = ctx.subscribe_manual_market(id).unwrap();
                open_owned(&ctx, &state, "0.008").await;
                state.dex.builders.store(DEXES - 1, Ordering::Release);
                state.dex.requests.lock().unwrap().clear();
                if action.starts_with("close") {
                    ctx.execute_manual_command_with_cancel(
                        &Command::parse_repl(action).unwrap(),
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                } else {
                    let report = ctx
                        .nuke_manager()
                        .execute_nuke(false, action.ends_with("--force"), Some(id))
                        .await
                        .unwrap();
                    assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                }
                assert_eq!(state.dex.messages.load(Ordering::Acquire), 0);
                let calls = state.dex.requests.lock().unwrap().clone();
                assert!(calls.iter().any(|(kind, _)| kind == "frontendOpenOrders"));
                assert!(
                    calls.iter().all(|(kind, dex)| dex.is_empty()
                        && !matches!(kind.as_str(), "perpDexs" | "userAbstraction")),
                    "{action} {calls:?}"
                );
                if action == "nuke -s BTC" {
                    assert!(!calls.iter().any(|(kind, _)| kind == "clearinghouseState"));
                } else {
                    assert!(calls.iter().any(|(kind, _)| kind == "clearinghouseState"));
                    assert_eq!(state.native_twap.lock().unwrap().exits.len(), 1);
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
fn persistent_mirror_bootstraps_once_and_serves_five_consecutive_force_nukes() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        state.dex.builders.store(DEXES - 1, Ordering::Release);
        state.dex.twap_stream.store(true, Ordering::Release);
        {
            let mut plans = state.native_twap.lock().unwrap();
            plans.start = Some(1_700_000_000_000);
            plans.rows = Some(vec![(77, "terminated")]);
        }
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            open_owned(&ctx, &state, "0.008").await;
            for oid in [87, 88] {
                let protection = json!({
                    "coin":"BTC","oid":oid,"side":"A","sz":"0.008","origSz":"0.008","reduceOnly":true,
                    "timestamp":1700000000000u64,"limitPx":"51000"
                });
                state.native_twap.lock().unwrap().orders.push(protection);
            }
            let manager = ctx.nuke_manager();
            for i in 0..6 {
                state.dex.requests.lock().unwrap().clear();
                let report = manager.execute_nuke(true, true, None).await.unwrap();
                assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                assert!(report.latched && report.verified_at_ms.is_some());
                assert_eq!(
                    report.position_verification,
                    velo_command::protocol::NukePositionVerification::VerifiedFlat
                );
                assert_eq!(report.close_attempts.len(), usize::from(i == 0));
                assert_eq!(report.canceled_orders.len(), if i == 0 { 2 } else { 0 });
                let calls=state.dex.requests.lock().unwrap();
                let count=|kind| calls.iter().filter(|(k,_)|k==kind).count();
                if i==0 {
                    // Each write still has its own full verification.
                    assert_eq!(count("twapHistory"),2,"{calls:?}");
                    assert_eq!(count("userTwapSliceFills"),2,"{calls:?}");
                    assert_eq!(count("frontendOpenOrders"),3,"{calls:?}");
                } else {
                    assert_eq!(count("twapHistory")+count("userTwapSliceFills")+count("userAbstraction"),0,"{calls:?}");
                    assert_eq!(count("perpDexs"),1);
                    assert_eq!(count("frontendOpenOrders"),1);
                    assert_eq!(count("clearinghouseState"),1);
                    assert_eq!(count("spotClearinghouseState"),1);
                    assert_eq!(calls.len(),4,"expected 44w, got {calls:?}");
                }
                assert!(report.residual_positions.is_empty());
            }
            state.dex.fault.store(5,Ordering::Release);
            state.dex.requests.lock().unwrap().clear();
            let _ = manager.execute_nuke(true,true,None).await.unwrap();
            assert!(state.dex.requests.lock().unwrap().iter().any(|(k,_)|k=="twapHistory"));
            let messages = state.dex.messages.load(Ordering::Acquire);
            assert_eq!(state.dex.connections.load(Ordering::Acquire), 1);
            assert!((DEXES..400).contains(&messages), "{messages}");
            let command = velo_command::command::Command::parse_repl("close -s BTC").unwrap();
            let flat = ctx.execute_manual_command_with_cancel(&command, None, None).await.unwrap_err();
            assert_eq!(flat.code, "no_open_position");
            assert_eq!(state.dex.messages.load(Ordering::Acquire), messages);
            assert_eq!(state.native_twap.lock().unwrap().exits.len(), 1);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn mirror_disconnect_overflow_and_error_frame_fail_closed_latched() {
    for fault in [1, 2, 3, 4] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                state.dex.builders.store(DEXES - 1, Ordering::Release);
                if fault == 4 {
                    ctx.venue
                        .adapter
                        .as_ref()
                        .unwrap()
                        .execution_handle()
                        .unwrap()
                        .ws_client
                        .pause_loopback_mirror_until_full();
                }
                state.dex.fault.store(fault, Ordering::Release);
                state.dex.requests.lock().unwrap().clear();
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(true, true, None)
                    .await
                    .unwrap();
                assert_eq!(
                    report.state,
                    NukeTaskState::HaltedForManualReview,
                    "{report:?}"
                );
                assert!(report.latched && report.verified_at_ms.is_none());
                assert!(report.close_attempts.is_empty());
                if fault == 4 {
                    assert!(
                        report
                            .failure_reasons
                            .iter()
                            .any(|why| why.contains("ChannelOverflow")),
                        "{report:?}"
                    );
                }
                assert_eq!(
                    report.position_verification,
                    velo_command::protocol::NukePositionVerification::Unverified
                );
                assert!(
                    state
                        .dex
                        .requests
                        .lock()
                        .unwrap()
                        .iter()
                        .all(|(_, dex)| dex.is_empty())
                );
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
fn out_of_scope_nuke_reports_fresh_unattributed_residual_and_never_closes_it() {
    run_isolated_local_test(|| async {
        use velo_venues::hyperliquid::PerpDexScope;
        let (host, _dir, http, ws, state) = mock_host_with_options(
            None,
            false,
            None,
            None,
            false,
            BookFeedMode::Snapshot,
            HyperliquidLiveOptions {
                perp_dex_scope: PerpDexScope::Explicit { dexes: vec![] },
                ..Default::default()
            },
        )
        .await;
        state.dex.named_market.store(true, Ordering::Release);
        state.dex.builders.store(805, Ordering::Release);
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let barrier = || async {
                handle
                    .ws_client
                    .mirror_barrier_read(&handle.account_address, &Default::default())
                    .await
                    .unwrap()
            };
            state.dex.external_position.store(true, Ordering::Release);
            let _ = barrier().await;
            assert!(!handle.gates.opening.account_snapshot_current());
            assert!(
                ctx.reconcile_account_recovery()
                    .await
                    .unwrap_err()
                    .contains("out_of_scope_dex_position")
            );
            let report = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            assert_eq!(
                report.state,
                NukeTaskState::HaltedForManualReview,
                "{report:?}"
            );
            assert!(
                report.latched
                    && report.verified_at_ms.is_none()
                    && report.close_attempts.is_empty()
            );
            assert_eq!(
                report.position_verification,
                velo_command::protocol::NukePositionVerification::VerifiedWithResiduals,
                "{report:?}"
            );
            assert_eq!(report.residual_positions.len(), 1);
            let residual = &report.residual_positions[0];
            assert!(
                residual.unattributed && residual.instrument.contains("d0:ETH"),
                "{report:?}"
            );
            assert_eq!(residual.side, "sell");
            assert_eq!(residual.quantity, Decimal::ONE);
            state.dex.external_position.store(false, Ordering::Release);
            let _ = barrier().await;
            assert!(handle.gates.out_of_scope_position().is_none());
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(handle.gates.opening.account_snapshot_current());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn incremental_dex_listing_discovers_and_cancels_the_new_order() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        state.dex.listing.store(true, Ordering::Release);
        state.dex.builders.store(298, Ordering::Release);
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            assert_eq!(state.dex.subscribed.lock().unwrap().len(), 298);
            state.dex.requests.lock().unwrap().clear();
            state.native_twap.lock().unwrap().orders.push(json!({
                "coin":"d298:ETH","oid":88,"side":"B","sz":"1","origSz":"1","reduceOnly":false,
                "timestamp":1700000000000u64,"limitPx":"90","orderType":"Limit","tif":"Gtc"
            }));
            state.dex.builders.store(299, Ordering::Release);
            let report = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.canceled_orders.len(), 1);
            assert_eq!(
                report.canceled_orders[0].venue_order_id.as_deref(),
                Some("88")
            );
            assert_eq!(report.canceled_orders[0].status, "canceled");
            assert_eq!(state.dex.connections.load(Ordering::Acquire), 1);
            assert_eq!(&state.dex.subscribed.lock().unwrap()[298..], ["d298"]);
            assert!(state.native_twap.lock().unwrap().orders.is_empty());
            let sent = state.dex.canceled.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0]["cancels"][0]["o"], 88);
            assert_eq!(sent[0]["cancels"][0]["a"], 3_090_000);
            let requests = state.dex.requests.lock().unwrap();
            assert!(requests.iter().any(|(op, _)| op == "perpDexs"));
            assert!(
                requests
                    .iter()
                    .filter(|(op, d)| op == "frontendOpenOrders" && d == "d298")
                    .count()
                    >= 2
            );
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn scoped_force_overlaps_settled_reads_and_checks_both_sides_of_close() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        {
            let mut plans = state.native_twap.lock().unwrap();
            plans.start = Some(1_700_000_000_000);
            plans.rows = Some(vec![(77, "terminated")]);
        }
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _quotes = ctx.subscribe_manual_market(id).unwrap();
            open_owned(&ctx, &state, "0.008").await;
            state.dex.builders.store(DEXES - 1, Ordering::Release);
            state.dex.requests.lock().unwrap().clear();
            let (parent, release) = (
                Arc::new(tokio::sync::Notify::new()),
                Arc::new(tokio::sync::Notify::new()),
            );
            let (child, seen) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.history_barrier = Some((parent.clone(), release.clone()));
                p.slice_pause = Some((child, wait));
            }
            let manager = ctx.nuke_manager();
            let (report, ()) = tokio::join!(manager.execute_nuke(false, true, Some(id)), async {
                // Neither endpoint can complete before the other reaches the server.
                parent.notified().await;
                timeout(BUDGET, seen).await.unwrap().unwrap();
                assert!(state.native_twap.lock().unwrap().exits.is_empty());
                release.notify_one();
                resume.send(()).unwrap();
            });
            let report = report.unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.close_attempts.len(), 1);
            let calls = state.dex.requests.lock().unwrap();
            for (name, n) in [
                ("twapHistory", 2),
                ("userTwapSliceFills", 2),
                ("frontendOpenOrders", 2),
                ("clearinghouseState", 2),
                ("perpDexs", 0),
                ("userAbstraction", 0),
            ] {
                assert_eq!(
                    calls.iter().filter(|(op, _)| op == name).count(),
                    n,
                    "{name} {calls:?}"
                );
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

fn scoped_history_barrier(
    state: &MockLiveState,
) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
    let pair = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    state.native_twap.lock().unwrap().history_barrier = Some(pair.clone());
    pair
}

pub(super) fn pause_scoped_position(
    state: &MockLiveState,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (entered, seen) = tokio::sync::oneshot::channel();
    let (resume, wait) = tokio::sync::oneshot::channel();
    *state.dex.scoped_pause.lock().unwrap() = Some((entered, wait));
    (seen, resume)
}

#[test]
fn scoped_force_nuke_reuses_discovery_snapshot_and_overlaps_final_verification() {
    for late_parent in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.start = Some(1_700_000_000_000);
                p.rows = Some(vec![(77, "terminated")]);
            }
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _quotes = ctx.subscribe_manual_market(id).unwrap();
                open_owned(&ctx, &state, "0.008").await;
                state.dex.builders.store(DEXES - 1, Ordering::Release);
                state.dex.requests.lock().unwrap().clear();
                let manager = ctx.nuke_manager();
                let (initial, release) = scoped_history_barrier(&state);
                let (position, resume) = pause_scoped_position(&state);
                let (report, ()) = timeout(BUDGET, async {
                    tokio::join!(
                        Box::pin(manager.execute_nuke(false, true, Some(id))),
                        async {
                            initial.notified().await;
                            position.await.unwrap();
                            assert!(state.native_twap.lock().unwrap().exits.is_empty());
                            let (final_read, finish) = scoped_history_barrier(&state);
                            let (position, resume_final) = pause_scoped_position(&state);
                            if late_parent {
                                state
                                    .native_twap
                                    .lock()
                                    .unwrap()
                                    .rows
                                    .as_mut()
                                    .unwrap()
                                    .push((78, "terminated"));
                            }
                            release.notify_one();
                            resume.send(()).unwrap();
                            // Neither response is released until both requests
                            // have reached the mock *after* the single close.
                            final_read.notified().await;
                            position.await.unwrap();
                            assert_eq!(state.native_twap.lock().unwrap().exits.len(), 1);
                            resume_final.send(()).unwrap();
                            finish.notify_one();
                        }
                    )
                })
                .await?;
                let report = report.unwrap();
                assert_eq!(report.close_attempts.len(), 1, "{report:?}");
                assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                let calls = state.dex.requests.lock().unwrap();
                for kind in ["frontendOpenOrders", "clearinghouseState"] {
                    assert_eq!(
                        calls.iter().filter(|(op, _)| op == kind).count(),
                        2 + usize::from(late_parent),
                        "{calls:?}"
                    );
                }
                assert!(
                    calls.iter().all(|(op, dex)| dex.is_empty()
                        && !matches!(
                            op.as_str(),
                            "perpDexs" | "userAbstraction" | "spotClearinghouseState"
                        )),
                    "{calls:?}"
                );
                assert_eq!(state.dex.messages.load(Ordering::Acquire), 0);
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
fn scoped_force_nuke_reused_discovery_still_rejects_unattributed_position_and_twap_conflict() {
    use velo_command::protocol::NukePositionVerification;
    for conflict in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.start = Some(1_700_000_000_000);
                p.rows = Some(vec![(77, "terminated")]);
            }
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                state.dex.builders.store(DEXES - 1, Ordering::Release);
                state.dex.requests.lock().unwrap().clear();
                if conflict {
                    open_owned(&ctx, &state, "0.008").await;
                    state.native_twap.lock().unwrap().sides.insert(77, "A");
                } else {
                    *state.current_qty.lock().unwrap() = Some("0.008");
                }
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(false, true, Some(id))
                    .await
                    .unwrap();
                assert!(
                    report.close_attempts.is_empty()
                        && report.latched
                        && report.verified_at_ms.is_none(),
                    "{report:?}"
                );
                assert_eq!(
                    report.state,
                    NukeTaskState::HaltedForManualReview,
                    "{report:?}"
                );
                assert!(state.native_twap.lock().unwrap().exits.is_empty());
                if conflict {
                    assert_eq!(
                        report.position_verification,
                        NukePositionVerification::Unverified,
                        "{report:?}"
                    );
                } else {
                    assert_eq!(
                        report.position_verification,
                        NukePositionVerification::VerifiedWithResiduals,
                        "{report:?}"
                    );
                    assert!(report.residual_positions[0].unattributed);
                }
                let calls = state.dex.requests.lock().unwrap();
                assert_eq!(
                    calls
                        .iter()
                        .filter(|(op, _)| op == "clearinghouseState")
                        .count(),
                    1 + usize::from(conflict),
                    "{calls:?} {report:?}"
                );
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}
