//! Same-session native TWAP ownership through the loopback execution engine.
use super::*;

fn publish(
    state: &MockLiveState,
    sell: bool,
    start: &str,
    size: &'static str,
    active: bool,
) -> Value {
    let mut plans = state.native_twap.lock().unwrap();
    let time = plans.starts[&42] + 1;
    let mut slice = child(42, 711, sell, time, start);
    slice["fill"]["sz"] = json!(size);
    plans.executed = Some(size);
    plans.terminate_on_cancel = true;
    plans.rows = Some(vec![(42, if active { "activated" } else { "terminated" })]);
    plans.slices = vec![slice.clone()];
    slice["fill"].clone()
}

async fn push_fill(ctx: &LiveNodeContext, state: &MockLiveState, fill: Value) {
    let trades = fill.as_array().map_or(1, Vec::len);
    let oid = if fill.is_array() {
        &fill[0]["fill"]
    } else {
        &fill
    }["oid"]
        .as_u64()
        .unwrap()
        .to_string();
    let (changed, _sub) = order_changes();
    state.claimed_fill.send_replace(fill);
    timeout(Duration::from_secs(3), async {
        loop {
            if ctx
                .node
                .cache
                .borrow()
                .orders_refs(None, None, None, Some(&ctx.account_id), None)
                .iter()
                .any(|o| {
                    o.venue_order_id().is_some_and(|v| v.as_str() == oid)
                        && !o.filled_qty().is_zero()
                        && o.trade_ids().len() >= trades
                        && o.init_event().reconciliation
                })
            {
                break;
            }
            changed.notified().await;
        }
    })
    .await
    .unwrap();
}

async fn force(ctx: &LiveNodeContext, state: &MockLiveState, expected: Decimal) {
    let id = ctx.resolve_instrument("BTC").unwrap().id();
    let manager = ctx.nuke_manager();
    let count = state.native_twap.lock().unwrap().exits.len();
    let run = manager.execute_nuke(false, true, Some(id));
    tokio::pin!(run);
    let report = tokio::select! {
        report = &mut run => report.unwrap(),
        () = async {
            while state.native_twap.lock().unwrap().exits.len() == count { state.exit_seen.notified().await; }
            *state.current_qty.lock().unwrap() = None;
        } => run.await.unwrap(),
    };
    assert_eq!(report.state, CompletedLatched, "{report:?}");
    assert!(
        report.verified_at_ms.is_some() && report.residual_positions.is_empty(),
        "{report:?}"
    );
    assert_eq!(
        report.position_verification,
        velo_command::protocol::NukePositionVerification::VerifiedFlat
    );
    assert_eq!(report.close_attempts.len(), 1, "{report:?}");
    assert_eq!(report.close_attempts[0].requested_qty, expected);
    assert_eq!(state.native_twap.lock().unwrap().exits[count..], [expected]);
}

async fn close(ctx: &LiveNodeContext, state: &MockLiveState, cmd: &str, qty: Decimal) {
    let count = state.native_twap.lock().unwrap().exits.len();
    let result = ctx
        .execute_manual_command(&Command::parse_repl(cmd).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(
        state.native_twap.lock().unwrap().exits[count..],
        [qty],
        "{:?}",
        result.exchange
    );
}

async fn settle(ctx: &LiveNodeContext, state: &MockLiveState, qty: &'static str) {
    *state.current_qty.lock().unwrap() = Some(qty);
    verify_account(ctx).await;
}

async fn verify_account(ctx: &LiveNodeContext) {
    recover_when_stable(ctx).await.unwrap();
    assert!(!ctx.risk_gate().reconcile_blocking());
}

fn assert_direct_open(ctx: &LiveNodeContext, qty: Decimal, trades: usize) {
    let cache = ctx.node.cache.borrow();
    let positions = cache.positions_open_refs(None, None, None, Some(&ctx.account_id), None);
    assert_eq!(positions.len(), 1);
    let position = &positions[0];
    assert_eq!(position.signed_decimal_qty(), qty);
    let order = cache.order(&position.opening_order_id).unwrap();
    assert!(order.init_event().reconciliation && order.init_event().tags.is_none());
    assert!(!order.is_reduce_only());
    assert_eq!(order.filled_qty().as_decimal(), qty);
    assert_eq!(order.trade_ids().len(), trades);
    assert!(
        inferred_reconciliation_trade_ids(&order)
            .unwrap()
            .is_empty()
    );
    assert!(!velo_live_core::risk_supervisor::verified_position_owner(
        &cache, position
    ));
    assert!(!ctx.risk_gate().reconcile_blocking());
}

#[test]
fn ws_first_slice_cancel_ready_and_force_or_direct_force() {
    for cancel in [true, false] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let fill = publish(&state, false, "0", "0.001", true);
            let reads = state.native_twap.lock().unwrap().account_reads;
            push_fill(&ctx, &state, fill).await;
            assert_direct_open(&ctx, Decimal::new(1, 3), 1);
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let mut matching = state.clearinghouse(Some("0.001"));
            matching["crossMarginSummary"]["accountValue"] = json!("100000.01");
            state.settlement.send_replace(matching);
            timeout(Duration::from_secs(2), async {
                loop {
                    let updated = handle.gates.ledger_updated.notified();
                    if handle.gates.latest_equity_usdc() == Some(Decimal::new(10000001, 2)) {
                        break;
                    }
                    updated.await;
                }
            })
            .await
            .unwrap();
            assert!(!handle.gates.take_position_discrepancy(
                &ctx.node.cache.borrow(),
                ctx.account_id,
                ctx.primary_venue
            ));
            assert_eq!(state.native_twap.lock().unwrap().account_reads, reads);
            assert!(!ctx.risk_gate().reconcile_blocking());
            // No intervening account reconciliation before either command.
            *state.current_qty.lock().unwrap() = Some("0.001");
            if cancel {
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(false, false, Some(id))
                    .await
                    .unwrap();
                assert_eq!(report.state, CompletedLatched, "{report:?}");
                assert!(report.close_attempts.is_empty());
                assert!(state.native_twap.lock().unwrap().exits.is_empty());
                assert_eq!(
                    ctx.recovery_status().state,
                    velo_command::protocol::RecoveryState::Ready
                );
            }
            force(&ctx, &state, Decimal::new(1, 3)).await;
            assert_eq!(state.native_twap.lock().unwrap().cancels, 1);
        });
    }
}

// Nautilus logging is process-global. Isolate the opening paths from tests
// that intentionally reject reduce-only fills or exercise synthetic repairs.
#[test]
fn ws_opening_diagnostics_are_clean() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--nocapture",
            "--test-threads=1",
            "owner::ws_first_slice_",
            "owner::ws_split_first_slice_",
            "owner::startup_replays_real_",
            "owner::startup_first_slice_",
            "owner::reconnect_missed_active_",
        ])
        .output()
        .unwrap();
    let log = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success() && log.contains("6 passed"), "{log}");
    for error in [
        "Cannot open NETTING position",
        "Generated inferred fill",
        "InvalidStateTransition",
    ] {
        assert!(!log.contains(error), "{error}");
    }
}

#[test]
fn ws_split_first_slice_opens_once_before_any_snapshot() {
    with_market(|ctx, state| async move {
        let mut row: Value = serde_json::from_str(include_str!(
            "../../../../vendor/nautilus-hyperliquid/test_data/wire_corpus/ws_user_twap_slice_fill.json"
        )).unwrap();
        let first = &mut row["data"]["twapSliceFills"][0];
        first["twapId"] = json!(42);
        first["fill"]["sz"] = json!("0.00010");
        let mut second = first.clone();
        second["fill"]["startPosition"] = json!("0.00010");
        second["fill"]["sz"] = json!("0.00014");
        second["fill"]["tid"] = json!(1234);
        push_fill(&ctx, &state, json!([first, second])).await;
        assert_direct_open(&ctx, Decimal::new(24, 5), 2);
    });
}

#[test]
fn external_ws_twap_opens_without_authorizing_either_exit() {
    with_market(|ctx, state| async move {
        let time = get_atomic_clock_realtime().get_time_ms();
        let slice = child(99, 712, false, time, "0");
        {
            let mut plans = state.native_twap.lock().unwrap();
            plans.start = Some(time);
            plans.rows = Some(vec![(99, "terminated")]);
            plans.executed = Some("0.002");
            plans.slices = vec![slice.clone()];
        }
        push_fill(&ctx, &state, slice["fill"].clone()).await;
        assert_direct_open(&ctx, Decimal::new(2, 3), 1);
        *state.current_qty.lock().unwrap() = Some("0.002");
        assert_halted(&ctx, &state).await;
        settle(&ctx, &state, "0.002").await;
        reject_both(&ctx, &state).await;
    });
}

#[test]
fn immediate_cancel_cannot_cover_a_direct_slice_with_a_stale_venue_net() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let fill = publish(&state, false, "0", "0.001", true);
        push_fill(&ctx, &state, fill).await;
        assert_direct_open(&ctx, Decimal::new(1, 3), 1);
        let id = ctx.resolve_instrument("BTC").unwrap().id();
        let report = ctx
            .nuke_manager()
            .execute_nuke(false, false, Some(id))
            .await
            .unwrap();
        assert_eq!(
            report.state,
            NukeTaskState::HaltedForManualReview,
            "{report:?}"
        );
        assert!(
            report
                .failure_reasons
                .iter()
                .any(|r| r.contains("uncovered 0.001"))
        );
        assert!(report.close_attempts.is_empty());
        assert_halted(&ctx, &state).await;
    });
}

#[test]
fn ws_unverified_fills_cannot_open_flat_netting_positions() {
    for case in ["liquidation", "Auto-Deleveraging", "Close Long", "ordinary"] {
        with_market(move |ctx, state| async move {
            let mut row = child(
                42,
                713,
                false,
                get_atomic_clock_realtime().get_time_ms(),
                "0",
            );
            match case {
                "liquidation" => {
                    row["fill"]["liquidation"] = json!({"markPx":"50000","method":"market"})
                }
                "ordinary" => (),
                dir => {
                    row["fill"]["dir"] = json!(dir);
                    row["fill"]["side"] = json!("A");
                    row["fill"]["startPosition"] = json!("0.002");
                }
            }
            if case != "ordinary" {
                state.native_twap.lock().unwrap().slices.push(row.clone());
            }
            push_fill(&ctx, &state, row["fill"].clone()).await;
            let cache = ctx.node.cache.borrow();
            assert!(
                cache
                    .positions_open_refs(None, None, None, None, None)
                    .is_empty(),
                "{case}"
            );
            assert!(
                cache
                    .order(&ClientOrderId::new("713"))
                    .unwrap()
                    .is_reduce_only(),
                "{case}"
            );
        });
    }
}

#[test]
fn startup_first_slice_before_mass_status() {
    startup_slice_overlap(true);
}

#[test]
fn startup_first_slice_during_snapshot() {
    startup_slice_overlap(false);
}

fn startup_slice_overlap(early: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        let t = 1_699_999_999_000;
        let mut row = child(42, 711, false, t + 1, "0");
        row["fill"]["sz"] = json!("0.001");
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (tx, read) = tokio::sync::oneshot::channel();
        let (resume, rx) = tokio::sync::oneshot::channel();
        {
            let mut p = state.native_twap.lock().unwrap();
            p.start = Some(t);
            p.history_offset_ms = Some(10);
            p.rows = Some(vec![(42, "activated")]);
            p.terminate_on_cancel = true;
            p.executed = Some("0.001");
            p.slices = vec![row.clone()];
            if early {
                p.private_ack = Some((entered.clone(), release.clone()));
            }
            p.slice_pause = Some((tx, rx));
        }
        *state.current_qty.lock().unwrap() = Some("0.001");
        let (ctx, mut hosted) = host.spawn_hosted(None);
        let progress = ctx.venue.adapter.as_ref().unwrap().startup_progress();
        let staged = progress.slice_staged.notified();
        let (result, ()) = tokio::join!(
            hosted.wait_until_ready(&ctx, Duration::from_secs(40)),
            async {
                timeout(Duration::from_secs(12), async {
                    if early {
                        entered.notified().await;
                        staged.await;
                        release.notify_one();
                        read.await.unwrap();
                        assert_eq!(
                            ctx.node
                                .cache
                                .borrow()
                                .positions_open_refs(None, None, None, None, None)
                                .len(),
                            1
                        );
                    } else {
                        read.await.unwrap();
                        state.claimed_fill.send_replace(json!([row]));
                        staged.await;
                        assert!(
                            ctx.node
                                .cache
                                .borrow()
                                .positions_open_refs(None, None, None, None, None)
                                .is_empty()
                        );
                    }
                    resume.send(()).unwrap();
                })
                .await
                .unwrap();
            }
        );
        result.unwrap();
        assert_direct_open(&ctx, Decimal::new(1, 3), 1);
        assert_eq!(state.native_twap.lock().unwrap().submits, 0);
        let report = ctx
            .nuke_manager()
            .execute_nuke(true, false, None)
            .await
            .unwrap();
        assert_eq!(report.state, CompletedLatched, "{report:?}");
        ctx.reconcile_account_recovery().await.unwrap();
        reject_both(&ctx, &state).await;
        assert!(state.native_twap.lock().unwrap().exits.is_empty());
        hosted.stop_and_dispose().await.unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn startup_replays_real_twap_opening_without_inheriting_close_authority() {
    for status in ["terminated", "activated"] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            let t = 1_699_999_999_000;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.start = Some(t);
                p.history_offset_ms = Some(10);
                p.rows = Some(vec![(42, status)]);
                p.terminate_on_cancel = true;
                p.executed = Some("0.001");
                let mut slice = child(42, 711, false, t + 1, "0");
                slice["fill"]["sz"] = json!("0.001");
                p.slices = vec![slice];
            }
            *state.current_qty.lock().unwrap() = Some("0.001");
            let (entered, release) = pause_history(&state);
            let (ctx, mut hosted) = host.spawn_hosted(None);
            let (ready, ()) = tokio::join!(
                hosted.wait_until_ready(&ctx, Duration::from_secs(40)),
                async {
                    entered.notified().await;
                    release.notify_one();
                }
            );
            ready.unwrap();
            assert_direct_open(&ctx, Decimal::new(1, 3), 1);
            if status == "activated" {
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(true, false, None)
                    .await
                    .unwrap();
                assert_eq!(report.state, CompletedLatched, "{report:?}");
                ctx.reconcile_account_recovery().await.unwrap();
            }
            reject_both(&ctx, &state).await;
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
            hosted.stop_and_dispose().await.unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn reconnect_missed_active_first_slice_is_real_and_locally_proven() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        reconnect_account(&ctx);
        publish(&state, false, "0", "0.001", true);
        *state.current_qty.lock().unwrap() = Some("0.001");
        let (entered, release) = pause_history(&state);
        let (done, ()) = tokio::join!(ctx.reconcile_account_recovery(), async {
            entered.notified().await;
            release.notify_one();
        });
        done.unwrap();
        assert_direct_open(&ctx, Decimal::new(1, 3), 1);
        force(&ctx, &state, Decimal::new(1, 3)).await;
    });
}

#[test]
fn reconnect_synthetic_opening_requires_complete_local_history() {
    for nuke in [true, false] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            reconnect_account(&ctx);
            let fill = publish(&state, false, "0", "0.002", false);
            if nuke {
                // Forward compatibility matrix: both endpoints return this same row.
                state
                    .native_twap
                    .lock()
                    .unwrap()
                    .historical_fills
                    .push(fill);
            }
            settle(&ctx, &state, "0.002").await;
            assert_eq!(state.native_twap.lock().unwrap().fill_requests.len(), 1);
            if nuke {
                force(&ctx, &state, Decimal::new(2, 3)).await;
            } else {
                close(&ctx, &state, "close -s BTC", Decimal::new(2, 3)).await;
            }
        });
    }
}

async fn reject_both(ctx: &LiveNodeContext, state: &MockLiveState) {
    let result = ctx
        .execute_manual_command(&Command::parse_repl("close -s BTC").unwrap(), None)
        .await;
    let detail = match result {
        Ok(reply) => format!("{:?}", reply.exchange),
        Err(e) => e.to_string(),
    };
    assert!(
        detail.contains("unverified position owner") || detail.contains("opposing positions"),
        "{detail}"
    );
    assert_halted(ctx, state).await;
}

#[derive(Clone, Copy)]
enum Gap {
    Cap,
    Missing,
    WrongParent,
    WrongPrice,
    ConflictingInner,
    ZeroParent,
    ConflictingSourcePrice,
    Summary,
}

#[test]
fn incomplete_or_external_repair_history_restores_ready_without_close_authority() {
    for gap in [
        Gap::Cap,
        Gap::Missing,
        Gap::WrongParent,
        Gap::WrongPrice,
        Gap::ConflictingInner,
        Gap::ZeroParent,
        Gap::ConflictingSourcePrice,
        Gap::Summary,
    ] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let mut fill = publish(&state, false, "0", "0.002", false);
            let t = fill["time"].as_u64().unwrap();
            {
                let mut p = state.native_twap.lock().unwrap();
                match gap {
                    Gap::Cap => {
                        p.historical_fills.push(fill);
                        p.historical_fills
                            .extend((1..10000u64).map(|i| json!({"coin":"ETH","time":t+i/1999})));
                    }
                    Gap::WrongParent => {
                        fill["twapId"] = json!(99);
                        p.historical_fills.push(fill);
                    }
                    Gap::ConflictingInner | Gap::ZeroParent => {
                        let mut slice = p.slices[0].clone();
                        if matches!(gap, Gap::ZeroParent) {
                            slice["twapId"] = json!(0);
                        } else {
                            slice["fill"]["twapId"] = json!(99);
                        }
                        p.after_snapshot = Some(vec![slice]);
                    }
                    Gap::ConflictingSourcePrice => {
                        fill["px"] = json!("50001");
                        p.historical_fills.push(fill);
                    }
                    Gap::WrongPrice => {
                        *state.entry_price.lock().unwrap() = "50010";
                    }
                    Gap::Summary => p.slices.clear(),
                    Gap::Missing => p.after_snapshot = Some(vec![]),
                }
            }
            reconnect_account(&ctx);
            settle(&ctx, &state, "0.002").await;
            {
                let p = state.native_twap.lock().unwrap();
                if matches!(gap, Gap::Cap) {
                    assert!(p.fill_requests.len() >= 5);
                }
            }
            // A second account publication cannot claim an old repair.
            settle(&ctx, &state, "0.002").await;
            reject_both(&ctx, &state).await;
        });
    }
}

#[test]
fn slow_host_cannot_hide_a_wash_after_the_last_native_slice() {
    for wash in [false, true] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let mut fill = publish(&state, false, "0", "0.002", false);
            let start = state.native_twap.lock().unwrap().starts[&42];
            let t = start + 60_000;
            *state.clearinghouse_time_ms.lock().unwrap() = Some(t + 3);
            {
                let mut p = state.native_twap.lock().unwrap();
                fill["time"] = json!(t);
                p.slices[0]["fill"] = fill.clone();
                p.history_offset_ms = Some(t + 3 - start);
                if wash {
                    // Same final net and entry price, different owner.
                    p.historical_fills
                        .push(child(91, 712, true, t + 1, "0.002")["fill"].clone());
                    p.historical_fills
                        .push(child(92, 713, false, t + 2, "0")["fill"].clone());
                }
            }
            reconnect_account(&ctx);
            settle(&ctx, &state, "0.002").await;
            assert!(get_atomic_clock_realtime().get_time_ms() < t);
            {
                let p = state.native_twap.lock().unwrap();
                let req = &p.fill_requests[0];
                assert!(req.get("endTime").is_none(), "{req}");
                assert_eq!(req["startTime"], start);
            }
            if wash {
                settle(&ctx, &state, "0.002").await;
                reject_both(&ctx, &state).await;
            } else {
                close(&ctx, &state, "close -s BTC", Decimal::new(2, 3)).await;
            }
        });
    }
}

#[test]
fn fast_host_cannot_hide_a_wash_of_existing_exposure_before_the_slice() {
    for wash in [false, true] {
        with_market(move |ctx, state| async move {
            state.native_twap.lock().unwrap().echo_orders = true;
            let opened = get_atomic_clock_realtime().get_time_ms() - 5_000;
            let oid = state.next_oid.load(Ordering::Relaxed);
            *state.clearinghouse_time_ms.lock().unwrap() = Some(opened + 1);
            signed_limit_at(&ctx, &state, "0", opened).await;
            // Reconcile immediately, without rewriting the venue position after the fill.
            verify_account(&ctx).await;
            place(&ctx, &state, BUY).await;
            let start = {
                let mut p = state.native_twap.lock().unwrap();
                let start = p.starts[&42] - 800;
                p.starts.insert(42, start);
                start
            };
            let mut fill = publish(&state, false, "0.001", "0.002", false);
            let t = start + 400;
            *state.clearinghouse_time_ms.lock().unwrap() = Some(t + 1);
            {
                let mut p = state.native_twap.lock().unwrap();
                fill["time"] = json!(t);
                p.slices[0]["fill"] = fill.clone();
                p.history_offset_ms = Some(401);
                let mut opening = child(0, oid, false, opened, "0")["fill"].clone();
                opening["tid"] = json!(oid);
                opening["sz"] = json!("0.001");
                p.historical_fills.push(opening);
                if wash {
                    for (oid, sell, at, qty) in [
                        (712, true, start + 1, "0.001"),
                        (713, false, start + 2, "0"),
                    ] {
                        let mut external = child(91, oid, sell, at, qty)["fill"].clone();
                        external["sz"] = json!("0.001");
                        p.historical_fills.push(external);
                    }
                }
            }
            assert!(t < get_atomic_clock_realtime().get_time_ms());
            reconnect_account(&ctx);
            settle(&ctx, &state, "0.003").await;
            {
                let p = state.native_twap.lock().unwrap();
                let req = &p.fill_requests[0];
                assert_eq!(req["startTime"], opened);
                assert!(req.get("endTime").is_none(), "{req}");
            }
            if wash {
                reject_both(&ctx, &state).await;
            } else {
                close(&ctx, &state, "close -s BTC", Decimal::new(3, 3)).await;
            }
        });
    }
}

#[test]
fn second_repair_needs_the_previous_exchange_image_for_a_synthetic_opening() {
    for has_time in [true, false] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let opening = publish(&state, false, "0", "0.002", false);
            let watermark = if has_time {
                opening["time"].as_u64().unwrap()
            } else {
                0
            };
            *state.clearinghouse_time_ms.lock().unwrap() = Some(watermark);
            settle(&ctx, &state, "0.002").await;
            state.native_twap.lock().unwrap().rows = Some(vec![]);
            place(&ctx, &state, BUY).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                let t = p.starts[&43] + 1;
                let second = child(43, 712, false, t, "0.002");
                p.rows = Some(vec![(43, "terminated")]);
                p.slices.push(second);
                *state.clearinghouse_time_ms.lock().unwrap() = Some(t + 1);
            }
            reconnect_account(&ctx);
            settle(&ctx, &state, "0.004").await;
            {
                let p = state.native_twap.lock().unwrap();
                if has_time {
                    assert_eq!(p.fill_requests[1]["startTime"], watermark);
                } else {
                    // Neither the synthetic event nor this new image may fill
                    // the missing exchange boundary of the previous exposure.
                    assert_eq!(p.fill_requests.len(), 1);
                }
            }
            if has_time {
                close(&ctx, &state, "close -s BTC", Decimal::new(4, 3)).await;
            } else {
                reject_both(&ctx, &state).await;
            }
        });
    }
}

#[test]
fn claimed_child_closes_by_symbol_batch_and_after_partial_close() {
    for command in ["close -s BTC", "close --all", "close 50% -s BTC"] {
        with_market(move |ctx, state| async move {
            {
                let mut p = state.native_twap.lock().unwrap();
                p.ack = true;
                p.echo_orders = true;
            }
            import_limit(&ctx, &state, false, false).await;
            fill_claimed_after_ack(&ctx, &state, false, false).await;
            let fill = state.claimed_fill.borrow().clone();
            state.native_twap.lock().unwrap().slices = vec![json!({"twapId":42,"fill":fill})];
            settle(&ctx, &state, "0.002").await;
            assert!(state.native_twap.lock().unwrap().fill_requests.is_empty());
            if command.contains("50%") {
                close(&ctx, &state, command, Decimal::new(1, 3)).await;
                settle(&ctx, &state, "0.001").await;
                force(&ctx, &state, Decimal::new(1, 3)).await;
            } else {
                close(&ctx, &state, command, Decimal::new(2, 3)).await;
            }
        });
    }
}

#[test]
fn ordinary_manual_and_native_fills_share_only_a_fully_proven_position() {
    for external in [true, false] {
        with_market(move |ctx, state| async move {
            state.native_twap.lock().unwrap().echo_orders = true;
            if external {
                import_limit(&ctx, &state, false, false).await;
                let fill = child(0, 43, false, get_atomic_clock_realtime().get_time_ms(), "0");
                state.native_twap.lock().unwrap().orders.clear();
                push_fill(&ctx, &state, fill["fill"].clone()).await;
                settle(&ctx, &state, "0.002").await;
            } else {
                signed_limit(&ctx, &state, "0").await;
                verify_account(&ctx).await;
            }
            place(&ctx, &state, BUY).await;
            let fill = publish(
                &state,
                false,
                if external { "0.002" } else { "0.001" },
                "0.002",
                false,
            );
            push_fill(&ctx, &state, fill).await;
            settle(&ctx, &state, if external { "0.004" } else { "0.003" }).await;
            if external {
                reject_both(&ctx, &state).await;
            } else {
                close(&ctx, &state, "close -s BTC", Decimal::new(3, 3)).await;
            }
        });
    }
}

#[test]
fn strategy_and_native_same_side_or_proven_ws_reduction() {
    for sell in [true, false] {
        with_market(move |ctx, state| async move {
            open_owned(&ctx, &state, "0.008").await;
            // A real claimed order produces a manual-desk position event.
            let time = get_atomic_clock_realtime().get_time_ms();
            state.native_twap.lock().unwrap().orders.push(json!({
                "coin":"BTC","side":if sell {"A"} else {"B"},"limitPx":"50000","sz":"0.002",
                "origSz":"0.002","timestamp":time,"oid":711,"orderType":"Limit","tif":"Gtc","reduceOnly":false
            }));
            settle(&ctx, &state, "0.008").await;
            place(&ctx, &state, if sell { SELL } else { BUY }).await;
            state.native_twap.lock().unwrap().orders.clear();
            let fill = publish(&state, sell, "0.008", "0.002", false);
            push_fill(&ctx, &state, fill).await;
            settle(&ctx, &state, if sell { "0.006" } else { "0.010" }).await;
            assert!(state.native_twap.lock().unwrap().fill_requests.is_empty());
            if sell {
                force(&ctx, &state, Decimal::new(6, 3)).await;
            } else {
                let result = ctx
                    .execute_manual_command(&Command::parse_repl("close --all").unwrap(), None)
                    .await
                    .unwrap();
                let mut exits = state.native_twap.lock().unwrap().exits.clone();
                exits.sort();
                assert_eq!(
                    exits,
                    [Decimal::new(2, 3), Decimal::new(8, 3)],
                    "{:?}",
                    result.exchange
                );
            }
        });
    }
}

#[test]
fn lost_ack_recovered_once_before_terminal_force() {
    with_market(|ctx, state| async move {
        let err = ctx
            .execute_manual_command(&Command::parse_repl(BUY).unwrap(), None)
            .await
            .unwrap_err();
        assert_eq!(err.code, "twap_order_outcome_unknown");
        recover_when_stable(&ctx).await.unwrap();
        assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
        publish(&state, false, "0", "0.002", false);
        settle(&ctx, &state, "0.002").await;
        force(&ctx, &state, Decimal::new(2, 3)).await;
    });
}

#[test]
fn restart_position_cannot_be_closed_by_a_new_session() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.002"), false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _quotes = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            let t = get_atomic_clock_realtime().get_time_ms() - 1000;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.start = Some(t);
                p.starts.insert(42, t);
            }
            publish(&state, false, "0", "0.002", false);
            settle(&ctx, &state, "0.002").await;
            reject_both(&ctx, &state).await;
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn claimed_rest_child_survives_native_trade_id_fifo_eviction() {
    with_market(|ctx, state| async move {
        // WS handoff pins delivered identities independently of the FIFO.
        // REST reconciliation deliberately exercises an unpinned identity.
        import_limit(&ctx, &state, false, false).await;
        place(&ctx, &state, BUY).await;
        let t = get_atomic_clock_realtime().get_time_ms();
        let mut slice = child(42, 43, false, t, "0");
        slice["fill"]["px"] = json!("49000");
        {
            let mut p = state.native_twap.lock().unwrap();
            p.orders.clear();
            p.historical_fills.push(slice["fill"].clone());
            p.slices.push(slice);
            p.rows = Some(vec![(42, "terminated")]);
            p.executed = Some("0.002");
        }
        *state.entry_price.lock().unwrap() = "49000";
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let reports = handle
            .http_client
            .request_fill_reports_by_time(&handle.account_address, None, t, Some(t))
            .await
            .unwrap();
        assert_eq!(reports.len(), 1);
        ctx.node
            .exec_engine
            .borrow_mut()
            .reconcile_fill_report(&reports[0]);
        settle(&ctx, &state, "0.002").await;
        let event = {
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&ClientOrderId::from(CLAIMED)).unwrap();
            let OrderEventAny::Filled(e) = order.last_event() else {
                panic!()
            };
            e.clone()
        };
        assert!(handle.native_fill_boundary(&event).is_some());
        let rows = (1..=10001u64)
            .map(|i| child(91, 10000 + i, false, t + i, "0")["fill"].clone())
            .collect();
        state.native_twap.lock().unwrap().historical_fills = rows;
        let reports = handle
            .http_client
            .request_fill_reports_by_time(
                &handle.account_address,
                Some(event.instrument_id),
                t + 1,
                Some(t + 10001),
            )
            .await
            .unwrap();
        assert_eq!(reports.len(), 10001);
        assert!(handle.native_fill_boundary(&event).is_none());
        state.native_twap.lock().unwrap().historical_fills.clear();
        settle(&ctx, &state, "0.002").await;
        force(&ctx, &state, Decimal::new(2, 3)).await;
    });
}

#[test]
fn native_open_then_reduce_on_the_same_manual_pid() {
    with_market(|ctx, state| async move {
        state.native_twap.lock().unwrap().history_field = Some(("sz", json!("0.004")));
        place(&ctx, &state, "twap buy 0.004 --minutes 5 -s BTC").await;
        publish(&state, false, "0", "0.004", false);
        settle(&ctx, &state, "0.004").await;
        {
            let mut p = state.native_twap.lock().unwrap();
            p.rows = Some(vec![]);
            p.reduction = true;
        }
        ctx.execute_manual_command(
            &Command::parse_repl("twap sell 0.004 --minutes 5 --reduce-only -s BTC").unwrap(),
            None,
        )
        .await
        .unwrap();
        let sale = {
            let mut p = state.native_twap.lock().unwrap();
            p.rows = Some(vec![(43, "terminated")]);
            p.executed = Some("0.001");
            let mut sale = child(43, 712, true, p.starts[&43] + 2, "0.004");
            sale["fill"]["sz"] = json!("0.001");
            p.slices.push(sale.clone());
            sale["fill"].clone()
        };
        push_fill(&ctx, &state, sale).await;
        settle(&ctx, &state, "0.003").await;
        force(&ctx, &state, Decimal::new(3, 3)).await;
    });
}

#[test]
fn force_during_reconciliation_cancels_without_sending_an_exit() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        publish(&state, false, "0", "0.001", true);
        settle(&ctx, &state, "0.001").await;
        ctx.risk_gate().set_reconcile_blocking(true);
        assert_halted(&ctx, &state).await;
        assert_eq!(state.native_twap.lock().unwrap().cancels, 1);
    });
}

#[test]
fn summary_only_reduction_cannot_authorize_a_strategy_offset() {
    with_market(|ctx, state| async move {
        open_owned(&ctx, &state, "0.008").await;
        place(&ctx, &state, SELL).await;
        {
            let mut p = state.native_twap.lock().unwrap();
            p.rows = Some(vec![(42, "activated")]);
            p.executed = Some("0.002");
        }
        settle(&ctx, &state, "0.006").await;
        assert!(state.native_twap.lock().unwrap().slices.is_empty());
        state.native_twap.lock().unwrap().terminate_on_cancel = true;
        reject_both(&ctx, &state).await;
    });
}

// Suite 1. The late wash is invisible to the ordinary endpoint and to
// the parent read. Only the post-clearinghouse slice response exposes it.
#[test]
fn attack_2c_slow_clock_and_truncated_slice_history_refuse_close() {
    for truncate in [false, true] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            publish(&state, false, "0", "0.002", false);
            {
                let mut p = state.native_twap.lock().unwrap();
                let t = p.starts[&42] + 60_000;
                *state.clearinghouse_time_ms.lock().unwrap() = Some(t + 3);
                p.history_offset_ms = Some(60_003);
                p.slices[0]["fill"]["time"] = json!(t);
                let mut late = p.slices.clone();
                if truncate {
                    for oid in 1..2000 {
                        let mut other = child(91, 10000 + oid, false, t + 1, "0");
                        other["fill"]["coin"] = json!("ETH");
                        late.push(other);
                    }
                } else {
                    late.push(child(91, 712, true, t + 1, "0.002"));
                    late.push(child(92, 713, false, t + 2, "0"));
                }
                p.after_snapshot = Some(late);
            }
            reconnect_account(&ctx);
            settle(&ctx, &state, "0.002").await;
            assert!(
                state
                    .native_twap
                    .lock()
                    .unwrap()
                    .historical_fills
                    .is_empty()
            );
            reject_both(&ctx, &state).await;
        });
    }
}

#[test]
fn full_slice_page_must_extend_before_the_inclusive_repair_start() {
    for earlier_ms in [0, 1] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            publish(&state, false, "0", "0.002", false);
            let start = {
                let mut p = state.native_twap.lock().unwrap();
                let start = p.starts[&42];
                let mut page = p.slices.clone();
                // Only the post-snapshot response is full. A different
                // market sets the account-wide retention boundary.
                for oid in 1..2000 {
                    let mut other = child(91, 10000 + oid, false, start - earlier_ms, "0");
                    other["fill"]["coin"] = json!("ETH");
                    page.push(other);
                }
                assert_eq!(page.len(), 2000);
                p.after_snapshot = Some(page);
                start
            };
            reconnect_account(&ctx);
            settle(&ctx, &state, "0.002").await;
            assert_eq!(
                state.native_twap.lock().unwrap().fill_requests[0]["startTime"],
                start
            );
            if earlier_ms == 0 {
                reject_both(&ctx, &state).await;
            } else {
                close(&ctx, &state, "close -s BTC", Decimal::new(2, 3)).await;
            }
        });
    }
}

// Suite 2. Delay the HTTP snapshot after it has sampled positions, then
// deliver four independent private valuations while the cache is still flat.
#[test]
fn exact_b_mark_drift_converges_in_one_read() {
    for unified in [false, true] {
        with_market_mode(unified, move |ctx, state| async move {
            let spots = state.spot_reads.load(Ordering::Acquire);
            place(&ctx, &state, BUY).await;
            publish(&state, false, "0", "0.002", false);
            *state.current_qty.lock().unwrap() = Some("0.002");
            let reads = state.native_twap.lock().unwrap().account_reads;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            during_account_read(&ctx, &state, async {
            for tick in 1..=4 {
                let mut frame = state.clearinghouse(Some("0.002"));
                frame["crossMarginSummary"]["accountValue"] = json!(format!("100000.0{tick}"));
                let pos = &mut frame["assetPositions"][0]["position"];
                pos["unrealizedPnl"] = json!(format!("0.0{tick}"));
                pos["positionValue"] = json!(format!("100.0{tick}"));
                pos["liquidationPx"] = json!(format!("{}", 40000 + tick));
                if unified {
                    state.mark_cents.store(tick, Ordering::Release);
                    let perp = json!({"channel":"clearinghouseState", "data":{"dex":"","clearinghouseState":frame}});
                    let spot = json!({"channel":"spotState", "data":{"spotState":MockLiveState::spot(&format!("100000.0{tick}"))}});
                    state.settlement.send_replace(if tick % 2 == 1 { json!([perp,spot]) } else { json!([spot,perp]) });
                } else {
                    state.settlement.send_replace(frame);
                }
                timeout(Duration::from_secs(3), async {
                    loop {
                        let updated = handle.gates.ledger_updated.notified();
                        if handle.gates.latest_equity_usdc() == Some(Decimal::new(10000000 + tick as i64, 2)) {
                            break;
                        }
                        updated.await;
                    }
                }).await.unwrap();
            }
            assert_eq!(
                handle.gates.latest_equity_usdc(),
                Some(Decimal::new(10000004, 2))
            );
        })
        .await
        .unwrap();
            assert_eq!(
                handle.gates.latest_equity_usdc(),
                Some(Decimal::new(10000004, 2))
            );
            assert_eq!(state.native_twap.lock().unwrap().account_reads, reads + 1);
            assert_eq!(
                state.spot_reads.load(Ordering::Acquire) - spots,
                if unified { 3 } else { 0 }
            );
            assert!(!ctx.risk_gate().reconcile_blocking());
            close(&ctx, &state, "close -s BTC", Decimal::new(2, 3)).await;
        });
    }
}

#[test]
fn unified_deposits_funding_and_token_transfers_block_verification() {
    for change in ["deposit", "funding", "token"] {
        with_market_mode(true, move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            publish(&state, false, "0", "0.002", false);
            settle(&ctx, &state, "0.002").await;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            let wait_for_image = |previous| async move {
                timeout(Duration::from_secs(3), async {
                    loop {
                        let updated = gates.ledger_updated.notified();
                        if gates
                            .private_ledger_stamp()
                            .is_some_and(|now| Some(now) != previous)
                        {
                            break;
                        }
                        updated.await;
                    }
                })
                .await
                .unwrap();
            };
            let before = handle.gates.private_ledger_stamp();
            // Seed a non-flat private image before sending a spot-only update.
            state
                .settlement
                .send_replace(state.clearinghouse(Some("0.002")));
            wait_for_image(before).await;
            let error = during_account_read(&ctx, &state, async {
                let stamp=handle.gates.private_ledger_stamp();
                let mut spot = MockLiveState::spot(match change {
                    "deposit" => "100001",
                    "funding" => "99999.999999",
                    _ => "100000",
                });
                if change == "token" {
                    spot["balances"].as_array_mut().unwrap().push(json!({"coin":"ETH","total":"1","hold":"0","entryNtl":"0"}));
                }
                let mut frames = vec![json!({"channel":"spotState","data":{"spotState":spot}})];
                if change == "funding" {
                    let mut perp = state.clearinghouse(Some("0.002"));
                    perp["crossMarginSummary"]["totalRawUsd"] = json!("99999.999999");
                    frames.push(json!({"channel":"clearinghouseState","data":{"dex":"","clearinghouseState":perp}}));
                }
                state.settlement.send_replace(Value::Array(frames));
                wait_for_image(stamp).await;
            }).await.unwrap_err();
            assert!(
                error.contains("Account ledger changed during snapshot"),
                "{change}: {error}"
            );
            assert!(ctx.risk_gate().reconcile_blocking());
        });
    }
}

#[test]
fn paired_http_read_rejects_changed_position_terms() {
    with_market_mode(true, |ctx, state| async move {
        place(&ctx, &state, BUY).await;
        publish(&state, false, "0", "0.002", false);
        *state.current_qty.lock().unwrap() = Some("0.002");
        let error = during_account_read(&ctx, &state, async {
            *state.entry_price.lock().unwrap() = "50001";
        })
        .await
        .unwrap_err();
        assert!(error.contains("Default positions changed"), "{error}");
        assert!(ctx.risk_gate().reconcile_blocking());
    });
}

#[test]
fn paired_queries_during_reconnect_preserve_uncommitted_first_slice() {
    with_market_mode(true, |ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let fill = publish(&state, false, "0", "0.001", true);
        push_fill(&ctx, &state, fill).await;
        assert_direct_open(&ctx, Decimal::new(1, 3), 1);
        *state.current_qty.lock().unwrap() = Some("0.001");
        reconnect_account(&ctx);
        let reads = state.native_twap.lock().unwrap().account_reads;
        during_account_read(&ctx, &state, async {
            let query = Command::parse_repl("query twap 42 -s BTC").unwrap();
            let counts = || {
                let plans = state.native_twap.lock().unwrap();
                (plans.history_reads, plans.slice_reads)
            };
            let baseline = counts();
            for _ in 0..7 {
                let (left, right) = tokio::join!(
                    Box::pin(ctx.execute_manual_command(&query, None)),
                    Box::pin(ctx.execute_manual_command(&query, None))
                );
                for reply in [left, right] {
                    let Some(ExchangeResult::TwapHistory(rows)) = reply.unwrap().exchange else {
                        panic!("missing parent")
                    };
                    assert_eq!(rows[0].executed_size, Decimal::new(1, 3));
                }
            }
            assert_eq!(counts(), baseline);
        })
        .await
        .unwrap();
        assert_eq!(state.native_twap.lock().unwrap().account_reads, reads + 1);
        assert!(!ctx.risk_gate().reconcile_blocking());
    });
}

#[test]
fn resume_polls_after_force_wait_for_one_fresh_account_image() {
    with_market_mode(true, |ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let fill = publish(&state, false, "0", "0.001", true);
        push_fill(&ctx, &state, fill).await;
        *state.current_qty.lock().unwrap() = Some("0.001");
        force(&ctx, &state, Decimal::new(1, 3)).await;

        // A flat nuke receipt cannot vouch for a new private generation.
        reconnect_account(&ctx);
        state.dex.builders.store(298, Ordering::Release);
        let seq = ctx.risk_gate().reconcile_dirty_seq();
        for _ in 0..7 {
            let err = ctx
                .execute_manual_command(&Command::Resume, None)
                .await
                .unwrap_err();
            assert_eq!(err.code, "reconciliation_required");
            assert_eq!(ctx.risk_gate().reconcile_dirty_seq(), seq);
            assert_eq!(state.dex.rounds.load(Ordering::Acquire), 0);
        }
        ctx.reconcile_account_recovery().await.unwrap();
        ctx.execute_manual_command(&Command::Resume, None)
            .await
            .unwrap();
        assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
        assert_eq!(state.dex.messages.load(Ordering::Acquire), 299);
        assert_eq!(state.native_twap.lock().unwrap().exits.len(), 1);
    });
}

#[test]
fn concurrent_polls_after_ready_do_not_reopen_a_verified_child_on_lagging_history() {
    with_market_mode(true, |ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let fill = publish(&state, false, "0", "0.001", true);
        push_fill(&ctx, &state, fill).await;
        // The activation still reports zero. Only the real child supplies
        // execution progress, both before and after the recovery commit.
        state.native_twap.lock().unwrap().executed = Some("0");
        *state.current_qty.lock().unwrap() = Some("0.001");
        reconnect_account(&ctx);
        recover_when_stable(&ctx).await.unwrap();
        let reads = state.native_twap.lock().unwrap().account_reads;
        let seq = ctx.risk_gate().reconcile_dirty_seq();
        let query = Command::parse_repl("query twap 42 -s BTC").unwrap();
        for _ in 0..7 {
            let (left, right) = tokio::join!(
                ctx.execute_manual_command(&query, None),
                ctx.execute_manual_command(&query, None)
            );
            for reply in [left, right] {
                let Some(ExchangeResult::TwapHistory(rows)) = reply.unwrap().exchange else {
                    panic!("missing parent")
                };
                assert_eq!(rows[0].executed_size, Decimal::new(1, 3));
            }
            assert_eq!(ctx.risk_gate().reconcile_dirty_seq(), seq);
            assert!(!ctx.risk_gate().reconcile_blocking());
        }
        assert_eq!(state.native_twap.lock().unwrap().account_reads, reads);

        // Continue through cancellation and normal close with the quote
        // stream still silent on the new connection. Closing must verify
        // a fresh scoped REST image without a second global barrier.
        state.native_twap.lock().unwrap().executed = Some("0.001");
        state.dex.builders.store(298, Ordering::Release);
        ctx.execute_manual_command(&Command::parse_repl("twap cancel 42 -s BTC").unwrap(), None)
            .await
            .unwrap();
        timeout(Duration::from_secs(6), async {
            ctx.wait_for_reconciliation().await;
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::Ready
            );
        })
        .await
        .unwrap();
        assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
        let gate = ctx.venue.market_gate.as_ref().unwrap();
        gate.close();

        let quote = ctx
            .execute_manual_command(&Command::parse_repl("query quote -s BTC").unwrap(), None)
            .await
            .unwrap()
            .quote
            .unwrap();
        assert_eq!(quote.ask_price, Decimal::from(50_000));
        gate.open(gate.state().generation);
        state.dex.requests.lock().unwrap().clear();
        close(&ctx, &state, "close -s BTC", Decimal::new(1, 3)).await;
        assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
        assert_eq!(state.dex.messages.load(Ordering::Acquire), 299);
        let requests = state.dex.requests.lock().unwrap();
        for kind in ["frontendOpenOrders", "clearinghouseState"] {
            assert!(requests.iter().any(|(k, d)| k == kind && d.is_empty()));
        }
        assert!(
            requests
                .iter()
                .all(|(k, _)| !matches!(k.as_str(), "perpDexs" | "userAbstraction"))
        );
    });
}

#[test]
fn unchanged_query_during_account_collection_preserves_the_read() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        publish(&state, false, "0", "0.002", false);
        settle(&ctx, &state, "0.002").await;
        let reads = state.native_twap.lock().unwrap().account_reads;
        let (parsed, waiting) = tokio::sync::oneshot::channel();
        let (finish, resume) = tokio::sync::oneshot::channel();
        let (started, begin) = tokio::sync::oneshot::channel();
        timeout(Duration::from_secs(5), async {
            tokio::join!(
                async {
                    during_account_read(&ctx, &state, async {
                        state.native_twap.lock().unwrap().slice_pause = Some((parsed, resume));
                        started.send(()).unwrap();
                        waiting.await.unwrap();
                    })
                    .await
                    .unwrap();
                    finish.send(()).unwrap();
                },
                async {
                    begin.await.unwrap();
                    let cmd = Command::parse_repl("query twap 42").unwrap();
                    ctx.execute_manual_command(&cmd, None).await.unwrap();
                }
            )
        })
        .await
        .unwrap();
        assert_eq!(state.native_twap.lock().unwrap().account_reads, reads + 1);
        assert!(!ctx.risk_gate().reconcile_blocking());
    });
}

#[test]
fn cash_conflict_retries_only_the_same_socket_repair() {
    for reconnect in [false, true] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            publish(&state, false, "0", "0.002", false);
            *state.current_qty.lock().unwrap() = Some("0.002");
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let error = during_account_read(&ctx, &state, async {
                let mut frame = state.clearinghouse(Some("0.002"));
                for key in ["totalRawUsd", "accountValue"] {
                    frame["crossMarginSummary"][key] = json!("99999");
                }
                state.settlement.send_replace(frame);
                timeout(Duration::from_secs(2), async {
                    loop {
                        let updated = handle.gates.ledger_updated.notified();
                        if handle.gates.latest_equity_usdc() == Some(99999.into()) {
                            break;
                        }
                        updated.await;
                    }
                })
                .await
                .unwrap();
            })
            .await
            .unwrap_err();
            assert!(
                error.contains("Account ledger changed during snapshot"),
                "{error}"
            );
            assert!(ctx.risk_gate().reconcile_blocking());
            if reconnect {
                reconnect_account(&ctx);
            } else {
                state
                    .settlement
                    .send_replace(state.clearinghouse(Some("0.002")));
                timeout(Duration::from_secs(2), async {
                    loop {
                        let updated = handle.gates.ledger_updated.notified();
                        if handle.gates.latest_equity_usdc() == Some(100000.into()) {
                            break;
                        }
                        updated.await;
                    }
                })
                .await
                .unwrap();
            }
            settle(&ctx, &state, "0.002").await;
            if reconnect {
                reject_both(&ctx, &state).await;
            } else {
                close(&ctx, &state, "close -s BTC", Decimal::new(2, 3)).await;
            }
        });
    }
}

// Suite 3. Hold the next read as well so even a brief false Ready is visible.
#[test]
fn isolated_b_cancel_during_recovery_waits_for_the_new_generation() {
    use velo_command::protocol::RecoveryState;
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let fill = publish(&state, false, "0", "0.001", true);
        push_fill(&ctx, &state, fill).await;
        settle(&ctx, &state, "0.001").await;
        let (started, entered) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        let old = during_account_read(&ctx, &state, async {
            let seq = ctx.risk_gate().reconcile_dirty_seq();
            ctx.execute_manual_command(
                &Command::parse_repl("twap cancel 42 -s BTC").unwrap(),
                None,
            )
            .await
            .unwrap();
            assert!(ctx.risk_gate().reconcile_dirty_seq() > seq);
            state.native_twap.lock().unwrap().pause = Some((started, wait));
        })
        .await;
        assert!(old.is_err());
        assert!(ctx.risk_gate().reconcile_blocking());
        timeout(Duration::from_secs(4), entered)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            ctx.recovery_status().state,
            RecoveryState::WaitingForReconciliation
        ));
        resume.send(()).unwrap();
        timeout(Duration::from_secs(4), async {
            ctx.wait_for_reconciliation().await;
            assert_eq!(ctx.recovery_status().state, RecoveryState::Ready);
        })
        .await
        .unwrap();
        close(&ctx, &state, "close -s BTC", Decimal::new(1, 3)).await;
    });
}

#[test]
fn recovery_queued_after_cancel_cannot_share_the_pre_cancel_read() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let reads = state.native_twap.lock().unwrap().account_reads;
        let mut next = Box::pin(ctx.reconcile_account_recovery());
        let old = during_account_read(&ctx, &state, async {
            ctx.execute_manual_command(
                &Command::parse_repl("twap cancel 42 -s BTC").unwrap(),
                None,
            )
            .await
            .unwrap();
            assert!(futures_util::poll!(&mut next).is_pending());
            assert!(ctx.require_current_account().is_err());
            assert_eq!(ctx.risk_gate().status().open_orders_count, 1);
            // Even an unfilled opening needs terminal proof. Only the
            // queued reader can see this event, never the pre-ACK image.
            state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
        })
        .await;
        assert!(old.is_err());
        assert!(ctx.risk_gate().reconcile_blocking());
        next.await.unwrap();
        assert_eq!(ctx.risk_gate().status().open_orders_count, 0);
        assert_eq!(state.native_twap.lock().unwrap().account_reads, reads + 2);
        assert!(!ctx.risk_gate().reconcile_blocking());
    });
}

fn pause_history(state: &MockLiveState) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
    let pair = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    state.native_twap.lock().unwrap().history_barrier = Some(pair.clone());
    pair
}

async fn first_slice(ctx: &LiveNodeContext, state: &MockLiveState) {
    place(ctx, state, BUY).await;
    let fill = publish(state, false, "0", "0.001", true);
    push_fill(ctx, state, fill).await;
    *state.current_qty.lock().unwrap() = Some("0.001");
}

fn cancel_with_lagging_history(before_ack: bool, zero_summary: bool) {
    with_market_mode(true, move |ctx, state| async move {
        if zero_summary {
            place(&ctx, &state, BUY).await;
        } else {
            first_slice(&ctx, &state).await;
            verify_account(&ctx).await;
        }
        ctx.require_current_account().unwrap();
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let (fill_seen, _events) = order_changes();
        if zero_summary {
            publish(&state, false, "0", "0.001", true);
            state.native_twap.lock().unwrap().executed = Some("0");
            *state.current_qty.lock().unwrap() = Some("0.001");
        }
        let mut rows = history(&state, &json!(handle.account_address));
        rows[0]["status"]["status"] = json!("terminated");
        let frame = json!({"channel":"user","data":{"twapHistory":rows}});
        let (entered, release) = pause_history(&state);
        let (slice_tx, slice_rx) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        let slices = {
            let mut p = state.native_twap.lock().unwrap();
            p.terminate_on_cancel = false;
            p.post_cancel_pause = Some((slice_tx, wait));
            if zero_summary {
                // Immediate cancel: the terminal precedes the private child
                // and the first REST image still omits the whole parent.
                let child = json!({"channel":"user","data":{"twapSliceFills":p.slices}});
                p.rows = Some(vec![]);
                p.cancel_frame = Some((vec![frame.clone(), child], fill_seen));
            } else if before_ack {
                p.cancel_frame = Some((
                    vec![frame.clone()],
                    handle.gates.twap_cancel_activity.clone(),
                ));
            }
            p.slice_reads
        };
        state.dex.builders.store(298, Ordering::Release);
        let cmd = Command::parse_repl("twap cancel 42 -s BTC").unwrap();
        ctx.execute_manual_command(&cmd, None).await.unwrap();
        tokio::time::pause();
        let now = tokio::time::Instant::now();
        without_clock_advance(
            async {
                let (result, ()) = tokio::join!(ctx.reconcile_account_recovery(), async {
                    entered.notified().await;
                    if !before_ack {
                        state.settlement.send_replace(json!([frame]));
                        handle.gates.twap_cancel_activity.notified().await;
                    }
                    // Both orders leave the REST activation unchanged.
                    release.notify_one();
                    slice_rx.await.unwrap();
                    assert_eq!(state.dex.rounds.load(Ordering::Acquire), 0);
                    assert!(ctx.require_current_account().is_err());
                    assert_eq!(ctx.risk_gate().status().open_orders_count, 1);
                    resume.send(()).unwrap();
                });
                result.unwrap();
                ctx.require_current_account().unwrap();
            },
            "private terminal did not settle the cancel",
        )
        .await;
        assert_eq!(tokio::time::Instant::now(), now);
        tokio::time::resume();
        assert_eq!(state.native_twap.lock().unwrap().slice_reads, slices + 1);
        assert_eq!(ctx.risk_gate().status().open_orders_count, 0);
        assert_direct_open(&ctx, Decimal::new(1, 3), 1);
        let seq = ctx.risk_gate().reconcile_dirty_seq();
        if zero_summary {
            state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
        }
        query_account_twaps(&ctx).await;
        assert_eq!(ctx.risk_gate().reconcile_dirty_seq(), seq);
        ctx.require_current_account().unwrap();
        assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
        close(&ctx, &state, "close -s BTC", Decimal::new(1, 3)).await;
        assert_eq!(state.native_twap.lock().unwrap().cancels, 1);
    });
}

#[test]
fn cancel_conflicting_private_identity_keeps_the_hold_and_blocks_ready() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let mut rows = history(&state, &json!(handle.account_address));
        rows[0]["status"]["status"] = json!("terminated");
        rows[0]["state"]["coin"] = json!("ETH");
        let frame = json!({"channel":"user","data":{"twapHistory":rows}});
        state.native_twap.lock().unwrap().cancel_frame =
            Some((vec![frame], handle.gates.twap_cancel_activity.clone()));
        let reads = state.native_twap.lock().unwrap().account_reads;
        let cmd = Command::parse_repl("twap cancel 42 -s BTC").unwrap();
        ctx.execute_manual_command(&cmd, None).await.unwrap();
        let err = ctx.reconcile_account_recovery().await.unwrap_err();
        assert!(
            err.contains("Conflicting TWAP cancellation evidence"),
            "{err}"
        );
        assert!(ctx.require_current_account().is_err());
        assert_eq!(ctx.risk_gate().status().open_orders_count, 1);
        let p = state.native_twap.lock().unwrap();
        assert_eq!(p.account_reads, reads);
        assert_eq!(p.cancels, 1);
    });
}

#[test]
fn cancel_private_terminal_before_ack_survives_consumed_hint_and_stale_rest() {
    cancel_with_lagging_history(true, false);
}

#[test]
fn cancel_private_terminal_after_ack_during_stale_rest() {
    cancel_with_lagging_history(false, false);
}

#[test]
fn cancel_zero_summary_keeps_the_real_child_exactly_once() {
    cancel_with_lagging_history(true, true);
}

#[test]
fn cancel_joins_terminal_after_stale_activation_before_one_account_round() {
    with_market_mode(true, |ctx, state| async move {
        first_slice(&ctx, &state).await;
        settle(&ctx, &state, "0.001").await;
        state.dex.builders.store(298, Ordering::Release);
        state.native_twap.lock().unwrap().terminate_on_cancel = false;
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let (entered, release) = pause_history(&state);
        let cmd = Command::parse_repl("twap cancel 42 -s BTC").unwrap();
        ctx.execute_manual_command(&cmd, None).await.unwrap();
        let (result, ()) = tokio::join!(ctx.reconcile_account_recovery(), async {
            entered.notified().await;
            assert_eq!(state.dex.rounds.load(Ordering::Acquire), 0);
            assert!(ctx.require_current_account().is_err());
            state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
            handle.gates.twap_activity.notify_one();
            handle.gates.twap_cancel_activity.notify_one();
            release.notify_one();
        });
        result.unwrap();
        ctx.require_current_account().unwrap();
        let seq = ctx.risk_gate().reconcile_dirty_seq();
        let (entered, release) = pause_history(&state);
        handle.gates.twap_activity.notify_one();
        entered.notified().await;
        release.notify_one();
        query_account_twaps(&ctx).await;
        assert_eq!(ctx.risk_gate().reconcile_dirty_seq(), seq);
        ctx.require_current_account().unwrap();
        assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
        close(&ctx, &state, "close -s BTC", Decimal::new(1, 3)).await;
    });
}

#[test]
fn ordinary_nuke_joins_inflight_recovery_then_force_without_wait() {
    with_market(|ctx, state| async move {
        first_slice(&ctx, &state).await;
        let manager = ctx.nuke_manager();
        let (started, entered) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        state.native_twap.lock().unwrap().pause = Some((started, wait));
        let (old, report) = tokio::join!(ctx.reconcile_account_recovery(), async {
            entered.await.unwrap();
            let (seen, release) = pause_history(&state);
            let (report, ()) = tokio::join!(manager.execute_nuke(true, false, None), async {
                seen.notified().await;
                assert!(ctx.require_current_account().is_err());
                resume.send(()).unwrap();
                release.notify_one();
            });
            report.unwrap()
        });
        assert!(old.is_err());
        assert_eq!(report.state, CompletedLatched, "{report:?}");
        assert_eq!(
            report.position_verification,
            velo_command::protocol::NukePositionVerification::NotApplicable
        );
        assert!(report.close_attempts.is_empty());
        assert_eq!(state.native_twap.lock().unwrap().cancels, 1);
        force(&ctx, &state, Decimal::new(1, 3)).await;
        ctx.execute_manual_command(&Command::Resume, None)
            .await
            .unwrap();
    });
}

#[test]
fn nuke_ordinary_retires_verified_terminal_local_twap_before_ready() {
    for seconds in [0, 6, 60] {
        with_market(move |ctx, state| async move {
            first_slice(&ctx, &state).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let report = ctx
                .nuke_manager()
                .execute_nuke(false, false, Some(id))
                .await
                .unwrap();
            assert_eq!(report.state, CompletedLatched, "{report:?}");
            assert_eq!(ctx.risk_gate().status().open_orders_count, 0);
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::Ready
            );
            let reads = state.native_twap.lock().unwrap().history_reads;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(seconds)).await;
            tokio::time::resume();
            assert_eq!(state.native_twap.lock().unwrap().history_reads, reads);
            force(&ctx, &state, Decimal::new(1, 3)).await;
        });
    }
}

#[test]
fn concurrent_query_twaps_coalesce_singleflight_http() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let counts = || {
            let p = state.native_twap.lock().unwrap();
            (p.history_reads, p.slice_reads)
        };
        let (history, slices) = counts();
        let (entered, release) = pause_history(&state);
        let cmd = Command::parse_repl("query twap 42").unwrap();
        let query = || {
            Box::pin(async {
                format!(
                    "{:?}",
                    ctx.execute_manual_command(&cmd, None).await.unwrap()
                )
            })
        };
        let (a, b, c, d, e, f, g, h, i, j, ()) = tokio::join!(
            query(),
            query(),
            query(),
            query(),
            query(),
            query(),
            query(),
            query(),
            query(),
            query(),
            async {
                entered.notified().await;
                release.notify_one();
            }
        );
        assert!(a.contains("42"));
        for answer in [b, c, d, e, f, g, h, i, j] {
            assert_eq!(answer, a);
        }
        assert_eq!(counts(), (history + 1, slices + 1));
    });
}

#[test]
fn concurrent_query_twap_cannot_abort_nuke_emergency_verification() {
    with_market(|ctx, state| async move {
        first_slice(&ctx, &state).await;
        let id = ctx.resolve_instrument("BTC").unwrap().id();
        let report = ctx
            .nuke_manager()
            .execute_nuke(false, false, Some(id))
            .await
            .unwrap();
        assert_eq!(report.state, CompletedLatched, "{report:?}");
        let (entered, release) = pause_history(&state);
        let cmd = Command::parse_repl("query twap 42").unwrap();
        let (reply, ()) = tokio::join!(ctx.execute_manual_command(&cmd, None), async {
            entered.notified().await;
            force(&ctx, &state, Decimal::new(1, 3)).await;
            release.notify_one();
        });
        reply.unwrap();
    });
}

#[test]
fn stale_background_twap_poll_cannot_interrupt_in_flight_nuke_force() {
    with_market(|ctx, state| async move {
        first_slice(&ctx, &state).await;
        let (entered, release) = pause_history(&state);
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        handle.gates.twap_activity.notify_one();
        timeout(Duration::from_secs(4), entered.notified())
            .await
            .unwrap();
        let (started, proceed) = pause_history(&state);
        tokio::join!(force(&ctx, &state, Decimal::new(1, 3)), async {
            started.notified().await;
            release.notify_one();
            proceed.notify_one();
        });
    });
}

// A blocking channel keeps Tokio from auto-advancing the paused clock
// while real loopback I/O is outstanding. The watchdog can only fail.
async fn without_clock_advance(event: impl Future<Output = ()>, message: &str) {
    let (done, wait) = std::sync::mpsc::channel();
    let watchdog = tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(4)));
    tokio::select! {
        () = event => done.send(()).unwrap(),
        _ = watchdog => panic!("{message}"),
    }
}

#[test]
fn twap_activity_during_nuke_is_latched_not_dropped() {
    with_market(|ctx, state| async move {
        let (entered, release) = pause_history(&state);
        let manager = ctx.nuke_manager();
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let (report, ()) = tokio::join!(manager.execute_nuke(true, false, None), async {
            entered.notified().await;
            handle.gates.twap_activity.notify_one();
            release.notify_one();
        });
        assert_eq!(report.unwrap().state, CompletedLatched);
        let (started, proceed) = pause_history(&state);
        tokio::time::pause();
        let now = tokio::time::Instant::now();
        without_clock_advance(started.notified(), "TWAP hint dropped").await;
        proceed.notify_one();
        assert_eq!(tokio::time::Instant::now(), now);
        assert!(state.native_twap.lock().unwrap().history_barrier.is_none());
        tokio::time::resume();
    });
}

#[test]
fn nuke_aborted_before_snapshot_reports_unverified_positions_and_exact_reason() {
    use velo_command::protocol::NukePositionVerification::Unverified;
    for disconnected in [false, true] {
        with_market(move |ctx, state| async move {
            let manager = ctx.nuke_manager();
            let report = if disconnected {
                let (entered, release) = pause_history(&state);
                tokio::join!(manager.execute_nuke(true, true, None), async {
                    entered.notified().await;
                    ctx.venue
                        .adapter
                        .as_ref()
                        .unwrap()
                        .execution_handle()
                        .unwrap()
                        .gates
                        .mark_disconnected();
                    release.notify_one();
                })
                .0
            } else {
                ctx.risk_gate().set_reconcile_blocking(true);
                manager.execute_nuke(true, true, None).await
            }
            .unwrap();
            assert_eq!(report.position_verification, Unverified, "{report:?}");
            let expected = if disconnected {
                "connection_generation changed"
            } else {
                "reconciliation pending"
            };
            assert!(
                report.failure_reasons.iter().any(|r| r.contains(expected)),
                "{report:?}"
            );
            assert!(report.close_attempts.is_empty());
        });
    }
}

#[test]
fn cold_startup_data_connect_hang_reports_exact_phase_not_reconciliation() {
    for stall in ["outcomeMeta", "allPerpMetas", "ws"] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_host_with_options(
                None,
                false,
                None,
                None,
                false,
                BookFeedMode::Snapshot,
                HyperliquidLiveOptions {
                    include_outcomes: stall == "outcomeMeta",
                    ..Default::default()
                },
            )
            .await;
            let entered = {
                let mut p = state.native_twap.lock().unwrap();
                p.startup_stall = Some(stall);
                p.startup_entered.clone()
            };
            let (ctx, mut hosted) = host.spawn_hosted(None);
            let (result, ()) = tokio::join!(
                hosted.wait_until_ready(&ctx, Duration::from_secs(40)),
                async {
                    timeout(Duration::from_secs(8), entered.notified())
                        .await
                        .unwrap();
                    tokio::time::pause();
                    tokio::time::advance(Duration::from_millis(if stall == "outcomeMeta" {
                        3100
                    } else {
                        6100
                    }))
                    .await;
                    tokio::time::resume();
                }
            );
            assert_eq!(state.native_twap.lock().unwrap().metas, 1);
            if stall == "outcomeMeta" {
                result.unwrap();
            } else {
                let error = format!("{:#}", result.unwrap_err());
                assert!(
                    error.contains(if stall == "ws" {
                        "DataWsConnecting"
                    } else {
                        "DataMetaFetching"
                    }),
                    "{error}"
                );
                assert!(!error.contains("startup reconciliation"), "{error}");
            }
            let _ = hosted.stop_and_dispose().await;
            http.abort();
            ws.abort();
        });
    }
}

fn info_calls(state: &MockLiveState, endpoint: &str) -> usize {
    state
        .dex
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(request, _)| request == endpoint)
        .count()
}

fn assert_startup_directory(state: &MockLiveState) {
    assert_eq!(info_calls(state, "perpDexs"), 1);
    assert_eq!(info_calls(state, "userAbstraction"), 1);
    assert_eq!(info_calls(state, "outcomeMeta"), 0);
    assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
}

#[test]
fn cold_startup_handoffs_perp_dexs_user_abstraction_and_skips_outcome_meta_by_default() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        state.dex.builders.store(298, Ordering::Release);
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(40))
            .await
            .unwrap();
        assert_startup_directory(&state);
        ctx.reconcile_account_recovery().await.unwrap();
        assert_eq!(info_calls(&state, "perpDexs"), 2);
        assert_eq!(info_calls(&state, "userAbstraction"), 2);
        hosted.stop_and_dispose().await.unwrap();
        http.abort();
        ws.abort();
    });
}

const COLD_START_MS: u64 = 1_699_999_999_000;

fn unowned_cold_position(state: &MockLiveState) {
    state.dex.builders.store(298, Ordering::Release);
    state.unified.store(true, Ordering::Release);
    *state.current_qty.lock().unwrap() = Some("0.001");
    let mut p = state.native_twap.lock().unwrap();
    p.start = Some(COLD_START_MS);
    p.history_offset_ms = Some(5);
    p.rows = Some(vec![(42, "terminated")]);
    p.executed = Some("0.001");
    let mut slice = child(42, 711, false, COLD_START_MS + 1, "0");
    slice["fill"]["sz"] = json!("0.001");
    p.slices = vec![slice];
}

#[test]
fn non_empty_cold_start_reuses_twap_evidence_and_startup_snapshot_while_preserving_scenario_c() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        unowned_cold_position(&state);
        // A different, older lifecycle sets the inclusive start of the superset.
        state.native_twap.lock().unwrap().slices.push(child(
            41,
            710,
            false,
            COLD_START_MS - 50,
            "0",
        ));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(40))
            .await
            .unwrap();
        assert_startup_directory(&state);
        for endpoint in ["twapHistory", "userTwapSliceFills", "userFillsByTime"] {
            assert_eq!(info_calls(&state, endpoint), 1, "{endpoint}");
        }
        assert_eq!(info_calls(&state, "spotClearinghouseState"), 3);
        assert_eq!(info_calls(&state, "clearinghouseState"), 3);
        {
            let plans = state.native_twap.lock().unwrap();
            let req = &plans.fill_requests[0];
            assert_eq!(req["startTime"], COLD_START_MS - 50);
            assert!(req["endTime"].is_null());
            assert_eq!(req["aggregateByTime"], false);
        }
        let id = ctx.resolve_instrument("BTC").unwrap().id();
        let _quotes = ctx.subscribe_manual_market(id).unwrap();
        state.btc_tick(50001, true);
        let result = ctx
            .execute_manual_command(&Command::parse_repl("close -s BTC").unwrap(), None)
            .await;
        let detail = match result {
            Ok(reply) => format!("{:?}", reply.exchange),
            Err(e) => e.to_string(),
        };
        assert!(
            detail.contains("unverified position owner or quantity"),
            "{detail}"
        );
        let reply = ctx
            .execute_manual_command(&Command::parse_repl("nuke -s BTC --force").unwrap(), None)
            .await
            .unwrap();
        let Some(ExchangeResult::Nuke(report)) = reply.exchange else {
            panic!("missing nuke report")
        };
        assert_eq!(
            report.state,
            NukeTaskState::HaltedForManualReview,
            "{report:?}"
        );
        assert_eq!(
            report.position_verification,
            velo_command::protocol::NukePositionVerification::VerifiedWithResiduals
        );
        assert!(report.latched && report.close_attempts.is_empty());
        assert!(report.residual_positions[0].unattributed);
        assert!(state.native_twap.lock().unwrap().exits.is_empty());
        hosted.stop_and_dispose().await.unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn non_empty_cold_start_falls_back_to_fresh_reads_on_causal_violation() {
    for case in [
        "active",
        "terminal",
        "fill",
        "builder",
        "open order",
        "incomplete",
        "private",
    ] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            unowned_cold_position(&state);
            let cut = COLD_START_MS + 1000;
            {
                let mut p = state.native_twap.lock().unwrap();
                match case {
                    "active" => p.rows = Some(vec![(42, "activated")]),
                    "terminal" => p.history_offset_ms = Some(1000),
                    "fill" => {
                        let mut fill = child(99, 712, false, cut, "0.001")["fill"].clone();
                        fill["sz"] = json!("0.001");
                        p.historical_fills.push(fill);
                        *state.current_qty.lock().unwrap() = Some("0.002");
                    }
                    "builder" => {
                        // Named DEX image has exposure but no clearinghouse timestamp.
                        state.dex.named_market.store(true, Ordering::Release);
                        state.dex.external_position.store(true, Ordering::Release);
                    }
                    "open order" => p.orders.push(json!({
                        "coin":"BTC","side":"B","limitPx":"49000","sz":"0.001",
                        "origSz":"0.001","timestamp":cut,"oid":43,"orderType":"Limit","tif":"Gtc"
                    })),
                    "incomplete" => {
                        // The opening read sees only half. The fresh page supplies both children.
                        p.after_snapshot = Some(p.slices.clone());
                        let mut second = child(42, 712, false, COLD_START_MS + 2, "0.001");
                        second["fill"]["sz"] = json!("0.001");
                        p.slices.push(second);
                        p.executed = Some("0.002");
                        *state.current_qty.lock().unwrap() = Some("0.002");
                    }
                    "private" => (),
                    _ => unreachable!(),
                }
            }
            let (entered, release) = pause_history(&state);
            let (ctx, mut hosted) = host.spawn_hosted(None);
            let (result, ()) = tokio::join!(
                hosted.wait_until_ready(&ctx, Duration::from_secs(40)),
                async {
                    timeout(Duration::from_secs(12), entered.notified())
                        .await
                        .unwrap();
                    assert_startup_directory(&state);
                    assert_eq!(info_calls(&state, "userTwapSliceFills"), 1);
                    if case == "private" {
                        let handle = ctx
                            .venue
                            .adapter
                            .as_ref()
                            .unwrap()
                            .execution_handle()
                            .unwrap();
                        let revision = handle.gates.private_revision();
                        state
                            .settlement
                            .send_replace(json!([{"channel":"orderUpdates","data":[{
                                "order":{"coin":"BTC","side":"B","limitPx":"49000","sz":"0.001",
                                    "origSz":"0.001","timestamp":cut,"oid":801},
                                "status":"canceled","statusTimestamp":cut + 1
                            }]}]));
                        timeout(Duration::from_secs(4), async {
                            while handle.gates.private_revision() == revision {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await
                        .unwrap();
                    }
                    release.notify_one();
                }
            );
            result.unwrap_or_else(|err| panic!("{case}: {err:#}"));
            if matches!(case, "active" | "private" | "incomplete") {
                for op in ["userTwapSliceFills", "userFillsByTime"] {
                    assert!(info_calls(&state, op) >= 2, "{case} {op}");
                }
            }
            if case != "incomplete" {
                for op in ["perpDexs", "userAbstraction"] {
                    assert!(info_calls(&state, op) >= 2, "{case} {op}");
                }
                assert!(state.dex.rounds.load(Ordering::Acquire) >= 2, "{case}");
            }
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
            hosted.stop_and_dispose().await.unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn flat_cold_start_replays_complete_filled_history_against_one_snapshot() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        state.dex.builders.store(298, Ordering::Release);
        let t = 1_699_999_999_000;
        {
            let mut p = state.native_twap.lock().unwrap();
            p.start = Some(t);
            p.history_offset_ms = Some(5);
            p.rows = Some(vec![(42, "terminated")]);
            p.executed = Some("0.002");
            p.slices = vec![child(42, 711, false, t + 1, "0")];
            p.historical_fills = vec![child(99, 712, true, t + 2, "0.002")["fill"].clone()];
        }
        let (entered, release) = pause_history(&state);
        let (ctx, mut hosted) = host.spawn_hosted(None);
        let (ready, ()) = tokio::join!(
            hosted.wait_until_ready(&ctx, Duration::from_secs(40)),
            async {
                entered.notified().await;
                assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
                release.notify_one();
            }
        );
        ready.unwrap();
        assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
        assert!(!ctx.risk_gate().has_positions());
        hosted.stop_and_dispose().await.unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn cold_startup_reuses_snapshot_when_all_historical_twaps_predate_snapshot() {
    for (status, ms, expected) in [
        ("terminated", 1_699_999_999_000u64, 1),
        ("terminated", 1_700_000_000_000, 2),
        ("activated", 1_699_999_999_000, 2),
    ] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            state.dex.builders.store(298, Ordering::Release);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.start = Some(ms);
                p.rows = Some(vec![(42, status)]);
            }
            let (entered, release) = pause_history(&state);
            let (ctx, mut hosted) = host.spawn_hosted(None);
            let (result, ()) = tokio::join!(
                hosted.wait_until_ready(&ctx, Duration::from_secs(40)),
                async {
                    timeout(Duration::from_secs(10), entered.notified())
                        .await
                        .unwrap();
                    release.notify_one();
                }
            );
            result.unwrap();
            assert_eq!(
                state.dex.rounds.load(Ordering::Acquire),
                expected,
                "{status} {ms}"
            );
            hosted.stop_and_dispose().await.unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn unified_snapshot_rebrackets_across_mid_read_mark_tick_without_false_ledger_conflict() {
    for transfer in [false, true] {
        with_market_mode(true, move |ctx, state| async move {
            state.dex.builders.store(298, Ordering::Release);
            *state.current_qty.lock().unwrap() = Some("0.00024");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.mark_jump = Some(0);
                p.transfer = transfer;
            }
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let result = during_account_read(&ctx, &state, async {
                let mut frame = state.clearinghouse(Some("0.00024"));
                frame["assetPositions"][0]["position"]["unrealizedPnl"] = json!("-0.001920");
                state.settlement.send_replace(json!([
                    {"channel":"clearinghouseState","data":{"dex":"","clearinghouseState":frame}},
                    {"channel":"spotState","data":{"spotState":MockLiveState::spot("684.809949")}}
                ]));
                timeout(Duration::from_secs(3), async {
                    loop {
                        let updated = handle.gates.ledger_updated.notified();
                        if handle.gates.latest_equity_usdc() == Some(Decimal::new(684809949, 6)) {
                            break;
                        }
                        updated.await;
                    }
                })
                .await
                .unwrap();
            })
            .await;
            assert_eq!(state.dex.rounds.load(Ordering::Acquire), 1);
            assert_eq!(state.native_twap.lock().unwrap().mark_jump, Some(3));
            if transfer {
                let err = result.unwrap_err();
                assert!(err.contains("Account ledger changed"), "{err}");
            } else {
                result.unwrap();
            }
        });
    }
}

#[test]
fn nuke_with_unretired_external_twap_never_reports_fake_ready() {
    with_market(|ctx, state| async move {
        {
            let mut p = state.native_twap.lock().unwrap();
            p.start = Some(get_atomic_clock_realtime().get_time_ms() - 1000);
            p.terminate_on_cancel = true;
        }
        recover_when_stable(&ctx).await.unwrap();
        let id = ctx.resolve_instrument("BTC").unwrap().id();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        state.native_twap.lock().unwrap().pause = Some((tx, wait));
        let r = ctx
            .nuke_manager()
            .execute_nuke(false, false, Some(id))
            .await
            .unwrap();
        assert_eq!(r.state, CompletedLatched, "{r:?}");
        assert_eq!(
            ctx.recovery_status().state,
            velo_command::protocol::RecoveryState::WaitingForReconciliation
        );
        tokio::time::pause();
        let now = tokio::time::Instant::now();
        without_clock_advance(async { rx.await.unwrap() }, "missing recovery wakeup").await;
        assert_eq!(tokio::time::Instant::now(), now);
        tokio::time::resume();
        resume.send(()).unwrap();
    });
}

#[test]
fn reconnect_waiter_cannot_inherit_a_previous_socket_verification() {
    with_market(|ctx, state| async move {
        let reads = state.native_twap.lock().unwrap().account_reads;
        let mut next = std::pin::pin!(ctx.reconcile_account_recovery());
        let old = during_account_read(&ctx, &state, async {
            reconnect_account(&ctx);
            assert!(futures_util::poll!(&mut next).is_pending());
        })
        .await;
        assert!(old.is_err());
        next.await.unwrap();
        assert_eq!(state.native_twap.lock().unwrap().account_reads, reads + 2);
        assert!(!ctx.risk_gate().reconcile_blocking());
    });
}

#[test]
fn monitor_twaps_counts_wire_history_for_steady_pending_and_ws_hint() {
    for (pending, hint) in [(false, false), (true, false), (false, true)] {
        with_market(move |ctx, state| async move {
            let (release, wait) = tokio::sync::oneshot::channel();
            if pending {
                let (entered, seen) = tokio::sync::oneshot::channel();
                state.native_twap.lock().unwrap().ack_pause = Some((entered, wait));
                // Leave the real reservation pending, releasing the admission lock.
                tokio::select! {
                    ()=place(&ctx,&state,BUY)=>panic!("ACK overtook barrier"),
                    result=seen=>result.unwrap(),
                }
                assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
            } else {
                place(&ctx, &state, BUY).await;
            }
            tokio::time::pause();
            let begin = tokio::time::Instant::now();
            let count = || state.native_twap.lock().unwrap().history_reads;
            let baseline = count();
            let (entered, proceed) = pause_history(&state);
            let seconds = if hint {
                0
            } else if pending {
                6
            } else {
                30
            };
            tokio::task::yield_now().await;
            if hint {
                ctx.venue
                    .adapter
                    .as_ref()
                    .unwrap()
                    .execution_handle()
                    .unwrap()
                    .gates
                    .twap_activity
                    .notify_one();
            } else {
                tokio::time::advance(Duration::from_secs(seconds - 1)).await;
                tokio::task::yield_now().await;
                assert_eq!(count(), baseline);
                // A runtime paused after startup can have a fractional initial tick.
                tokio::time::advance(Duration::from_millis(1001)).await;
            }
            without_clock_advance(
                entered.notified(),
                &format!("missing monitor history request at {seconds}s"),
            )
            .await;
            assert_eq!(count(), baseline + 1);
            assert_eq!(begin.elapsed().as_secs(), seconds);
            if hint {
                assert!(begin.elapsed().is_zero());
            }
            proceed.notify_one();
            drop(release);
            tokio::time::resume();
        });
    }
}

#[test]
fn committed_partial_is_joined_once_and_invalidated_by_a_mirror_event() {
    for changed in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            state.dex.twap_stream.store(true, Ordering::Release);
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                state.fill_both_legs.store(true, Ordering::Release);
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _quotes = ctx.subscribe_manual_market(id).unwrap();
                state.btc_tick(50001, true);
                place(&ctx, &state, BUY).await;
                let fill = publish(&state, false, "0", "0.001", true);
                push_fill(&ctx, &state, fill).await;
                settle(&ctx, &state, "0.001").await;
                let counts = || {
                    let plans = state.native_twap.lock().unwrap();
                    (plans.history_reads, plans.slice_reads)
                };
                let (h, s) = counts();
                if changed {
                    state.dex.fault.store(5, Ordering::Release);
                }
                let query = Command::parse_repl("query twap 42 -s BTC").unwrap();
                for i in 0..2 {
                    let Some(ExchangeResult::TwapHistory(rows)) = ctx
                        .execute_manual_command(&query, None)
                        .await
                        .unwrap()
                        .exchange
                    else {
                        panic!("missing parent")
                    };
                    assert_eq!(rows[0].executed_size, Decimal::new(1, 3));
                    let extra = i + usize::from(changed);
                    assert_eq!(counts(), (h + extra, s + extra));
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

fn native_read_counts(state: &MockLiveState) -> (usize, usize) {
    let plans = state.native_twap.lock().unwrap();
    (plans.history_reads, plans.slice_reads)
}

#[test]
fn twap_cancel_query_joins_inflight_snapshot_without_duplicate_rest() {
    for bad_page in [false, true] {
        with_market_mode(true, move |ctx, state| async move {
            first_slice(&ctx, &state).await;
            settle(&ctx, &state, "0.001").await;
            let (h, s) = native_read_counts(&state);
            let (entered, release) = pause_history(&state);
            if bad_page {
                state.native_twap.lock().unwrap().snapshot_slices =
                    Some(vec![json!({"malformed":true})]);
            }
            let cmd = Command::parse_repl("twap cancel 42 -s BTC").unwrap();
            ctx.execute_manual_command(&cmd, None).await.unwrap();
            let query = Command::parse_repl("query twap 42 -s BTC").unwrap();
            // Leave recovery to the account monitor. An explicit second
            // recovery caller would race the independent fallback on error.
            tokio::time::pause();
            without_clock_advance(
                async {
                    entered.notified().await;
                    let mut read = Box::pin(ctx.execute_manual_command(&query, None));
                    assert!(futures_util::poll!(&mut read).is_pending());
                    assert_eq!(native_read_counts(&state), (h + 1, s));
                    release.notify_one();
                    let Some(ExchangeResult::TwapHistory(rows)) = read.await.unwrap().exchange
                    else {
                        panic!("missing terminal")
                    };
                    assert_eq!(rows[0].status, "terminated");
                    assert_eq!(rows[0].executed_size, Decimal::new(1, 3));
                    let reads = 1 + usize::from(bad_page);
                    assert_eq!(native_read_counts(&state), (h + reads, s + reads));
                },
                "snapshot did not wake query",
            )
            .await;
            tokio::time::resume();
        });
    }
}

#[test]
fn reconnect_query_before_private_replay_joins_first_real_snapshot() {
    with_market_mode(true, |ctx, state| async move {
        first_slice(&ctx, &state).await;
        let gates = &ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap()
            .gates;
        gates.mark_disconnected();
        gates.mark_connected();
        let (h, s) = native_read_counts(&state);
        let query = Command::parse_repl("query twap 42 -s BTC").unwrap();
        let mut read = Box::pin(ctx.execute_manual_command(&query, None));
        assert!(futures_util::poll!(&mut read).is_pending());
        // The first recovery check cannot yet read a snapshot.
        assert!(ctx.reconcile_account_recovery().await.is_err());
        assert!(futures_util::poll!(&mut read).is_pending());
        gates.mark_recovery_ready();
        let (result, reply) = tokio::join!(Box::pin(ctx.reconcile_account_recovery()), read);
        result.unwrap();
        let Some(ExchangeResult::TwapHistory(rows)) = reply.unwrap().exchange else {
            panic!("missing plan")
        };
        assert_eq!(rows[0].executed_size, Decimal::new(1, 3));
        assert_eq!(native_read_counts(&state), (h + 1, s + 1));
    });
}

#[test]
fn monitor_twaps_watchdog_skips_redundant_slices_when_history_triggers_sync() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
        tokio::time::pause();
        let (h, s) = native_read_counts(&state);
        let (watchdog, release) = pause_history(&state);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(30_001)).await;
        without_clock_advance(watchdog.notified(), "missing watchdog").await;
        let (sync, finish) = pause_history(&state);
        release.notify_one();
        without_clock_advance(sync.notified(), "missing reconciliation").await;
        assert_eq!(native_read_counts(&state), (h + 2, s));
        finish.notify_one();
        without_clock_advance(ctx.wait_for_reconciliation(), "sync did not commit").await;
        assert_eq!(native_read_counts(&state), (h + 2, s + 1));
        ctx.require_current_account().unwrap();
        tokio::time::resume();
    });
}
