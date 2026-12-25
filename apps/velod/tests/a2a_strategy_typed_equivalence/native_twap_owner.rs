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
    let oid = fill["oid"].as_u64().unwrap().to_string();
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
                        && o.init_event().reconciliation
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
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
            while state.native_twap.lock().unwrap().exits.len() == count { tokio::task::yield_now().await; }
            *state.current_qty.lock().unwrap() = None;
        } => run.await.unwrap(),
    };
    assert_eq!(report.state, CompletedLatched, "{report:?}");
    assert!(
        report.verified_at_ms.is_some() && report.residual_positions.is_empty(),
        "{report:?}"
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
    recover_when_stable(ctx).await.unwrap();
    assert!(!ctx.risk_gate().reconcile_blocking());
}

#[test]
fn ws_first_slice_cancel_ready_and_force_or_direct_force() {
    for cancel in [true, false] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let fill = publish(&state, false, "0", "0.001", true);
            state
                .native_twap
                .lock()
                .unwrap()
                .historical_fills
                .push(fill.clone());
            push_fill(&ctx, &state, fill).await;
            settle(&ctx, &state, "0.001").await;
            if cancel {
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                ctx.nuke_manager()
                    .execute_nuke(false, false, Some(id))
                    .await
                    .unwrap();
                settle(&ctx, &state, "0.001").await;
            }
            force(&ctx, &state, Decimal::new(1, 3)).await;
            assert_eq!(state.native_twap.lock().unwrap().cancels, 1);
        });
    }
}

#[test]
fn reconnect_synthetic_opening_requires_complete_local_history() {
    for nuke in [true, false] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            reconnect_account(&ctx);
            let fill = publish(&state, false, "0", "0.002", false);
            state
                .native_twap
                .lock()
                .unwrap()
                .historical_fills
                .push(fill);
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
    Summary,
}

#[test]
fn incomplete_or_external_repair_history_restores_ready_without_close_authority() {
    for gap in [
        Gap::Cap,
        Gap::Missing,
        Gap::WrongParent,
        Gap::WrongPrice,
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
                    Gap::WrongPrice => {
                        *state.entry_price.lock().unwrap() = "50010";
                        p.historical_fills.push(fill);
                    }
                    Gap::Summary => p.slices.clear(),
                    Gap::Missing => {}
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
                p.historical_fills.push(fill);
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
            signed_limit_at(&ctx, &state, "0", opened).await;
            *state.clearinghouse_time_ms.lock().unwrap() = Some(opened + 1);
            settle(&ctx, &state, "0.001").await;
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
                p.historical_fills.push(fill);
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
            state
                .native_twap
                .lock()
                .unwrap()
                .historical_fills
                .push(opening);
            settle(&ctx, &state, "0.002").await;
            state.native_twap.lock().unwrap().rows = Some(vec![]);
            place(&ctx, &state, BUY).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                let t = p.starts[&43] + 1;
                let second = child(43, 712, false, t, "0.002");
                p.rows = Some(vec![(43, "terminated")]);
                p.historical_fills.push(second["fill"].clone());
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
                settle(&ctx, &state, "0.001").await;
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
        let fill = publish(&state, false, "0", "0.002", false);
        state
            .native_twap
            .lock()
            .unwrap()
            .historical_fills
            .push(fill);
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
            let fill = publish(&state, false, "0", "0.002", false);
            state
                .native_twap
                .lock()
                .unwrap()
                .historical_fills
                .push(fill);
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
        let opening = publish(&state, false, "0", "0.004", false);
        state
            .native_twap
            .lock()
            .unwrap()
            .historical_fills
            .push(opening);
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
        let fill = publish(&state, false, "0", "0.001", true);
        state
            .native_twap
            .lock()
            .unwrap()
            .historical_fills
            .push(fill);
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
