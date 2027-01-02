//! Regression tests run only against the in-process loopback venue.
use super::*;
use velo_command::protocol::NukeTaskState;

#[path = "native_twap_coverage.rs"]
mod coverage;

#[path = "nuke_dex.rs"]
mod nuke_dex;

const BUY: &str = "twap buy 0.002 --minutes 5 -s BTC";
const SELL: &str = "twap sell 0.006 --minutes 5 --reduce-only -s BTC";

async fn place(ctx: &LiveNodeContext, state: &MockLiveState, cmd: &str) {
    {
        let mut plans = state.native_twap.lock().unwrap();
        plans.ack = true;
        plans.echo_orders = true;
        plans.reduction = cmd == SELL;
    }
    ctx.execute_manual_command(&Command::parse_repl(cmd).unwrap(), None)
        .await
        .unwrap();
}

#[test]
fn force_halts_on_repeated_flat_images_with_and_without_a_cancel_target() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            {
                let mut plans = state.native_twap.lock().unwrap();
                plans.executed = Some("0.002");
                plans.terminate_on_cancel = true;
            }
            for expected in [1, 0, 0] {
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(true, true, None)
                    .await
                    .unwrap();
                assert_eq!(report.canceled_orders.len(), expected, "{report:?}");
                assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
                assert!(report.latched && report.verified_at_ms.is_none());
                assert!(report.close_attempts.is_empty());
                assert!(
                    report
                        .failure_reasons
                        .iter()
                        .any(|r| r.contains("uncovered 0.002")),
                    "{report:?}"
                );
                assert!(state.native_twap.lock().unwrap().exits.is_empty());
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
fn force_checks_for_late_slice_even_when_preflight_has_no_legs() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            let (tx, rx) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated")]);
                p.pause = Some((tx, wait));
            }
            let manager = ctx.nuke_manager();
            let (report, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                set_slice(&state, "0.002");
                resume.send(()).unwrap();
            });
            let report = report.unwrap();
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
            assert!(
                report
                    .failure_reasons
                    .iter()
                    .any(|s| s.contains("uncovered 0.002"))
            );
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

async fn open_owned(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    qty: &'static str,
) -> nautilus_model::identifiers::PositionId {
    let inst = ctx.resolve_instrument("BTC").unwrap();
    let ts = get_atomic_clock_realtime().get_time_ns();
    state.ioc_time_ms.store(ts.as_millis(), Ordering::Release);
    state.native_twap.lock().unwrap().echo_orders = true;
    state.btc_tick(50001, true);
    ctx.node
        .cache
        .borrow_mut()
        .add_quote(QuoteTick::new(
            inst.id(),
            Price::from("50000.0"),
            Price::from("50001.0"),
            Quantity::from("1.00000"),
            Quantity::from("1.00000"),
            ts,
            ts,
        ))
        .unwrap();
    manual_close::open_strategy(ctx, &inst, "VELO-FIRST", qty, OrderSide::Buy);
    let id = timeout(Duration::from_secs(3), async {
        loop {
            if let Some(p) = ctx
                .node
                .cache
                .borrow()
                .positions_open_refs(
                    None,
                    Some(&inst.id()),
                    Some(&StrategyId::from("VELO-FIRST")),
                    Some(&ctx.account_id),
                    None,
                )
                .first()
            {
                return p.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    *state.current_qty.lock().unwrap() = Some(qty);
    id
}

#[test]
fn force_closes_only_the_proven_owner_net_and_rechecks_flatness() {
    for flat in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _market = ctx.subscribe_manual_market(id).unwrap();
                let pid = open_owned(&ctx, &state, "0.008").await;
                place(&ctx, &state, SELL).await;
                {
                    let mut plans = state.native_twap.lock().unwrap();
                    plans.executed = Some("0.002");
                    plans.terminate_on_cancel = true;
                    let slice = coverage::child(42, 700, true, plans.starts[&42], "0.008");
                    plans.slices.push(slice);
                }
                ctx.reconcile_account_recovery().await.unwrap();
                *state.current_qty.lock().unwrap() = Some("0.006");
                ctx.reconcile_account_recovery().await.unwrap();
                let manager = ctx.nuke_manager();
                let (report, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                    if flat {
                        let _ = timeout(Duration::from_secs(4), async {
                            while state.native_twap.lock().unwrap().exits.is_empty() {
                                tokio::task::yield_now().await;
                            }
                            *state.current_qty.lock().unwrap() = None;
                        })
                        .await;
                    }
                });
                let report = report.unwrap();
                assert_eq!(report.close_attempts.len(), 1, "{report:?}");
                assert_eq!(report.close_attempts[0].requested_qty, Decimal::new(6, 3));
                assert_eq!(
                    state.native_twap.lock().unwrap().exits,
                    [Decimal::new(6, 3)]
                );
                let cache = ctx.node.cache.borrow();
                let orders = cache.orders_refs(
                    None,
                    Some(&id),
                    Some(&StrategyId::from("VELO-FIRST")),
                    Some(&ctx.account_id),
                    None,
                );
                let exit = orders.iter().find(|o| o.is_reduce_only()).unwrap();
                assert_eq!(exit.position_id(), Some(pid));
                assert_eq!(exit.order_side(), OrderSide::Sell);
                assert_eq!(report.verified_at_ms.is_some(), flat, "{report:?}");
                assert_eq!(
                    report.state,
                    if flat {
                        NukeTaskState::CompletedLatched
                    } else {
                        NukeTaskState::HaltedForManualReview
                    }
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
fn exact_repair_is_empty_for_close_all_and_symbol() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            open_owned(&ctx, &state, "0.006").await;
            place(&ctx, &state, SELL).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.executed = Some("0.006");
                p.rows = Some(vec![(42, "finished")]);
                let mut slice = coverage::child(42, 700, true, p.starts[&42], "0.006");
                slice["fill"]["sz"] = json!("0.006");
                p.slices.push(slice);
            }
            *state.current_qty.lock().unwrap() = None;
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(
                ctx.node.cache.borrow().positions_open_count(
                    None,
                    Some(&id),
                    None,
                    Some(&ctx.account_id),
                    None
                ),
                2
            );
            let result = ctx
                .execute_manual_command(&Command::parse_repl("close --all").unwrap(), None)
                .await
                .unwrap();
            assert!(
                matches!(result.exchange,Some(ExchangeResult::CloseBatch(b)) if b.items.is_empty())
            );
            let err = ctx
                .execute_manual_command(&Command::parse_repl("close -s BTC").unwrap(), None)
                .await
                .unwrap_err();
            assert_eq!(err.code, "no_open_position");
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
fn unverified_non_reducing_plan_only_competes_in_exit_direction() {
    for sell in [true, false] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _market = ctx.subscribe_manual_market(id).unwrap();
                open_owned(&ctx, &state, "0.008").await;
                {
                    let mut plans = state.native_twap.lock().unwrap();
                    plans.start = Some(get_atomic_clock_realtime().get_time_ms());
                    plans.non_reducing_sell = sell;
                }
                let result = ctx
                    .execute_manual_command(&Command::parse_repl("close -s BTC").unwrap(), None)
                    .await;
                if sell {
                    let err = result.unwrap_err();
                    assert!(err.message.contains("unverified venue TWAP"), "{err:?}");
                } else {
                    result.unwrap();
                }
                assert_eq!(state.native_twap.lock().unwrap().exits.is_empty(), sell);
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

fn overlap_case(explicit: bool, partial: bool, distinct: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.ack = true;
                p.echo_orders = true;
            }
            import_limit(&ctx, &state, false, partial).await;
            fill_claimed_after_ack(&ctx, &state, false, partial).await;
            let ordinary = state.claimed_fill.borrow().clone();
            let mut first = ordinary.clone();
            if distinct {
                first["tid"] = json!(4302);
            }
            let mut slices = vec![json!({"twapId":42,"fill":first})];
            if partial {
                let mut second = first.clone();
                second["tid"] = json!(4303);
                second["startPosition"] = json!("0.002");
                slices.push(json!({"twapId":42,"fill":second}));
            }
            state.native_twap.lock().unwrap().slices = slices;
            let query = Command::parse_repl("query twap 42").unwrap();
            if explicit {
                ctx.execute_manual_command(&query, None).await.unwrap();
            }
            let gate = ctx.risk_gate();
            if distinct || partial {
                let err = recover_when_stable(&ctx).await.unwrap_err();
                assert!(
                    err.contains(if partial {
                        "expected 0.003"
                    } else {
                        "expected 0.004"
                    }),
                    "{err}"
                );
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                *state.current_qty.lock().unwrap() = Some(if partial { "0.003" } else { "0.004" });
            }
            recover_when_stable(&ctx).await.unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            state.claimed_fill.send_replace(ordinary);
            ctx.execute_manual_command(&query, None).await.unwrap();
            assert!(!gate.reconcile_blocking());
            recover_when_stable(&ctx).await.unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn automatic_and_explicit_cross_stream_fill_union() {
    for explicit in [false, true] {
        overlap_case(explicit, false, false);
        overlap_case(explicit, true, false);
        overlap_case(explicit, false, true);
    }
}

#[test]
fn cold_external_activation_can_lag_positions_and_terminal_can_lead_them() {
    for active in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let gate = ctx.risk_gate();
                if active {
                    *state.current_qty.lock().unwrap() = Some("0.002");
                    ctx.reconcile_account_recovery().await.unwrap();
                }
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.start = Some(get_atomic_clock_realtime().get_time_ms() - 30_000);
                    if !active {
                        p.rows = Some(vec![(42, "finished")]);
                        p.executed = Some("0.002");
                    }
                }
                set_slice(&state, "0.002");
                if active {
                    ctx.reconcile_account_recovery().await.unwrap();
                    assert!(gate.status().total_open_notional > Decimal::ZERO);
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(42, "finished")]);
                    p.executed = Some("0.002");
                } else {
                    for _ in 0..2 {
                        let err = ctx.reconcile_account_recovery().await.unwrap_err();
                        assert!(err.contains("expected 0.002"), "{err}");
                        assert!(gate.reconcile_blocking());
                    }
                    *state.current_qty.lock().unwrap() = Some("0.002");
                }
                for _ in 0..2 {
                    ctx.reconcile_account_recovery().await.unwrap();
                    assert!(!gate.reconcile_blocking());
                    assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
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
fn truncated_slice_window_holds_until_complete_evidence() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            set_slice(&state, "0.0015");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "finished")]);
                p.executed = Some("0.002");
                let mut other = p.slices[0].clone();
                other["twapId"] = json!(9999);
                p.slices.resize(2000, other);
            }
            *state.current_qty.lock().unwrap() = Some("0.002");
            let err = ctx.reconcile_account_recovery().await.unwrap_err();
            assert!(err.contains("truncated"), "{err}");
            assert_eq!(
                ctx.risk_gate().status().total_open_notional,
                Decimal::from(103)
            );
            set_slice(&state, "0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

// Only a stale in-flight image may be replaced. Never let a second
// invalidation satisfy a test that expects an evidence error.
pub(super) async fn recover_when_stable(ctx: &LiveNodeContext) -> Result<(), String> {
    let stale = |result: &Result<(), String>| {
        matches!(
            result.as_ref().map_err(String::as_str),
            Err("Execution changed during account recovery, retrying"
                | "Account recovery has not completed on this connection")
        )
    };
    let result = ctx.reconcile_account_recovery().await;
    if !stale(&result) {
        return result;
    }
    let next = ctx.reconcile_account_recovery().await;
    assert!(!stale(&next), "second recovery invalidated: {next:?}");
    next
}

// Keep the recovery permit until the native trade is cached and REST agrees.
// The read held at userAbstraction must be discarded, never used to infer
// a partial from the new leaves or to undo the trade using the old leaves.
async fn private_partial_first(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    time: u64,
    start: &str,
) {
    let stale = during_account_read(ctx, state, async {
        private_buy(ctx, state, time, start).await;
        state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
    })
    .await;
    assert_eq!(
        stale.unwrap_err(),
        "Execution changed during account recovery, retrying"
    );
}

async fn private_buy(ctx: &LiveNodeContext, state: &MockLiveState, time: u64, start: &str) {
    private_fragment(ctx, state, time, 4301, start, "0.001").await;
}

async fn private_fragment(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    time: u64,
    trade: u64,
    start: &str,
    size: &str,
) -> nautilus_model::identifiers::TradeId {
    use nautilus_model::events::OrderEventAny;

    let (changed, _sub) = order_changes();
    state.claimed_fill.send_replace(json!({
        "coin":"BTC","px":"49000","sz":size,"side":"B","time":time,
        "oid":43,"tid":trade,"startPosition":start,"dir":"Open Long",
        "closedPnl":"0","hash":"0x43","crossed":false,"fee":"0.01","feeToken":"USDC"
    }));
    let handle = ctx
        .venue
        .adapter
        .as_ref()
        .unwrap()
        .execution_handle()
        .unwrap();
    let cid = ClientOrderId::from(CLAIMED);
    timeout(Duration::from_secs(4), async {
        loop {
            if let Some(id) = ctx.node.cache.borrow().order(&cid).and_then(|order| {
                order.events().into_iter().find_map(|event| match event {
                    OrderEventAny::Filled(fill)
                        if handle
                            .native_fill_boundary(fill)
                            .is_some_and(|(tid, parent, _)| tid == trade && parent.is_none()) =>
                    {
                        Some(fill.trade_id)
                    }
                    _ => None,
                })
            }) {
                return id;
            }
            changed.notified().await;
        }
    })
    .await
    .expect("private fill missing from order 43")
}

#[test]
fn reconnect_rest_user_fills_replay_counts_the_slice_once() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.008"), false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id=ctx.resolve_instrument("BTC").unwrap().id();
            let _market=ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001,true);
            state.native_twap.lock().unwrap().orders.push(json!({
                "coin":"BTC","side":"A","limitPx":"50000","sz":"0.001","origSz":"0.001",
                "timestamp":1700000000000u64,"oid":42,"orderType":"Limit","tif":"Gtc","reduceOnly":false
            }));
            ctx.reconcile_account_recovery().await.unwrap();
            place(&ctx,&state,SELL).await;
            let handle=ctx.venue.adapter.as_ref().unwrap().execution_handle().unwrap();
            handle.gates.mark_disconnected();
            handle.gates.mark_connected();
            handle.gates.mark_recovery_ready();
            {
                let mut p=state.native_twap.lock().unwrap();
                p.orders.clear();
                // REST and the TWAP child replay the same trade after acceptance.
                let fill_time = p.starts[&42] + 1_000;
                let start_position = "0.008";
                p.rest_fill_time_ms = Some(fill_time);
                p.rest_fill_start_position = Some(start_position);
                p.rows=Some(vec![(42,"terminated")]);
                p.executed=Some("0.001");
                p.slices=vec![json!({"twapId":42,"fill":{
                    "coin":"BTC","side":"A","px":"50000","sz":"0.001","oid":42,"tid":123,
                    "time":fill_time,"startPosition":start_position,"dir":"Close Long",
                    "closedPnl":"0","hash":"0xabc","crossed":true,"fee":"0.01","feeToken":"USDC"
                }})];
            }
            *state.current_qty.lock().unwrap()=Some("0.007");
            for _ in 0..2 {
                let rows=handle.http_client.request_fill_reports(&handle.account_address, Some(id)).await.unwrap();
                assert_eq!(rows.len(),1);
                ctx.node.exec_engine.borrow_mut().reconcile_fill_report(&rows[0]);
                let cached = ctx.node.cache.borrow().order(&ClientOrderId::from("42")).unwrap().filled_qty();
                assert_eq!(cached.as_decimal(),Decimal::new(1,3));
                recover_when_stable(&ctx).await.unwrap();
                assert!(ctx.risk_gate().close_reservations(id,OrderSide::Sell).is_empty());
            }
            Ok(())
        }).await.unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn force_does_not_guess_a_net_after_an_independent_opposite_fill() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            open_owned(&ctx, &state, "0.008").await;
            place(&ctx, &state, SELL).await;
            state.native_twap.lock().unwrap().fill_next_limit = true;
            open_limit(&ctx, "0.002").await.unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().positions_open_count(
                    None,
                    Some(&id),
                    None,
                    Some(&ctx.account_id),
                    None,
                ) != 2
                {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated")]);
                p.executed = Some("0.006");
            }
            *state.current_qty.lock().unwrap() = Some("0.010");
            let report = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            assert!(
                report
                    .failure_reasons
                    .iter()
                    .any(|s| s.contains("expected 0.004")),
                "{report:?}"
            );
            assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
            assert!(report.close_attempts.is_empty() && report.verified_at_ms.is_none());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn force_isolates_unattributed_market_but_rejects_an_actual_hedge() {
    use nautilus_model::{
        enums::{LiquiditySide, OmsType},
        events::OrderFilled,
        identifiers::{PositionId, Symbol, TradeId, VenueOrderId},
        position::Position,
    };
    for hedge in [false, true] {
        run_isolated_local_test(move || async move {
            let host = LiveNodeHost::build_paper(
                TraderId::from("TRADER-EMERGENCY"),
                Venue::from("HYPERLIQUID"),
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                let btc = ctx.resolve_instrument("BTC").unwrap();
                timeout(Duration::from_secs(3), async {
                    while ctx.node.cache.borrow().quote(&btc.id()).is_none() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await?;
                manual_close::open_strategy(&ctx, &btc, "VELO-FIRST", "0.01", OrderSide::Buy);
                if hedge {
                    manual_close::open_strategy(&ctx, &btc, "VELO-SECOND", "0.01", OrderSide::Sell);
                }
                timeout(Duration::from_secs(3), async {
                    while ctx.node.cache.borrow().positions_open_count(
                        None,
                        Some(&btc.id()),
                        None,
                        Some(&ctx.account_id),
                        None,
                    ) != 1 + usize::from(hedge)
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await?;
                let InstrumentAny::CryptoPerpetual(mut eth) = btc else {
                    unreachable!()
                };
                eth.id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
                eth.raw_symbol = Symbol::from("ETH");
                let eth = InstrumentAny::CryptoPerpetual(eth);
                let ts = get_atomic_clock_realtime().get_time_ns();
                let fill = OrderFilled::new(
                    ctx.trader_id,
                    StrategyId::from("EXTERNAL"),
                    eth.id(),
                    ClientOrderId::from("UNKNOWN-ETH"),
                    VenueOrderId::from("118"),
                    ctx.account_id,
                    TradeId::from("118"),
                    OrderSide::Buy,
                    OrderType::Limit,
                    Quantity::from("0.04000"),
                    Price::from("2500.0"),
                    eth.quote_currency(),
                    LiquiditySide::Maker,
                    nautilus_core::UUID4::new(),
                    ts,
                    ts,
                    true,
                    Some(PositionId::from("P-UNKNOWN")),
                    None,
                    None,
                );
                {
                    let mut cache = ctx.node.cache.borrow_mut();
                    cache.add_instrument(eth.clone()).unwrap();
                    cache
                        .add_position_without_order(&Position::new(&eth, fill), OmsType::Netting)
                        .unwrap();
                }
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
                assert!(report.verified_at_ms.is_none() && report.latched);
                assert!(
                    report
                        .residual_positions
                        .iter()
                        .any(|r| r.unattributed && r.instrument == eth.id().to_string())
                );
                if hedge {
                    assert!(report.close_attempts.is_empty());
                    assert!(
                        report
                            .failure_reasons
                            .iter()
                            .any(|e| e.contains("opposing positions"))
                    );
                } else {
                    assert_eq!(report.close_attempts.len(), 1, "{report:?}");
                    assert_eq!(report.close_attempts[0].filled_qty, Decimal::new(1, 2));
                    assert!(report.close_attempts[0].instrument.starts_with("BTC"));
                }
                Ok(())
            })
            .await
            .unwrap();
        });
    }
}

#[test]
fn a_late_ordinary_copy_cannot_pollute_the_next_parent() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            import_limit(&ctx, &state, false, false).await;
            for _ in 0..2 {
                place(&ctx, &state, BUY).await;
            }
            let time = get_atomic_clock_realtime().get_time_ms();
            let fill = json!({
                "coin":"BTC","px":"49000","sz":"0.002","side":"B","time":time,
                "oid":43,"tid":4301,"startPosition":"0","dir":"Open Long","closedPnl":"0",
                "hash":"0x000000","crossed":false,"fee":"0.01","feeToken":"USDC"
            });
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated"), (43, "activated")]);
                p.executed_by_id.insert(42, "0.002");
                p.slices.push(json!({"twapId":42,"fill":fill}));
            }
            *state.current_qty.lock().unwrap() = Some("0.002");
            *state.entry_price.lock().unwrap() = "49000";
            ctx.reconcile_account_recovery().await.unwrap();
            state.native_twap.lock().unwrap().orders.clear();
            let (changed, _sub) = order_changes();
            state.claimed_fill.send_replace(fill.clone());
            timeout(Duration::from_secs(3), async {
                while !ctx
                    .node
                    .cache
                    .borrow()
                    .order(&ClientOrderId::from(CLAIMED))
                    .is_some_and(|o| o.is_closed())
                {
                    changed.notified().await;
                }
            })
            .await?;
            let mut second = fill;
            second["oid"] = json!(44);
            second["tid"] = json!(4401);
            second["startPosition"] = json!("0.002");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.executed_by_id.insert(43, "0.002");
                p.slices = vec![json!({"twapId":43,"fill":second})];
            }
            let err = recover_when_stable(&ctx).await.unwrap_err();
            assert!(err.contains("expected 0.004"), "{err}");
            assert_eq!(
                ctx.risk_gate().status().total_open_notional,
                Decimal::from(103)
            );
            *state.current_qty.lock().unwrap() = Some("0.004");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

fn external(state: &MockLiveState) {
    state.native_twap.lock().unwrap().start =
        Some(get_atomic_clock_realtime().get_time_ms() - 30_000);
}

fn end_parent(state: &MockLiveState, executed: &'static str) {
    let mut p = state.native_twap.lock().unwrap();
    p.rows = Some(vec![(42, "terminated")]);
    p.executed = Some(executed);
}

async fn query_account_twaps(ctx: &LiveNodeContext) {
    ctx.execute_manual_command(&Command::parse_repl("query twap").unwrap(), None)
        .await
        .unwrap();
}

#[test]
fn omitted_parent_after_release_still_requires_a_fresh_position() {
    for explicit in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                place(&ctx, &state, BUY).await;
                end_parent(&state, "0");
                ctx.reconcile_account_recovery().await.unwrap();
                let gate = ctx.risk_gate();
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                state.native_twap.lock().unwrap().rows = Some(vec![]);
                set_slice(&state, "0.002");
                if explicit {
                    query_account_twaps(&ctx).await;
                    assert!(gate.reconcile_blocking());
                    // The only response carrying this evidence has gone away.
                    state.native_twap.lock().unwrap().slices.clear();
                }
                let err = ctx.reconcile_account_recovery().await.unwrap_err();
                assert!(err.contains("expected 0.002"), "{err}");
                assert!(gate.reconcile_blocking());
                *state.current_qty.lock().unwrap() = Some("0.002");
                for _ in 0..2 {
                    ctx.reconcile_account_recovery().await.unwrap();
                    assert!(!gate.reconcile_blocking());
                    assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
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
fn force_refuses_the_entire_batch_for_missing_eth_progress() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let btc = ctx.resolve_instrument("BTC").unwrap();
            let _market = ctx.subscribe_manual_market(btc.id()).unwrap();
            open_owned(&ctx, &state, "0.008").await;
            let InstrumentAny::CryptoPerpetual(mut eth) = btc else {
                unreachable!()
            };
            eth.id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
            eth.raw_symbol = nautilus_model::identifiers::Symbol::from("ETH");
            ctx.node
                .cache
                .borrow_mut()
                .add_instrument(InstrumentAny::CryptoPerpetual(eth))
                .unwrap();
            external(&state);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.coins.insert(99, "ETH");
                p.rows = Some(vec![(99, "terminated"), (43, "terminated")]);
            }
            ctx.reconcile_account_recovery().await.unwrap();
            set_slice(&state, "0.002");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(43, "terminated")]);
                for slice in &mut p.slices {
                    slice["twapId"] = json!(99);
                    slice["fill"]["coin"] = json!("ETH");
                }
            }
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
            assert!(
                report.close_attempts.is_empty()
                    && state.native_twap.lock().unwrap().exits.is_empty()
            );
            assert!(
                report
                    .failure_reasons
                    .iter()
                    .any(|s| s.contains("99 on ETH: uncovered 0.002")),
                "{report:?}"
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
fn force_final_read_checks_omitted_parent_with_or_without_cancel() {
    for cancel in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                place(&ctx, &state, BUY).await;
                if cancel {
                    state.native_twap.lock().unwrap().terminate_on_cancel = true;
                } else {
                    end_parent(&state, "0");
                }
                let (entered, rx) = tokio::sync::oneshot::channel();
                let (resume, wait) = tokio::sync::oneshot::channel();
                state.native_twap.lock().unwrap().pause = Some((entered, wait));
                let manager = ctx.nuke_manager();
                let (report, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                    timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                    set_slice(&state, "0.002");
                    state.native_twap.lock().unwrap().rows = Some(vec![(43, "terminated")]);
                    resume.send(()).unwrap();
                });
                let report = report.unwrap();
                assert_eq!(
                    report.state,
                    NukeTaskState::HaltedForManualReview,
                    "{report:?}"
                );
                assert_eq!(report.canceled_orders.len(), usize::from(cancel));
                assert!(
                    report.latched
                        && report.verified_at_ms.is_none()
                        && report.close_attempts.is_empty()
                );
                assert!(
                    report
                        .failure_reasons
                        .iter()
                        .any(|s| s.contains("42 on BTC: uncovered 0.002")),
                    "{report:?}"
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
fn cold_replay_rebuilds_an_incomplete_first_boundary() {
    for terminal_zero in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                external(&state);
                *state.current_qty.lock().unwrap() = Some("0.002");
                if terminal_zero {
                    end_parent(&state, "0");
                } else {
                    set_slice(&state, "0.002");
                    state.native_twap.lock().unwrap().slices.remove(0);
                }
                ctx.reconcile_account_recovery().await.unwrap();
                let gate = ctx.risk_gate();
                if !terminal_zero {
                    assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                }
                end_parent(&state, "0.002");
                set_slice(&state, "0.002");
                state.native_twap.lock().unwrap().slices.reverse();
                for phase in 0..3 {
                    if phase == 1 {
                        query_account_twaps(&ctx).await;
                    } else if phase == 2 {
                        let handle = ctx
                            .venue
                            .adapter
                            .as_ref()
                            .unwrap()
                            .execution_handle()
                            .unwrap();
                        handle.gates.mark_disconnected();
                        handle.gates.mark_connected();
                        handle.gates.mark_recovery_ready();
                    }
                    ctx.reconcile_account_recovery().await.unwrap();
                    assert!(!gate.reconcile_blocking());
                    assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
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
fn discontinuous_same_ms_fills_cannot_verify_a_flat_account() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            end_parent(&state, "0.002");
            set_slice(&state, "0.002");
            {
                let mut p = state.native_twap.lock().unwrap();
                for (slice, start) in p.slices.iter_mut().zip(["-0.002", "0", "0.0005"]) {
                    slice["fill"]["startPosition"] = json!(start);
                }
                p.slices[0]["fill"]["dir"] = json!("Close Short");
                p.slices.reverse();
            }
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
            assert!(
                report
                    .failure_reasons
                    .iter()
                    .any(|r| r.contains("TWAP fill gap")),
                "{report:?}"
            );
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

// Two old terminal parents, separated by a split ordinary close absent
// from the current order image. Both halves share oid, time and tid.
fn cold_history(state: &MockLiveState) -> u64 {
    let t = get_atomic_clock_realtime().get_time_ms() - 2 * 86_400_000;
    let entry = |id: u64, time: u64| {
        json!({
            "coin":"BTC","px":"50000","sz":"0.002","side":"B","time":time,
            "startPosition":"0","dir":"Open Long","closedPnl":"0","hash":"0xabc",
            "oid":id+100,"tid":id+200,"crossed":true,"fee":"0.01","feeToken":"USDC",
            "twapId":id
        })
    };
    let close = |start: &str| {
        json!({
            "coin":"BTC","px":"50000","sz":"0.001","side":"A","time":t+1,
            "startPosition":start,"dir":"Close Long","closedPnl":"0","hash":"0xdef",
            "oid":777,"tid":999,"twapId":null,"crossed":true,"fee":"0.01","feeToken":"USDC"
        })
    };
    let mut p = state.native_twap.lock().unwrap();
    p.start = Some(t - 100);
    p.starts.insert(43, t + 2);
    p.rows = Some(vec![(43, "finished"), (42, "finished")]);
    p.executed = Some("0.002");
    p.slices = vec![
        json!({"twapId":42, "fill":entry(42,t)}),
        json!({"twapId":43, "fill":entry(43,t+2)}),
    ];
    p.historical_fills = vec![
        entry(42, t),
        close("0.001"),
        close("0.002"),
        entry(43, t + 2),
    ];
    *state.current_qty.lock().unwrap() = Some("0.002");
    t
}

#[test]
fn cold_history_pages_split_close_then_survives_archive_and_reconnect() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        let t = cold_history(&state);
        {
            let mut p = state.native_twap.lock().unwrap();
            // The first page ends between the two halves of the same execution.
            p.historical_fills.splice(
                1..1,
                (0..1998).map(|id| json!({"coin":"ETH", "time":t, "oid":id})),
            );
        }
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                assert_eq!(p.fill_requests.len(), 2);
                assert_eq!(p.fill_requests[0]["startTime"], t);
                assert_eq!(p.fill_requests[1]["startTime"], t + 1);
                assert_eq!(p.fill_requests[0]["endTime"], p.fill_requests[1]["endTime"]);
                assert!(
                    p.fill_requests
                        .iter()
                        .all(|r| r["aggregateByTime"] == false)
                );
                p.historical_fills.clear();
                p.rows = Some(vec![(43, "finished")]);
                p.slices.remove(0);
            }
            recover_when_stable(&ctx).await.unwrap();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![]);
                p.slices.clear();
            }
            recover_when_stable(&ctx).await.unwrap();
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            handle.gates.mark_disconnected();
            handle.gates.mark_connected();
            handle.gates.mark_recovery_ready();
            recover_when_stable(&ctx).await.unwrap();
            assert!(!ctx.risk_gate().reconcile_blocking());
            assert_eq!(state.native_twap.lock().unwrap().fill_requests.len(), 2);
            assert!(
                ctx.node
                    .cache
                    .borrow()
                    .order(&ClientOrderId::from("777"))
                    .is_none()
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
fn cold_history_rejects_unobserved_parent_even_when_net_matches() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            cold_history(&state);
            state.native_twap.lock().unwrap().historical_fills[1]["twapId"] = json!("88");
            let err = recover_when_stable(&ctx).await.unwrap_err();
            assert!(
                err.contains("parent 88") && err.contains("oid 777"),
                "{err}"
            );
            assert!(ctx.risk_gate().reconcile_blocking());
            assert_eq!(
                open_limit(&ctx, "0.002").await.unwrap_err(),
                "recovery_in_progress"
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
fn cold_history_is_not_a_teardown_receipt_for_nuke() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let t = cold_history(&state);
            *state.current_qty.lock().unwrap() = None;
            // A normal cold read could link the two parents and the final
            // close. Emergency verification must not import that evidence.
            {
                let mut p = state.native_twap.lock().unwrap();
                let mut exit = p.historical_fills[2].clone();
                exit["oid"] = json!(778);
                exit["time"] = json!(t + 3);
                exit["sz"] = json!("0.002");
                p.historical_fills.push(exit);
            }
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
            assert!(report.close_attempts.is_empty() && report.verified_at_ms.is_none());
            assert!(
                report
                    .failure_reasons
                    .iter()
                    .any(|s| s.contains("TWAP fill gap")),
                "{report:?}"
            );
            assert!(state.native_twap.lock().unwrap().fill_requests.is_empty());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn cold_history_rejects_invalid_conflicting_truncated_or_missing_evidence() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let t = cold_history(&state);
            let rows = state.native_twap.lock().unwrap().historical_fills.clone();
            for (field, value, expected) in [
                ("twapId", json!("x"), "Invalid twapId"),
                ("twapId", json!(0), "Invalid twapId"),
                ("px", json!("0"), "precision"),
                ("px", json!("50000.01"), "precision"),
                ("startPosition", json!("0.001001"), "precision"),
                ("sz", json!("0.000001"), "precision"),
            ] {
                let mut changed = rows.clone();
                changed[1][field] = value;
                state.native_twap.lock().unwrap().historical_fills = changed;
                let err = recover_when_stable(&ctx).await.unwrap_err();
                assert!(
                    err.contains(expected) && err.contains(&t.to_string()),
                    "{err}"
                );
                assert!(ctx.risk_gate().reconcile_blocking());
            }
            let mut conflict = rows.clone();
            conflict.push(rows[1].clone());
            conflict[4]["sz"] = json!("0.0005");
            for (bad, expected) in [
                (conflict, "Conflicting historical execution"),
                (vec![rows[0].clone(); 2000], "truncated"),
                (vec![rows[0].clone(), rows[3].clone()], "TWAP fill gap"),
            ] {
                state.native_twap.lock().unwrap().historical_fills = bad;
                let err = recover_when_stable(&ctx).await.unwrap_err();
                assert!(
                    err.contains(expected) && err.contains(&t.to_string()),
                    "{err}"
                );
                assert!(ctx.risk_gate().reconcile_blocking());
            }
            state.native_twap.lock().unwrap().historical_fills = rows;
            *state.current_qty.lock().unwrap() = None;
            let err = recover_when_stable(&ctx).await.unwrap_err();
            assert!(
                err.contains("expected 0.002") && err.contains(&t.to_string()),
                "{err}"
            );
            assert!(ctx.risk_gate().reconcile_blocking());
            *state.current_qty.lock().unwrap() = Some("0.002");
            recover_when_stable(&ctx).await.unwrap();
            assert!(!ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn cold_history_account_retention_cap_applies_before_market_filtering() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let t = cold_history(&state);
            // A complete BTC path cannot establish that the retained account
            // history starts early enough when the response reaches the cap.
            state
                .native_twap
                .lock()
                .unwrap()
                .historical_fills
                .extend((4_u64..10000).map(|i| json!({"coin":"ETH", "time":t+i})));
            let err = recover_when_stable(&ctx).await.unwrap_err();
            assert!(
                err.contains("truncated at 10000") && err.contains(&t.to_string()),
                "{err}"
            );
            assert!(ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn cold_gap_needs_the_intervening_trade_and_the_updated_net() {
    delayed_ordinary(false);
}

#[test]
fn local_gap_keeps_both_reservations_until_the_intervening_fill() {
    delayed_ordinary(true);
}

fn delayed_ordinary(local: bool) {
    for same_ms in [false, true] {
        run_node_fixture(true, move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _market = ctx.subscribe_manual_market(id).unwrap();
                state.btc_tick(50001, true);
                import_limit(&ctx, &state, false, false).await;
                if local {
                    place(&ctx, &state, BUY).await;
                }
                VenueClock::advance(1);
                let now = get_atomic_clock_realtime().get_time_ms();
                let time = |offset: u64| if same_ms { now } else { now + offset };
                if !local {
                    state.native_twap.lock().unwrap().start = Some(now);
                }
                end_parent(&state, "0.002");
                set_slice(&state, "0.002");
                {
                    let mut p = state.native_twap.lock().unwrap();
                    for (slice, (offset, start)) in
                        p.slices
                            .iter_mut()
                            .zip([(1, "0"), (3, "0.002"), (4, "0.0025")])
                    {
                        slice["fill"]["startPosition"] = json!(start);
                        slice["fill"]["time"] = json!(time(offset));
                    }
                    p.slices.reverse();
                }
                VenueClock::advance(5); // The account image covers the final slice.
                *state.current_qty.lock().unwrap() = Some("0.002");
                let err = ctx.reconcile_account_recovery().await.unwrap_err();
                assert!(err.contains("TWAP fill gap"), "{err}");
                assert!(ctx.risk_gate().reconcile_blocking());
                if local {
                    assert_eq!(
                        ctx.risk_gate().status().total_open_notional,
                        Decimal::from(201)
                    );
                    assert_eq!(
                        open_limit(&ctx, "0.002").await.unwrap_err(),
                        "recovery_in_progress"
                    );
                }
                *state.current_qty.lock().unwrap() = Some("0.003");
                *state.entry_price.lock().unwrap() = "49666.7";
                let cid = ClientOrderId::from(CLAIMED);
                VenueClock::advance(1);
                if same_ms {
                    // Force the other delivery order. The account already includes
                    // this trade, but we still lack its private identity.
                    state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
                    let error = ctx.reconcile_account_recovery().await.unwrap_err();
                    assert!(error.contains("TWAP fill gap"), "{error}");
                    assert!(ctx.risk_gate().reconcile_blocking());
                    {
                        let cache = ctx.node.cache.borrow();
                        let order = cache.order(&cid).unwrap();
                        assert_eq!(order.filled_qty().as_decimal(), Decimal::new(1, 3));
                        assert_eq!(
                            nautilus_execution::reconciliation::inferred_reconciliation_trade_ids(
                                &order
                            )
                            .unwrap()
                            .len(),
                            1
                        );
                    }
                    private_buy(&ctx, &state, time(2), "0.001").await;
                } else {
                    private_partial_first(&ctx, &state, time(2), "0.001").await;
                }
                VenueClock::advance(1);
                recover_when_stable(&ctx).await.unwrap();
                assert!(!ctx.risk_gate().reconcile_blocking());
                let cache = ctx.node.cache.borrow();
                let order = cache.order(&cid).unwrap();
                assert!(order.is_open());
                assert_eq!(order.filled_qty().as_decimal(), Decimal::new(1, 3));
                assert_eq!(order.leaves_qty().as_decimal(), Decimal::new(1, 3));
                assert_eq!(order.trade_ids().len(), 1);
                assert_eq!(
                    order
                        .events()
                        .iter()
                        .filter(|e| matches!(e,
                            nautilus_model::events::OrderEventAny::FillVoided(v)
                                if v.reconciliation && v.is_reopened && v.causation_id.is_some()
                        ))
                        .count(),
                    usize::from(same_ms)
                );
                assert_eq!(
                    ctx.risk_gate().status().total_open_notional,
                    Decimal::from(49)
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
fn missing_external_exit_blocks_symbol_and_batch_until_termination() {
    use velo_command::protocol::CloseBatchOutcome;
    for all in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _market = ctx.subscribe_manual_market(id).unwrap();
                open_owned(&ctx, &state, "0.008").await;
                external(&state);
                state.native_twap.lock().unwrap().non_reducing_sell = true;
                let close =
                    Command::parse_repl(if all { "close --all" } else { "close -s BTC" }).unwrap();
                for rows in [None, Some(vec![]), Some(vec![(43, "terminated")])] {
                    state.native_twap.lock().unwrap().rows = rows;
                    let result = ctx.execute_manual_command(&close, None).await;
                    let err = if all {
                        let Some(ExchangeResult::CloseBatch(mut batch)) = result.unwrap().exchange
                        else {
                            panic!("missing close batch")
                        };
                        assert_eq!(batch.items.len(), 1);
                        let CloseBatchOutcome::Failed(e) = batch.items.pop().unwrap().outcome
                        else {
                            panic!("unexpected close")
                        };
                        e
                    } else {
                        result.unwrap_err()
                    };
                    assert!(err.message.contains("unverified venue TWAP"), "{err:?}");
                    assert!(state.native_twap.lock().unwrap().exits.is_empty());
                }
                end_parent(&state, "0");
                ctx.execute_manual_command(&close, None).await.unwrap();
                assert_eq!(
                    state.native_twap.lock().unwrap().exits,
                    [Decimal::new(8, 3)]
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
fn late_debit_after_release_preserves_only_the_verified_owner_net() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            let pid = open_owned(&ctx, &state, "0.008").await;
            place(&ctx, &state, SELL).await;
            end_parent(&state, "0");
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(
                ctx.risk_gate()
                    .close_reservations(id, OrderSide::Sell)
                    .is_empty()
            );
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![]);
                p.slices = vec![json!({"twapId":42,"fill":{
                    "coin":"BTC","side":"A","px":"50000","sz":"0.002","oid":700,"tid":123,
                    "time":p.start.unwrap(),"startPosition":"0.008","dir":"Close Long",
                    "closedPnl":"0","hash":"0xabc","crossed":true,"fee":"0.01","feeToken":"USDC"
                }})];
            }
            let err = ctx.reconcile_account_recovery().await.unwrap_err();
            assert!(err.contains("expected 0.006"), "{err}");
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
            *state.current_qty.lock().unwrap() = Some("0.006");
            ctx.reconcile_account_recovery().await.unwrap();
            let manager = ctx.nuke_manager();
            let (report, _) = tokio::join!(
                manager.execute_nuke(true, true, None),
                timeout(Duration::from_secs(4), async {
                    while state.native_twap.lock().unwrap().exits.is_empty() {
                        tokio::task::yield_now().await;
                    }
                    *state.current_qty.lock().unwrap() = None;
                })
            );
            let report = report.unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert!(report.verified_at_ms.is_some());
            assert_eq!(
                state.native_twap.lock().unwrap().exits,
                [Decimal::new(6, 3)]
            );
            let cache = ctx.node.cache.borrow();
            let orders = cache.orders_refs(
                None,
                Some(&id),
                Some(&StrategyId::from("VELO-FIRST")),
                Some(&ctx.account_id),
                None,
            );
            let exit = orders.iter().find(|o| o.is_reduce_only()).unwrap();
            assert_eq!(exit.position_id(), Some(pid));
            assert_eq!(exit.order_side(), OrderSide::Sell);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

// Pause after the preflight position read. The final read must check the
// account's TWAP evidence even if there are no positions to close.
fn force_final_history(
    scoped: bool,
    coin: &'static str,
    status: &'static str,
    updated_ms: u64,
    expected: NukeTaskState,
) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let scope = scoped.then(|| ctx.resolve_instrument("BTC").unwrap().id());
            if coin == "BTC" {
                place(&ctx, &state, BUY).await;
            } else {
                external(&state);
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            *state.twap_reads.lock().unwrap() = Some(Vec::new());
            let start = {
                let mut p = state.native_twap.lock().unwrap();
                p.coins.insert(42, coin);
                p.rows = Some(vec![(42, "terminated")]);
                p.history_offset_ms = Some(2000);
                if scoped {
                    // Scoped reads have no account-mode request. Pause the
                    // position image at the same preflight boundary.
                    *state.dex.scoped_pause.lock().unwrap() = Some((tx, wait));
                } else {
                    p.pause = Some((tx, wait));
                }
                p.start.unwrap()
            };
            let manager = ctx.nuke_manager();
            let (report, ()) = tokio::join!(manager.execute_nuke(!scoped, true, scope), async {
                timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                // With no tracked BTC plan, discovery already reads positions.
                // The new ETH terminal invalidates that image. Inject the
                // contradiction at the ensuing preflight, as for a local plan.
                let resume = if scoped && coin != "BTC" {
                    let (preflight, release) = nuke_dex::pause_scoped_position(&state);
                    resume.send(()).unwrap();
                    timeout(Duration::from_secs(5), preflight)
                        .await
                        .unwrap()
                        .unwrap();
                    release
                } else {
                    resume
                };
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(42, status)]);
                    p.history_offset_ms = Some(updated_ms);
                }
                resume.send(()).unwrap();
            });
            let report = report.unwrap();
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            let history: Vec<_> = reads
                .iter()
                .filter(|r| r[0] == "twapHistory")
                .map(|r| {
                    let event = &r[1][0];
                    assert_eq!(event["twapId"], 42);
                    assert_eq!(event["state"]["coin"], coin);
                    assert_eq!(event["state"]["executedSz"], "0");
                    (
                        event["time"].as_u64().unwrap() - start,
                        event["status"]["status"].as_str().unwrap(),
                    )
                })
                .collect();
            assert_eq!(
                history,
                [
                    (2000, "terminated"),
                    (2000, "terminated"),
                    (updated_ms, status)
                ]
            );
            assert_eq!(report.state, expected, "{report:?}");
            assert!(report.latched && report.close_attempts.is_empty());
            if expected == NukeTaskState::CompletedLatched {
                assert!(report.failure_reasons.is_empty());
                assert!(report.verified_at_ms.is_some());
            } else {
                assert!(
                    report
                        .failure_reasons
                        .iter()
                        .any(|r| r.contains("Contradictory TWAP evidence for 42")),
                    "{report:?}"
                );
                assert_eq!(report.verified_at_ms, None);
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

use NukeTaskState::{CompletedLatched, HaltedForManualReview};

#[test]
fn review_force_contradictory_activated() {
    force_final_history(false, "BTC", "activated", 2005, HaltedForManualReview);
}

#[test]
fn review_force_contradictory_unknown() {
    force_final_history(false, "BTC", "unknown", 2005, HaltedForManualReview);
}

#[test]
fn review_force_control_terminated() {
    force_final_history(false, "BTC", "terminated", 2005, CompletedLatched);
}

#[test]
fn force_terminal_replays_do_not_reopen_the_plan() {
    for ms in [1999, 2000] {
        force_final_history(false, "BTC", "activated", ms, CompletedLatched);
    }
}

#[test]
fn force_terminal_same_time_unknown_blocks_verification() {
    force_final_history(false, "BTC", "unknown", 2000, HaltedForManualReview);
}

#[test]
fn force_terminal_contradiction_on_scoped_market() {
    force_final_history(true, "BTC", "activated", 2005, HaltedForManualReview);
}

#[test]
fn force_terminal_contradiction_outside_scoped_market() {
    force_final_history(true, "ETH", "unknown", 2005, HaltedForManualReview);
}

fn assert_conflict_retry(retry: &velo_command::protocol::NukeReport, recovery: Result<(), String>) {
    assert_eq!(retry.state, HaltedForManualReview, "{retry:?}");
    assert!(retry.latched && retry.verified_at_ms.is_none());
    assert!(retry.close_attempts.is_empty() && retry.canceled_orders.is_empty());
    assert!(
        retry.failure_reasons.iter().any(|s| {
            s.contains("awaiting reconciliation")
                || s.contains("Contradictory TWAP evidence for 42")
        }),
        "{retry:?}"
    );
    assert!(
        recovery
            .unwrap_err()
            .contains("Contradictory TWAP evidence for 42")
    );
}

// Check the original report, a clean retry and recovery on the same account.
mod k2b {
    use super::*;
    use velo_command::protocol::NukeReport;

    fn reads(state: &MockLiveState) -> Vec<String> {
        let events = state.twap_reads.lock().unwrap().replace(vec![]).unwrap();
        let mut history = Vec::new();
        for read in &events {
            if read[0] == "twapHistory" {
                let mut batch = Vec::new();
                for event in read[1].as_array().unwrap() {
                    assert_eq!(event["twapId"], 42);
                    assert_eq!(event["state"]["coin"], "BTC");
                    let offset = event["time"].as_u64().unwrap()
                        - event["state"]["timestamp"].as_u64().unwrap();
                    batch.push(format!(
                        "{}@{offset}/{}",
                        event["status"]["status"].as_str().unwrap(),
                        event["state"]["executedSz"].as_str().unwrap()
                    ));
                }
                history.push(batch.join(","));
            } else {
                assert_eq!(read[0], "userTwapSliceFills");
                assert_eq!(read[1], json!([]));
            }
        }
        println!(
            "K2B history={} slices={} batches={history:?}",
            history.len(),
            events.len() - history.len()
        );
        history
    }

    fn report_ok(stage: &str, report: &NukeReport, blocked: bool) -> bool {
        println!(
            "K2B {stage} state={:?} latched={} verified_at_ms={:?} failures={:?} closes={} cancels={}",
            report.state,
            report.latched,
            report.verified_at_ms,
            report.failure_reasons,
            report.close_attempts.len(),
            report.canceled_orders.len()
        );
        report.latched
            && report.close_attempts.is_empty()
            && report.canceled_orders.is_empty()
            && report.state
                == if blocked {
                    HaltedForManualReview
                } else {
                    CompletedLatched
                }
            && report.verified_at_ms.is_none() == blocked
            && report.failure_reasons.is_empty() != blocked
    }

    fn check(discovery: bool, statuses: &'static [&'static str], blocked: bool) {
        run(discovery, statuses, blocked, None);
    }

    fn run(
        discovery: bool,
        statuses: &'static [&'static str],
        blocked: bool,
        early: Option<(usize, &'static str)>,
    ) {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                place(&ctx, &state, BUY).await;
                let terminal = "terminated@2000/0";
                let batch = statuses
                    .iter()
                    .enumerate()
                    .map(|(index, s)| match early {
                        Some((i, qty)) if index == i => format!("{s}@1999/{qty}"),
                        _ => format!("{s}@2000/0"),
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                println!("K2B discovery={discovery} input={batch} expect_block={blocked}");
                let set_rows = |input: &[&'static str]| {
                    let mut p = state.native_twap.lock().unwrap();
                    p.history_offset_ms = Some(2000);
                    p.history_row = None;
                    p.rows = Some(input.iter().map(|&s| (42, s)).collect());
                };
                *state.twap_reads.lock().unwrap() = Some(vec![]);
                let manager = ctx.nuke_manager();
                let first = if discovery {
                    set_rows(statuses);
                    manager.execute_nuke(true, true, None).await.unwrap()
                } else {
                    set_rows(&["terminated"]);
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let (resume, wait) = tokio::sync::oneshot::channel();
                    state.native_twap.lock().unwrap().pause = Some((tx, wait));
                    let (first, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                        timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                        set_rows(statuses);
                        state.native_twap.lock().unwrap().history_row =
                            early.map(|(i, qty)| (i, 1999, qty));
                        resume.send(()).unwrap();
                    });
                    first.unwrap()
                };
                let first_ok = report_ok("first", &first, blocked);
                let initial = reads(&state);
                set_rows(&["terminated"]);
                let retry = manager.execute_nuke(true, true, None).await.unwrap();
                let retry_ok = report_ok("retry", &retry, blocked);
                let repeated = reads(&state);
                let recovery = ctx.reconcile_account_recovery().await;
                let gate = ctx.risk_gate().reconcile_blocking();
                println!("K2B recovery={recovery:?} reconcile_blocking={gate}");
                let ordinary = reads(&state);
                assert!(state.native_twap.lock().unwrap().exits.is_empty());
                if discovery && blocked {
                    assert_eq!(initial, [batch]);
                } else {
                    assert_eq!(initial, [terminal, terminal, batch.as_str()]);
                }
                assert!(!repeated.is_empty() && !ordinary.is_empty());
                assert!(repeated.iter().chain(&ordinary).all(|s| s == terminal));
                assert!(
                    first_ok && retry_ok && recovery.is_err() == blocked && gate == blocked,
                    "first_ok={first_ok} retry_ok={retry_ok} recovery={recovery:?} gate={gate}"
                );
                if blocked {
                    let reason = if discovery {
                        "Contradictory TWAP terminal history"
                    } else if statuses.len() > 1 && early.is_some_and(|(_, qty)| qty != "0") {
                        "Contradictory TWAP cumulative history"
                    } else {
                        "Contradictory TWAP evidence for 42"
                    };
                    assert!(
                        first.failure_reasons.iter().any(|s| s.contains(reason)),
                        "{first:?}"
                    );
                    assert_conflict_retry(&retry, recovery);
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
    fn early_high_first() {
        run(false, &["activated", "activated"], true, Some((0, "0.001")));
    }
    #[test]
    fn early_high_last() {
        run(false, &["activated", "activated"], true, Some((1, "0.001")));
    }
    #[test]
    fn early_high_only() {
        run(false, &["activated"], true, Some((0, "0.001")));
    }
    #[test]
    fn early_zero_then_tie() {
        run(false, &["activated", "activated"], false, Some((0, "0")));
    }

    #[test]
    fn activation_then_unknown() {
        check(false, &["activated", "unknown"], true);
    }
    #[test]
    fn unknown_then_activation() {
        check(false, &["unknown", "activated"], true);
    }
    #[test]
    fn activation_only() {
        check(false, &["activated"], false);
    }
    #[test]
    fn unknown_only() {
        check(false, &["unknown"], true);
    }
    #[test]
    fn discovery_then_retry() {
        check(true, &["terminated", "unknown"], true);
    }
    #[test]
    fn stable_terminal() {
        check(true, &["terminated"], false);
    }
}

#[derive(Clone, Copy)]
enum FailedRead {
    Contradiction,
    MissingId,
    SliceTimeout,
}

fn failed_sweep_read(confirmation: bool, failure: FailedRead) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            let (entered, mut rx) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.history_offset_ms = Some(2000);
                let rows = match failure {
                    FailedRead::Contradiction => vec![(42, "terminated"), (42, "unknown")],
                    FailedRead::MissingId => vec![(0, "terminated")],
                    FailedRead::SliceTimeout => {
                        p.slice_pause = Some((entered, wait));
                        vec![(42, "terminated")]
                    }
                };
                if confirmation {
                    p.rows_after_cancel = Some(rows);
                } else {
                    p.rows = Some(rows);
                }
            }
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            let manager = ctx.nuke_manager();
            let first = manager.execute_nuke(true, true, None).await.unwrap();
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            assert_eq!(reads.len(), 1 + usize::from(confirmation));
            assert!(reads.iter().all(|r| r[0] == "twapHistory"));
            assert_eq!(first.canceled_orders.len(), usize::from(confirmation));
            if confirmation {
                assert_eq!(reads[0][1][0]["status"]["status"], "activated");
                assert_eq!(first.canceled_orders[0].status, "unconfirmed");
            }
            let reason = match failure {
                FailedRead::Contradiction => "Contradictory TWAP terminal history",
                FailedRead::MissingId => "Missing or invalid TWAP ID",
                FailedRead::SliceTimeout => {
                    rx.try_recv().unwrap();
                    resume.send(()).unwrap();
                    "TWAP slices timed out"
                }
            };
            assert_eq!(first.state, HaltedForManualReview, "{first:?}");
            assert!(
                first.latched && first.verified_at_ms.is_none() && first.close_attempts.is_empty()
            );
            assert!(
                first.failure_reasons.iter().any(|s| s.contains(reason)),
                "{first:?}"
            );
            end_parent(&state, "0");
            let blocked = matches!(failure, FailedRead::Contradiction);
            if !blocked && ctx.risk_gate().reconcile_blocking() {
                ctx.reconcile_account_recovery().await.unwrap();
            }
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            if blocked {
                assert_conflict_retry(&retry, recovery);
            } else {
                assert_eq!(retry.state, CompletedLatched, "{retry:?}");
                assert!(
                    retry.latched
                        && retry.close_attempts.is_empty()
                        && retry.canceled_orders.is_empty()
                );
                assert!(retry.verified_at_ms.is_some() && retry.failure_reasons.is_empty());
                recovery.unwrap();
            }
            assert_eq!(ctx.risk_gate().reconcile_blocking(), blocked);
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
fn sweep_confirmation_conflict_survives_retry() {
    failed_sweep_read(true, FailedRead::Contradiction);
}

#[test]
fn sweep_incomplete_history_can_recover_at_both_reads() {
    for confirmation in [false, true] {
        failed_sweep_read(confirmation, FailedRead::MissingId);
    }
}

#[test]
fn sweep_slice_timeout_can_recover_at_both_reads() {
    for confirmation in [false, true] {
        failed_sweep_read(confirmation, FailedRead::SliceTimeout);
    }
}

#[test]
fn sweep_keeps_hidden_conflict_even_when_slices_fail() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            let manager = ctx.nuke_manager();
            end_parent(&state, "0");
            state.native_twap.lock().unwrap().history_offset_ms = Some(2000);
            let (tx, rx) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            state.native_twap.lock().unwrap().pause = Some((tx, wait));
            let (first, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "activated"), (42, "unknown")]);
                p.slices = vec![Value::Null];
                resume.send(()).unwrap();
            });
            let first = first.unwrap();
            assert!(
                first
                    .failure_reasons
                    .iter()
                    .any(|s| s.contains("TWAP progress unavailable")),
                "{first:?}"
            );
            state.native_twap.lock().unwrap().slices.clear();
            end_parent(&state, "0");
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            assert_eq!(first.state, HaltedForManualReview, "{first:?}");
            assert!(first.latched && first.verified_at_ms.is_none());
            assert!(first.close_attempts.is_empty() && first.canceled_orders.is_empty());
            assert_conflict_retry(&retry, recovery);
            assert!(ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

// Initial scan and preflight observe the same terminal status. Moving its
// latest timestamp must not erase the first proven end of this plan.
fn r3_terminal_window(preflight: u64, last: &'static str, at: u64, conflict: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            let (scan, scanned) = tokio::sync::oneshot::channel();
            let (next, go) = tokio::sync::oneshot::channel();
            let (positions, read) = tokio::sync::oneshot::channel();
            let (finish, wait) = tokio::sync::oneshot::channel();
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            let start = {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated")]);
                p.history_offset_ms = Some(2000);
                p.slice_pause = Some((scan, go));
                p.pause = Some((positions, wait));
                p.start.unwrap()
            };
            let manager = ctx.nuke_manager();
            let (first, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                timeout(Duration::from_secs(5), scanned)
                    .await
                    .unwrap()
                    .unwrap();
                state.native_twap.lock().unwrap().history_offset_ms = Some(preflight);
                next.send(()).unwrap();
                timeout(Duration::from_secs(5), read)
                    .await
                    .unwrap()
                    .unwrap();
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.history_offset_ms = Some(at);
                    p.rows = Some(vec![(42, last)]);
                }
                finish.send(()).unwrap();
            });
            let first = first.unwrap();
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            let trace: Vec<_> = reads
                .iter()
                .filter(|r| r[0] == "twapHistory")
                .map(|r| {
                    let e = &r[1][0];
                    assert_eq!(e["twapId"], 42);
                    assert_eq!(e["state"]["timestamp"], start);
                    assert_eq!(e["state"]["executedSz"], "0");
                    (
                        e["status"]["status"].as_str().unwrap(),
                        e["time"].as_u64().unwrap() - start,
                    )
                })
                .collect();
            assert_eq!(
                trace,
                [("terminated", 2000), ("terminated", preflight), (last, at)]
            );
            {
                let mut p = state.native_twap.lock().unwrap();
                p.history_offset_ms = Some(preflight);
                p.rows = Some(vec![(42, "terminated")]);
            }
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            assert!(
                first.latched
                    && first.close_attempts.is_empty()
                    && first.canceled_orders.is_empty()
            );
            assert_eq!(ctx.risk_gate().reconcile_blocking(), recovery.is_err());
            if conflict {
                assert_eq!(first.state, HaltedForManualReview);
                assert!(first.verified_at_ms.is_none() && !first.failure_reasons.is_empty());
                assert_conflict_retry(&retry, recovery);
            } else {
                for r in [first, retry] {
                    assert_eq!(r.state, CompletedLatched);
                    assert!(
                        r.latched && r.verified_at_ms.is_some() && r.failure_reasons.is_empty()
                    );
                }
                recovery.unwrap();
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
fn r3_terminal_later_activation() {
    r3_terminal_window(2010, "activated", 2005, true);
}
#[test]
fn r3_terminal_unknown_at_first_end() {
    r3_terminal_window(2010, "unknown", 2000, true);
}
#[test]
fn r3_terminal_unchanged_end_control() {
    r3_terminal_window(2000, "activated", 2005, true);
}
#[test]
fn r3_terminal_legal_replay_control() {
    r3_terminal_window(2010, "activated", 2000, false);
}
#[test]
fn r3_terminal_later_end_control() {
    r3_terminal_window(2010, "terminated", 2010, false);
}

// Compare the selected and discarded evidence, failing only the final slice response.
fn r3_rows(
    tag: &'static str,
    left: (&'static str, u64),
    right: (&'static str, u64),
    bad_slice: bool,
    sticky: bool,
) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            end_parent(&state, "0");
            let (tx, rx) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.history_offset_ms = Some(2000);
                p.pause = Some((tx, wait));
            }
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            let manager = ctx.nuke_manager();
            let (first, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, left.0), (42, right.0)]);
                p.history_offset_ms = Some(left.1);
                p.history_row = Some((1, right.1, "0"));
                if bad_slice {
                    p.slices = vec![Value::Null];
                }
                resume.send(()).unwrap();
            });
            let first = first.unwrap();
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            assert_eq!(reads.len(), 6);
            assert_eq!(reads[4][0], "twapHistory");
            assert_eq!(reads[4][1][0]["status"]["status"], left.0);
            assert_eq!(reads[4][1][1]["status"]["status"], right.0);
            assert_eq!(
                reads[5][1],
                if bad_slice { json!([null]) } else { json!([]) }
            );
            {
                let mut p = state.native_twap.lock().unwrap();
                p.slices.clear();
                p.rows = Some(vec![(42, "terminated")]);
                p.history_row = None;
                p.history_offset_ms = Some(2000);
            }
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            let gate = ctx.risk_gate().reconcile_blocking();
            assert!(
                first.latched
                    && retry.latched
                    && first.close_attempts.is_empty()
                    && first.canceled_orders.is_empty()
            );
            assert_eq!(
                gate, sticky,
                "{tag} {left:?} {right:?} malformed={bad_slice}"
            );
            if bad_slice || sticky {
                assert_eq!(first.state, HaltedForManualReview);
                assert!(first.verified_at_ms.is_none());
                let expected = if bad_slice {
                    "TWAP progress unavailable"
                } else {
                    "Contradictory TWAP evidence for 42"
                };
                assert!(first.failure_reasons.iter().any(|s| s.contains(expected)));
            } else {
                assert_eq!(first.state, CompletedLatched);
                assert!(first.verified_at_ms.is_some() && first.failure_reasons.is_empty());
            }
            if sticky {
                assert_conflict_retry(&retry, recovery);
            } else {
                assert_eq!(retry.state, CompletedLatched);
                assert!(retry.verified_at_ms.is_some() && retry.failure_reasons.is_empty());
                recovery.unwrap();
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
fn r3_winner_unknown() {
    for b in [true, false] {
        r3_rows("win", ("unknown", 2000), ("activated", 1999), b, true);
        r3_rows("win", ("activated", 1999), ("unknown", 2000), b, true);
    }
}
#[test]
fn r3_winner_other_terminal() {
    for b in [true, false] {
        r3_rows("different", ("activated", 2000), ("stopped", 2000), b, true);
    }
}
#[test]
fn r3_loser_unknown() {
    for b in [true, false] {
        r3_rows("discard", ("unknown", 2000), ("terminated", 2010), b, true);
        r3_rows("discard", ("terminated", 2010), ("unknown", 2000), b, true);
    }
}
#[test]
fn r3_legal_loser() {
    for b in [true, false] {
        r3_rows("legal", ("activated", 2000), ("terminated", 2010), b, false);
        r3_rows("legal", ("terminated", 2000), ("activated", 1999), b, false);
    }
}

#[test]
fn r3_no_known_terminal_control() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "activated"), (42, "unknown")]);
                p.history_offset_ms = Some(2000);
                p.history_row = Some((1, 1999, "0"));
                p.rows_after_cancel = Some(vec![(42, "terminated")]);
            }
            let manager = ctx.nuke_manager();
            let first = manager.execute_nuke(true, true, None).await.unwrap();
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            assert_eq!(first.canceled_orders.len(), 1);
            assert_eq!(first.canceled_orders[0].status, "canceled");
            for report in [first, retry] {
                assert_eq!(report.state, CompletedLatched);
                assert!(
                    report.latched
                        && report.verified_at_ms.is_some()
                        && report.failure_reasons.is_empty()
                );
            }
            recovery.unwrap();
            assert!(!ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

// Exact same three facts together vs split over the end of a force check.
fn r3_partition(together: bool, retry_at: u64, reverse: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            let manager = ctx.nuke_manager();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.history_offset_ms = Some(2000);
                p.history_row = Some((usize::from(!reverse), 2010, "0"));
                let mut batch = vec![(42, "terminated"), (42, "terminated")];
                if together {
                    batch.push((42, "unknown"));
                } else {
                    p.pause = Some((tx, wait));
                }
                p.rows = Some(batch);
            }
            let first = if together {
                manager.execute_nuke(true, true, None).await.unwrap()
            } else {
                let (report, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                    timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                    {
                        let mut p = state.native_twap.lock().unwrap();
                        p.history_offset_ms = Some(2000);
                        p.history_row = None;
                        p.rows = Some(vec![(42, "unknown")]);
                    }
                    resume.send(()).unwrap();
                });
                report.unwrap()
            };
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            let trace = reads
                .iter()
                .filter(|e| e[0] == "twapHistory")
                .map(|e| {
                    e[1].as_array()
                        .unwrap()
                        .iter()
                        .map(|row| {
                            assert_eq!(row["twapId"], 42);
                            assert_eq!(row["state"]["executedSz"], "0");
                            (
                                row["status"]["status"].as_str().unwrap(),
                                row["time"].as_u64().unwrap()
                                    - row["state"]["timestamp"].as_u64().unwrap(),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated")]);
                p.history_offset_ms = Some(retry_at);
                p.history_row = None;
            }
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            assert_eq!(trace.len(), if together { 1 } else { 3 });
            let mut ends = vec![("terminated", 2000), ("terminated", 2010)];
            if reverse {
                ends.reverse();
            }
            if together {
                ends.push(("unknown", 2000));
                assert_eq!(trace[0], ends);
            } else {
                assert_eq!(trace[0], ends);
                assert_eq!(trace[1], ends);
                assert_eq!(trace[2], [("unknown", 2000)]);
            }
            assert_eq!(first.state, HaltedForManualReview);
            assert!(
                first.latched
                    && first.verified_at_ms.is_none()
                    && !first.failure_reasons.is_empty()
            );
            assert_conflict_retry(&retry, recovery);
            assert!(ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
#[test]
fn r3_together_control() {
    r3_partition(true, 2010, false);
    r3_partition(true, 2010, true);
}
#[test]
fn r3_split_later_unknown() {
    for reverse in [false, true] {
        for retry_at in [2000, 2010] {
            r3_partition(false, retry_at, reverse);
        }
    }
}

// Opposing fills balance to zero. Child fill time must not move the parent end.
fn r3_slice_window(last: &'static str, offset: u64, conflicted: bool) {
    let fill = |id: u64, time: u64, sell: bool| {
        let (side, position, direction) = if sell {
            ("A", "0.002", "Close Long")
        } else {
            ("B", "0", "Open Long")
        };
        json!({"twapId": id, "fill": {
            "coin": "BTC", "side": side, "px": "50000", "sz": "0.002",
            "oid": id+701, "tid": id+801, "time": time, "startPosition": position,
            "dir": direction, "closedPnl": "0", "hash": "0xabc",
            "crossed": true, "fee": "0.01", "feeToken": "USDC"
        }})
    };
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            let manager = ctx.nuke_manager();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            {
                let mut p = state.native_twap.lock().unwrap();
                let start = p.start.unwrap();
                p.history_offset_ms = Some(2000);
                p.sides.insert(43, "A");
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.slices = vec![fill(42, start + 2010, false), fill(43, start + 2011, true)];
                p.pause = Some((tx, wait));
            }
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            let (first, ()) = tokio::join!(manager.execute_nuke(true, true, None), async {
                timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, last), (43, "terminated")]);
                p.history_row = Some((0, offset, "0"));
                resume.send(()).unwrap();
            });
            let first = first.unwrap();
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            assert_eq!(reads.len(), 6);
            assert_eq!(reads[0][1][0]["status"]["status"], "terminated");
            assert_eq!(reads[4][1][0]["status"]["status"], last);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.history_row = None;
            }
            if !conflicted && ctx.risk_gate().reconcile_blocking() {
                ctx.reconcile_account_recovery().await.unwrap();
            }
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            assert_eq!(ctx.risk_gate().reconcile_blocking(), conflicted);
            assert!(
                first.latched
                    && first.close_attempts.is_empty()
                    && first.canceled_orders.is_empty()
            );
            if conflicted {
                assert_eq!(first.state, HaltedForManualReview);
                assert!(first.verified_at_ms.is_none() && !first.failure_reasons.is_empty());
                assert_conflict_retry(&retry, recovery);
            } else {
                for report in [first, retry] {
                    assert_eq!(report.state, CompletedLatched);
                    assert!(
                        report.latched
                            && report.verified_at_ms.is_some()
                            && report.failure_reasons.is_empty()
                    );
                }
                recovery.unwrap();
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
fn r3_slice_later_activation() {
    r3_slice_window("activated", 2005, true);
}
#[test]
fn r3_slice_unknown_at_end() {
    r3_slice_window("unknown", 2000, true);
}
#[test]
fn r3_slice_after_fill_control() {
    r3_slice_window("activated", 2012, true);
}
#[test]
fn r3_slice_same_end_control() {
    r3_slice_window("terminated", 2000, false);
}
#[test]
fn r3_slice_legal_replay_control() {
    r3_slice_window("activated", 2000, false);
}

// An active-only drop fails at discovery. An otherwise valid losing
// row can still refute a later cancellation, even after a bad sibling.
fn active_before_cancel(
    status: &'static str,
    time: u64,
    qty: &'static str,
    malformed: bool,
    conflict: bool,
) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            // Bind the plan first. An external active plan on a failed read
            // would independently require account reconciliation.
            place(&ctx, &state, BUY).await;
            let manager = ctx.nuke_manager();
            {
                let mut p = state.native_twap.lock().unwrap();
                let mut rows = vec![(42, "activated"), (42, status)];
                if malformed {
                    rows.insert(0, (0, "terminated"));
                }
                p.rows = Some(rows);
                p.history_offset_ms = Some(2000);
                p.history_row = Some((1 + usize::from(malformed), time, qty));
                p.rows_after_cancel = Some(vec![(42, "terminated")]);
            }
            if malformed {
                let failed = manager.execute_nuke(true, true, None).await.unwrap();
                assert_eq!(failed.state, HaltedForManualReview);
                assert!(failed.latched && failed.verified_at_ms.is_none());
                assert!(
                    failed
                        .failure_reasons
                        .iter()
                        .any(|s| s.contains("Missing or invalid TWAP ID"))
                );
                end_parent(&state, "0");
            }
            let first = manager.execute_nuke(true, true, None).await.unwrap();
            let drop = time < 2000 && qty != "0";
            assert_eq!(
                first.canceled_orders.len(),
                usize::from(!malformed && !drop)
            );
            if drop && !malformed {
                assert!(
                    first
                        .failure_reasons
                        .iter()
                        .any(|s| s.contains("Contradictory TWAP cumulative history"))
                );
            } else if conflict && !malformed {
                assert_disputed_cancel(&first, 42);
            }
            assert!(first.latched && first.close_attempts.is_empty());
            end_parent(&state, "0");
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            assert_eq!(ctx.risk_gate().reconcile_blocking(), conflict);
            if conflict {
                assert_eq!(first.state, HaltedForManualReview, "{first:?}");
                assert!(first.verified_at_ms.is_none() && !first.failure_reasons.is_empty());
                assert_conflict_retry(&retry, recovery);
            } else {
                for report in [first, retry] {
                    assert_eq!(report.state, CompletedLatched, "{report:?}");
                    assert!(
                        report.latched
                            && report.verified_at_ms.is_some()
                            && report.failure_reasons.is_empty()
                    );
                }
                recovery.unwrap();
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
fn active_before_cancel_keeps_discarded_unknown() {
    for malformed in [false, true] {
        active_before_cancel("unknown", 2000, "0", malformed, true);
    }
}

#[test]
fn active_before_cancel_keeps_discarded_quantity() {
    for malformed in [false, true] {
        active_before_cancel("activated", 1999, "0.001", malformed, true);
    }
}

#[test]
fn active_before_cancel_legal_replays_recover() {
    for malformed in [false, true] {
        active_before_cancel("unknown", 1999, "0", malformed, false);
    }
}

// A prior parent read must also constrain cancellation confirmation.
fn r4_confirm(force: bool, previous: &'static str, ms: u64, conflict: bool) {
    run_node_fixture(ms == 2300 && !force, move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            if ms == 2300 && !force {
                let start = state.native_twap.lock().unwrap().start.unwrap();
                VenueClock::advance(2400);
                assert!(start + ms <= get_atomic_clock_realtime().get_time_ms());
            }
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, previous)]);
                p.history_offset_ms = Some(ms);
            }
            query_account_twaps(&ctx).await;
            let before = ctx.risk_gate().reconcile_blocking();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "activated")]);
                p.history_offset_ms = Some(2000);
                p.rows_after_cancel = Some(vec![(42, "terminated")]);
            }
            let manager = ctx.nuke_manager();
            let first = manager.execute_nuke(true, force, None).await.unwrap();
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            let history: Vec<_> = reads
                .iter()
                .filter(|r| r[0] == "twapHistory")
                .map(|r| {
                    let row = &r[1][0];
                    assert_eq!(row["twapId"], 42);
                    assert_eq!(row["state"]["executedSz"], "0");
                    (
                        row["status"]["status"].as_str().unwrap(),
                        row["time"].as_u64().unwrap() - row["state"]["timestamp"].as_u64().unwrap(),
                    )
                })
                .collect();
            end_parent(&state, "0");
            if !conflict && !force {
                // Ordinary zero-fill cancellation has no position snapshot.
                assert!(ctx.risk_gate().reconcile_blocking());
                ctx.reconcile_account_recovery().await.unwrap();
            }
            let retry = manager.execute_nuke(true, true, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            let gate = ctx.risk_gate().reconcile_blocking();
            assert!(!before);
            assert_eq!(
                &history[..3],
                &[(previous, ms), ("activated", 2000), ("terminated", 2000)]
            );
            assert_eq!(first.canceled_orders.len(), 1);
            assert!(first.latched && first.close_attempts.is_empty());
            assert_eq!(gate, conflict);
            if conflict {
                assert_conflict_retry(&retry, recovery);
                assert_eq!(first.canceled_orders[0].status, "unconfirmed");
                assert_eq!(first.state, HaltedForManualReview);
                assert!(!first.failure_reasons.is_empty() && first.verified_at_ms.is_none());
                assert_disputed_cancel(&first, 42);
            } else {
                assert_eq!(first.canceled_orders[0].status, "canceled");
                assert!(first.canceled_orders[0].message.is_none());
                for r in [first, retry] {
                    assert_eq!(r.state, CompletedLatched);
                    assert!(
                        r.latched && r.verified_at_ms.is_some() && r.failure_reasons.is_empty()
                    );
                }
                recovery.unwrap();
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
fn r4_confirm_unknown_force() {
    r4_confirm(true, "unknown", 2000, true);
}
#[test]
fn r4_confirm_unknown_without_force() {
    r4_confirm(false, "unknown", 2000, true);
}
#[test]
fn r4_confirm_later_active_force() {
    r4_confirm(true, "activated", 2300, true);
}
#[test]
fn r4_confirm_later_active_without_force() {
    r4_confirm(false, "activated", 2300, true);
}
#[test]
fn r4_confirm_legal_controls() {
    for force in [true, false] {
        r4_confirm(force, "unknown", 1999, false);
        r4_confirm(force, "activated", 2000, false);
    }
}

// The account has already certified the same three children. Re-querying a
// legal raw replay must not promote those children into a parent conflict.
fn r4_query(
    end: &'static str,
    fill_ms: u64,
    status: &'static str,
    when: u64,
    qty: &'static str,
    conflict: bool,
) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            end_parent(&state, end);
            set_slice(&state, "0.002");
            *state.current_qty.lock().unwrap() = Some("0.002");
            let start = {
                let mut p = state.native_twap.lock().unwrap();
                let start = p.start.unwrap();
                p.history_offset_ms = Some(2000);
                for row in &mut p.slices {
                    row["fill"]["time"] = json!(start + fill_ms);
                }
                start
            };
            ctx.reconcile_account_recovery().await.unwrap();
            query_account_twaps(&ctx).await;
            assert!(!ctx.risk_gate().reconcile_blocking(), "stable terminal");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, status)]);
                p.history_row = Some((0, when, qty));
            }
            let mut gates = vec![];
            for _ in 0..2 {
                *state.twap_reads.lock().unwrap() = Some(vec![]);
                let q = Command::parse_repl("query twap 42").unwrap();
                let Some(ExchangeResult::TwapHistory(rows)) =
                    ctx.execute_manual_command(&q, None).await.unwrap().exchange
                else {
                    panic!("missing parent")
                };
                let gate = ctx.risk_gate().reconcile_blocking();
                let trace = state.twap_reads.lock().unwrap().take().unwrap();
                // A contradiction wakes account recovery immediately, even
                // while the read-only query is awaiting its slice response.
                let histories: Vec<_> = trace.iter().filter(|r| r[0] == "twapHistory").collect();
                let slices: Vec<_> = trace
                    .iter()
                    .filter(|r| r[0] == "userTwapSliceFills")
                    .collect();
                assert_eq!(trace[0][0], "twapHistory");
                assert_eq!(histories.len() + slices.len(), trace.len());
                assert!((1..=1 + usize::from(conflict)).contains(&histories.len()));
                assert!((1..=histories.len()).contains(&slices.len()));
                for row in histories {
                    assert_eq!(row[1][0]["state"]["executedSz"], qty);
                    assert_eq!(row[1][0]["time"], start + when);
                }
                for row in slices {
                    assert_eq!(row[1].as_array().unwrap().len(), 3);
                }
                let recovery = ctx.reconcile_account_recovery().await;
                let after = ctx.risk_gate().reconcile_blocking();
                assert_eq!(rows[0].status, status);
                assert_eq!(rows[0].ts_ms, start + when.max(fill_ms));
                assert_eq!(rows[0].executed_size, Decimal::new(2, 3));
                assert_eq!(recovery.is_err(), conflict);
                assert_eq!(after, conflict);
                gates.push(gate);
                if conflict {
                    assert!(
                        recovery
                            .unwrap_err()
                            .contains("Contradictory TWAP evidence for 42")
                    );
                    break;
                }
            }
            assert!(
                gates.iter().all(|&g| g == conflict),
                "after query: {gates:?}"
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
fn r4_query_quantity_only() {
    r4_query("0", 0, "activated", 2000, "0", false);
}
#[test]
fn r4_query_time_only() {
    r4_query("0.002", 2010, "activated", 2000, "0", false);
}
#[test]
fn r4_query_late_slice() {
    r4_query("0", 2010, "activated", 2000, "0", false);
}
#[test]
fn r4_query_older_unknown() {
    r4_query("0", 0, "unknown", 1999, "0", false);
}
#[test]
fn r4_query_no_extra_quantity_control() {
    r4_query("0.002", 0, "activated", 2000, "0", false);
}
#[test]
fn r4_query_raw_conflict_control() {
    r4_query("0", 0, "activated", 1999, "0.001", true);
}

fn assert_disputed_cancel(report: &velo_command::protocol::NukeReport, id: u64) {
    let key = format!("twap:{id}");
    let item = report
        .canceled_orders
        .iter()
        .find(|o| o.venue_order_id.as_deref() == Some(&key))
        .unwrap();
    assert_eq!(item.status, "unconfirmed", "{report:?}");
    let reason = item
        .message
        .as_deref()
        .expect("missing TWAP conflict reason");
    assert!(
        reason.contains(&format!("Contradictory TWAP evidence for {id}")),
        "{reason}"
    );
    assert!(
        report.failure_reasons.iter().any(|s| s.contains(reason)),
        "{report:?}"
    );
    assert_eq!(report.state, HaltedForManualReview);
    assert!(report.latched && report.verified_at_ms.is_none() && report.close_attempts.is_empty());
}

// Learning the two external IDs starts account recovery while the query
// is still reading slices. Let that reader finish on the prior image before
// arming the mock's next-slice barriers for the cancellation polls.
async fn query_before_partial_cancel(ctx: &LiveNodeContext) {
    query_account_twaps(ctx).await;
    ready(ctx).await;
}

// Two inconsistent plans surround a legal one. A second cancellation
// sees only clean rows and must still respect both previous contradictions.
#[test]
fn mixed_cancel_preserves_each_conflict_and_confirms_its_sibling() {
    for force in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                place(&ctx, &state, BUY).await;
                let rows = |status| vec![(42, status), (43, status), (44, status)];
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(rows("activated"));
                    p.history_offset_ms = Some(2300);
                    p.history_row = Some((1, 2000, "0"));
                }
                query_before_partial_cancel(&ctx).await;
                let manager = ctx.nuke_manager();
                for round in 1..=2 {
                    let (poll, entered) = tokio::sync::oneshot::channel();
                    let (resume, wait) = tokio::sync::oneshot::channel();
                    {
                        let mut p = state.native_twap.lock().unwrap();
                        p.rows = Some(rows("activated"));
                        p.history_offset_ms = Some(2000);
                        p.history_row = None;
                        let mut partial = rows("terminated");
                        partial[1].1 = "activated";
                        p.rows_after_cancel = Some(partial);
                        p.post_cancel_pause = Some((poll, wait));
                    }
                    let (report, ()) =
                        tokio::join!(manager.execute_nuke(true, force, None), async {
                            timeout(Duration::from_secs(5), entered)
                                .await
                                .unwrap()
                                .unwrap();
                            state.native_twap.lock().unwrap().rows = Some(rows("terminated"));
                            resume.send(()).unwrap();
                        });
                    let report = report.unwrap();
                    assert_eq!(state.native_twap.lock().unwrap().cancels, 3 * round);
                    assert_eq!(report.canceled_orders.len(), 3);
                    assert_disputed_cancel(&report, 42);
                    assert_disputed_cancel(&report, 44);
                    let good = report
                        .canceled_orders
                        .iter()
                        .find(|o| o.venue_order_id.as_deref() == Some("twap:43"))
                        .unwrap();
                    assert_eq!(good.status, "canceled", "{report:?}");
                    assert!(good.message.is_none());
                    assert_eq!(
                        report
                            .canceled_orders
                            .iter()
                            .filter(|o| o.status == "canceled")
                            .count(),
                        1
                    );
                }
                assert!(ctx.reconcile_account_recovery().await.is_err());
                assert!(ctx.risk_gate().reconcile_blocking());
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
fn rejected_confirmation_names_each_contradictory_plan() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            let manager = ctx.nuke_manager();
            for conflicting in [true, false] {
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(42, "activated"), (43, "activated")]);
                    p.history_offset_ms = Some(2000);
                    let mut ends = vec![(42, "terminated"), (43, "terminated")];
                    if conflicting {
                        ends.extend([(42, "unknown"), (43, "unknown")]);
                    }
                    p.rows_after_cancel = Some(ends);
                }
                let report = manager
                    .execute_nuke(true, !conflicting, None)
                    .await
                    .unwrap();
                assert_eq!(report.canceled_orders.len(), 2);
                assert_disputed_cancel(&report, 42);
                assert_disputed_cancel(&report, 43);
                if conflicting {
                    assert!(
                        report
                            .failure_reasons
                            .iter()
                            .any(|s| s.contains("Contradictory TWAP terminal history"))
                    );
                }
            }
            assert_eq!(state.native_twap.lock().unwrap().cancels, 4);
            // Both terminal rows are now clean and there is no new target.
            // Absence of a new cancellation cannot erase the failed ones.
            let retry = manager.execute_nuke(true, false, None).await.unwrap();
            assert!(retry.canceled_orders.is_empty());
            assert_eq!(retry.state, HaltedForManualReview);
            assert!(
                retry.latched
                    && retry.verified_at_ms.is_none()
                    && !retry.failure_reasons.is_empty()
            );
            assert!(ctx.reconcile_account_recovery().await.is_err());
            assert!(ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn replay_with_new_or_changed_children_still_requires_reconciliation() {
    for replaced in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                external(&state);
                end_parent(&state, "0");
                state.native_twap.lock().unwrap().history_offset_ms = Some(2000);
                set_slice(&state, "0.0015");
                *state.current_qty.lock().unwrap() = Some("0.0015");
                ctx.reconcile_account_recovery().await.unwrap();
                assert!(!ctx.risk_gate().reconcile_blocking());
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                if replaced {
                    state.native_twap.lock().unwrap().slices[0]["fill"]["tid"] = json!(9001);
                } else {
                    set_slice(&state, "0.002");
                    *state.current_qty.lock().unwrap() = Some("0.002");
                }
                query_account_twaps(&ctx).await;
                assert!(ctx.risk_gate().reconcile_blocking());
                let recovery = ctx.reconcile_account_recovery().await;
                assert_eq!(recovery.is_err(), replaced, "{recovery:?}");
                assert_eq!(ctx.risk_gate().reconcile_blocking(), replaced);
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
fn r5_direct_ordinary_and_retry() {
    run_node_fixture(true, || async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            let start = state.native_twap.lock().unwrap().start.unwrap();
            VenueClock::advance(2400);
            assert!(start + 2300 <= get_atomic_clock_realtime().get_time_ms());
            state.native_twap.lock().unwrap().history_offset_ms = Some(2300);
            query_account_twaps(&ctx).await; // activated at 2300
            {
                let mut p = state.native_twap.lock().unwrap();
                p.history_offset_ms = Some(2000); // scan sees activated at 2000
                p.rows_after_cancel = Some(vec![(42, "terminated")]);
            }
            let first = ctx
                .nuke_manager()
                .execute_nuke(true, false, None)
                .await
                .unwrap();
            let ordinary = ctx.reconcile_account_recovery().await;
            assert_disputed_cancel(&first, 42);
            let retry = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            assert_eq!(retry.state, HaltedForManualReview);
            assert!(
                retry.latched
                    && retry.verified_at_ms.is_none()
                    && !retry.failure_reasons.is_empty()
            );
            assert!(
                ordinary
                    .unwrap_err()
                    .contains("Contradictory TWAP evidence for 42")
            );
            assert_eq!(first.state, HaltedForManualReview);
            assert!(
                first.latched
                    && first.verified_at_ms.is_none()
                    && !first.failure_reasons.is_empty()
            );
            assert_eq!(first.canceled_orders[0].status, "unconfirmed");
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn r5_unfiltered_then_filtered_query() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            end_parent(&state, "0");
            state.native_twap.lock().unwrap().history_offset_ms = Some(2000);
            set_slice(&state, "0.002");
            *state.current_qty.lock().unwrap() = Some("0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            query_account_twaps(&ctx).await;
            assert!(!ctx.risk_gate().reconcile_blocking());
            state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
            query_account_twaps(&ctx).await;
            let gate = ctx.risk_gate().reconcile_blocking();
            let ordinary = ctx.reconcile_account_recovery().await;
            let q = Command::parse_repl("query twap 42").unwrap();
            ctx.execute_manual_command(&q, None).await.unwrap();
            assert!(!ctx.risk_gate().reconcile_blocking());
            ordinary.unwrap();
            assert!(
                !gate,
                "unchanged children should not create a parent contradiction"
            );
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[derive(Clone, Copy, PartialEq)]
enum SecondPoll {
    Both,
    Newer42,
    WrongCoin,
    Only42,
    Only43,
    SharedChild,
    Mixed,
    History,
    PriorThenBadHistory,
    PriorThenBadSlices,
    Malformed,
    Clean,
}

// The first poll provisionally confirms 42 and 43. The next one can
// invalidate either, both or neither while 44 is awaiting confirmation.
fn check_partial_confirmation(case: SecondPoll, force: bool, reverse: bool) {
    use SecondPoll::*;

    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            let manager = ctx.nuke_manager();
            let prior = matches!(case, PriorThenBadHistory | PriorThenBadSlices);
            let history_error = matches!(case, History | PriorThenBadHistory);
            let order = |mut rows: Vec<_>| {
                if reverse {
                    rows.reverse();
                }
                rows
            };
            let active = || vec![(42, "activated"), (43, "activated"), (44, "activated")];
            let ends = || vec![(42, "terminated"), (43, "terminated"), (44, "terminated")];
            if prior {
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(active());
                    p.history_offset_ms = Some(2000);
                    p.history_row = Some((0, 2300, "0"));
                }
                query_before_partial_cancel(&ctx).await;
            }
            let (poll1, entered1) = tokio::sync::oneshot::channel();
            let (resume1, wait1) = tokio::sync::oneshot::channel();
            let (poll2, entered2) = tokio::sync::oneshot::channel();
            let (resume2, wait2) = tokio::sync::oneshot::channel();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(order(active()));
                p.history_offset_ms = Some(2000);
                p.history_row = None;
                let mut partial = ends();
                partial[2].1 = "activated";
                p.rows_after_cancel = Some(order(partial));
                p.post_cancel_pause = Some((poll1, wait1));
            }
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            let (first, ()) = tokio::join!(manager.execute_nuke(true, force, None), async {
                timeout(Duration::from_secs(5), entered1)
                    .await
                    .unwrap()
                    .unwrap();
                {
                    let mut p = state.native_twap.lock().unwrap();
                    let mut final_rows = ends();
                    match case {
                        History => final_rows.extend([(42, "unknown"), (43, "unknown")]),
                        PriorThenBadHistory => final_rows.push((0, "activated")),
                        Newer42 => p.history_row = Some((0, 2001, "0")),
                        _ => {}
                    }
                    p.rows = Some(order(final_rows));
                    if !history_error {
                        p.slice_pause = Some((poll2, wait2));
                    }
                }
                resume1.send(()).unwrap();
                if history_error {
                    return;
                }
                timeout(Duration::from_secs(5), entered2)
                    .await
                    .unwrap()
                    .unwrap();
                set_slice(&state, "0.0015");
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.slices[1]["twapId"] = json!(43);
                    match case {
                        WrongCoin => {
                            for s in &mut p.slices {
                                s["fill"]["coin"] = json!("ETH");
                            }
                        }
                        SharedChild => p.slices[1]["fill"] = p.slices[0]["fill"].clone(),
                        Mixed => {
                            p.slices[0]["fill"]["sz"] = json!("0.003");
                            p.slices[1]["fill"]["side"] = json!("A");
                            p.slices.push(Value::Null);
                        }
                        Malformed | PriorThenBadSlices => p.slices = vec![Value::Null],
                        Clean => p.slices.clear(),
                        Only42 | Only43 | Both | Newer42 => {
                            if case == Only42 {
                                p.slices.remove(1);
                            }
                            if case == Only43 {
                                p.slices.remove(0);
                            }
                            for s in &mut p.slices {
                                s["fill"]["side"] = json!("A");
                            }
                        }
                        History | PriorThenBadHistory => unreachable!(),
                    }
                    if reverse {
                        p.slices.reverse();
                    }
                }
                resume2.send(()).unwrap();
            });
            let first = first.unwrap();
            // Only the second poll may see the new history or malformed slices.
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            let sequence: Vec<_> = reads.iter().map(|r| r[0].as_str().unwrap()).collect();
            let expected = [
                "twapHistory",
                "twapHistory",
                "userTwapSliceFills",
                "twapHistory",
                "userTwapSliceFills",
            ];
            let count = if history_error { 4 } else { 5 };
            assert!(sequence.starts_with(&expected[..count]), "{reads:?}");
            assert_eq!(reads[2][1], json!([]));
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(order(active()));
                p.rows_after_cancel = Some(order(ends()));
                p.slices.clear();
                p.history_row = None;
            }
            let pending = ctx.risk_gate().reconcile_blocking();
            let retry = manager.execute_nuke(true, !force, None).await.unwrap();
            let recovery = ctx.reconcile_account_recovery().await;
            let bad: &[u64] = match case {
                Only42 | PriorThenBadHistory | PriorThenBadSlices => &[42],
                Only43 => &[43],
                Malformed | Clean => &[],
                _ => &[42, 43],
            };
            assert_eq!(recovery.is_err(), !bad.is_empty());
            assert_eq!(ctx.risk_gate().reconcile_blocking(), !bad.is_empty());
            if prior {
                assert!(
                    recovery
                        .unwrap_err()
                        .contains("Contradictory TWAP evidence for 42")
                );
            }
            if case != Clean {
                let source = if history_error {
                    "TWAP history unavailable"
                } else {
                    "TWAP slices unavailable"
                };
                assert!(
                    first.failure_reasons.iter().any(|s| s.contains(source)),
                    "{first:?}"
                );
            }
            for (report, retried) in [(&first, false), (&retry, true)] {
                assert!(report.latched && report.close_attempts.is_empty());
                assert_eq!(report.canceled_orders.len(), 3);
                if retried && bad.is_empty() {
                    assert_recovered_cancel(&ctx, report, pending).await;
                } else if case == Clean {
                    assert_eq!(report.state, CompletedLatched, "{report:?}");
                    assert!(report.verified_at_ms.is_some() && report.failure_reasons.is_empty());
                } else {
                    assert_eq!(report.state, HaltedForManualReview);
                    assert!(report.verified_at_ms.is_none() && !report.failure_reasons.is_empty());
                }
                for id in [42, 43, 44] {
                    if bad.contains(&id) {
                        assert_disputed_cancel(report, id);
                        continue;
                    }
                    let key = format!("twap:{id}");
                    let good = report
                        .canceled_orders
                        .iter()
                        .find(|o| o.venue_order_id.as_deref() == Some(&key))
                        .unwrap();
                    assert!(
                        !report
                            .failure_reasons
                            .iter()
                            .any(|s| s.contains(&format!("Contradictory TWAP evidence for {id}")))
                    );
                    if id == 44 && !retried && case != Clean {
                        assert_eq!(good.status, "unconfirmed");
                    } else {
                        assert_eq!(good.status, "canceled", "{report:?}");
                        assert!(good.message.is_none());
                    }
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
fn r5_two_disputed_slices_after_partial_confirmation() {
    check_partial_confirmation(SecondPoll::Both, false, false);
}

#[test]
fn r5_both_order() {
    check_partial_confirmation(SecondPoll::Both, true, true);
}

#[test]
fn r5_lead42_order() {
    check_partial_confirmation(SecondPoll::Newer42, false, false);
}

#[test]
fn r5_wrong_market() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::WrongCoin, force, force);
    }
}

#[test]
fn r5_single42_order() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::Only42, force, force);
    }
}

#[test]
fn r5_single43_order() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::Only43, force, force);
    }
}

#[test]
fn r5_history_order() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::History, force, force);
    }
}

#[test]
fn r5_malformed_order() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::Malformed, force, force);
    }
}

#[test]
fn r5_clean_order() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::Clean, force, force);
    }
}

#[test]
fn r5_prior_parent_then_history_error() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::PriorThenBadHistory, force, force);
    }
}

#[test]
fn r5_prior_parent_then_slice_error() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::PriorThenBadSlices, force, force);
    }
}

#[test]
fn r5_mixed_overfill_wrong_side_and_malformed() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::Mixed, force, force);
    }
}

#[test]
fn r5_shared_child() {
    for force in [false, true] {
        check_partial_confirmation(SecondPoll::SharedChild, force, force);
    }
}

#[derive(Clone, Copy, PartialEq)]
enum ChildWindow {
    Independent,
    Joint,
    Malformed,
    JointMalformed,
    Transient,
    Untracked,
    Reassigned,
    Missing,
    Truncated,
    EarlierConflict,
    ChangedStart,
    ChangedQty,
}

fn r6_partition(mode: ChildWindow, force: bool, reverse: bool) {
    use ChildWindow::*;
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            let (a, b) = if reverse { (43, 42) } else { (42, 43) };
            let rows = |first, last| vec![(a, first), (b, first), (44, last)];
            let manager = ctx.nuke_manager();
            let (enter, entered) = tokio::sync::oneshot::channel();
            let (release, wait) = tokio::sync::oneshot::channel();
            let (enter2, entered2) = tokio::sync::oneshot::channel();
            let (release2, wait2) = tokio::sync::oneshot::channel();
            set_slice(&state, "0.0015");
            let (one, two) = {
                let mut p = state.native_twap.lock().unwrap();
                p.history_offset_ms = Some(2000);
                p.rows = Some(rows("activated", "activated"));
                p.executed_by_id.insert(a, "0.001");
                p.executed_by_id.insert(b, "0.001");
                p.rows_after_cancel = Some(rows("terminated", "activated"));

                let mut one = p.slices[0].clone();
                one["twapId"] = json!(a);
                let mut two = p.slices[1].clone();
                two["twapId"] = json!(b);
                two["fill"]["sz"] = json!("0.001");
                (one, two)
            };
            let initial = match mode {
                Missing => vec![],
                Truncated => {
                    let mut unrelated = one.clone();
                    unrelated["twapId"] = json!(9900);
                    vec![unrelated; 2000]
                }
                _ => vec![one.clone()],
            };
            {
                state.native_twap.lock().unwrap().slices = vec![one.clone(), two.clone()];
                *state.current_qty.lock().unwrap() = Some("0.002");
                ctx.reconcile_account_recovery().await.unwrap();
                assert!(!ctx.risk_gate().reconcile_blocking());
                let mut p = state.native_twap.lock().unwrap();
                p.slices = initial.clone();
                p.slice_pause = Some((enter, wait));
            }
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            let (first, ()) = tokio::join!(manager.execute_nuke(true, force, None), async {
                timeout(Duration::from_secs(5), entered)
                    .await
                    .unwrap()
                    .unwrap();
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(rows("terminated", "terminated"));
                    p.slice_pause = Some((enter2, wait2));
                }
                release.send(()).unwrap();
                timeout(Duration::from_secs(5), entered2)
                    .await
                    .unwrap()
                    .unwrap();
                let mut moved = one.clone();
                moved["twapId"] = json!(b);
                state.native_twap.lock().unwrap().slices = match mode {
                    Independent => vec![two.clone()],
                    Joint => vec![one.clone(), moved],
                    Malformed => vec![moved, Value::Null],
                    JointMalformed => vec![moved, one.clone(), Value::Null],
                    Transient => vec![two.clone(), Value::Null],
                    Untracked => {
                        moved["twapId"] = json!(9900);
                        vec![moved, two.clone()]
                    }
                    ChangedStart => {
                        moved["fill"]["startPosition"] = json!("0.0005");
                        vec![moved]
                    }
                    ChangedQty => {
                        moved["fill"]["sz"] = json!("0.0005");
                        vec![moved]
                    }
                    EarlierConflict => {
                        let mut invalid = two.clone();
                        invalid["fill"]["side"] = json!("A");
                        vec![Value::Null, invalid, moved]
                    }
                    Reassigned | Missing | Truncated => vec![moved],
                };
                release2.send(()).unwrap();
            });
            let first = first.unwrap();
            let reads = state.twap_reads.lock().unwrap().take().unwrap();
            let hs: Vec<_> = reads.iter().map(|r| r[0].as_str().unwrap()).collect();
            assert_eq!(
                &hs[..5],
                [
                    "twapHistory",
                    "twapHistory",
                    "userTwapSliceFills",
                    "twapHistory",
                    "userTwapSliceFills"
                ]
            );
            assert_eq!(reads[2][1], json!(initial));
            if matches!(
                mode,
                Reassigned | Missing | Truncated | Malformed | JointMalformed
            ) {
                assert_eq!(reads[4][1][0]["twapId"], b);
                assert_eq!(reads[4][1][0]["fill"], one["fill"]);
            }
            *state.current_qty.lock().unwrap() = Some("0.002");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(rows("activated", "activated"));
                p.rows_after_cancel = Some(rows("terminated", "terminated"));
                p.slices = vec![one, two];
            }
            let pending = ctx.risk_gate().reconcile_blocking();
            let retry = manager
                .execute_nuke(
                    true,
                    !force && !matches!(mode, Transient | Independent | Untracked),
                    None,
                )
                .await
                .unwrap();
            let rec = ctx.reconcile_account_recovery().await;
            for (report, retried) in [(&first, false), (&retry, true)] {
                assert!(report.latched && report.close_attempts.is_empty());
                let item = report
                    .canceled_orders
                    .iter()
                    .find(|item| item.venue_order_id.as_deref() == Some("twap:44"))
                    .unwrap();
                assert!(
                    !report
                        .failure_reasons
                        .iter()
                        .any(|reason| reason.contains("Contradictory TWAP evidence for 44"))
                );
                if retried
                    || matches!(
                        mode,
                        Reassigned
                            | Missing
                            | Truncated
                            | ChangedStart
                            | ChangedQty
                            | Independent
                            | Untracked
                    )
                {
                    assert_eq!(item.status, "canceled");
                    assert!(item.message.is_none());
                }
            }
            if mode == Transient {
                assert_eq!(first.state, HaltedForManualReview);
                assert!(first.verified_at_ms.is_none() && !first.failure_reasons.is_empty());
                rec.unwrap();
                assert_recovered_cancel(&ctx, &retry, pending).await;
                assert!(!ctx.risk_gate().reconcile_blocking());
            } else if matches!(mode, Independent | Untracked) {
                assert_eq!(first.state, CompletedLatched, "{first:?}");
                assert!(first.verified_at_ms.is_some() && first.failure_reasons.is_empty());
                rec.unwrap();
                assert_recovered_cancel(&ctx, &retry, pending).await;
                assert!(!ctx.risk_gate().reconcile_blocking());
            } else {
                for report in [&first, &retry] {
                    assert_disputed_cancel(report, 42);
                    assert_disputed_cancel(report, 43);
                }
                assert!(rec.is_err() && ctx.risk_gate().reconcile_blocking());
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
fn r6_split() {
    r6_partition(ChildWindow::Reassigned, false, false);
}

#[test]
fn r6_split_force_reverse() {
    r6_partition(ChildWindow::Reassigned, true, true);
}

#[test]
fn r6_split_then_bad() {
    r6_partition(ChildWindow::Malformed, false, false);
}

#[test]
fn r6_joint() {
    r6_partition(ChildWindow::Joint, false, false);
}

#[test]
fn r6_distinct() {
    r6_partition(ChildWindow::Independent, false, false);
}

#[test]
fn r6_stray() {
    r6_partition(ChildWindow::Untracked, false, false);
}

#[test]
fn r6_bad_joint() {
    r6_partition(ChildWindow::JointMalformed, false, false);
}

#[test]
fn r6_bad_control() {
    r6_partition(ChildWindow::Transient, false, false);
}

#[test]
fn r6_bad_force() {
    r6_partition(ChildWindow::Malformed, true, true);
}

#[test]
fn r6_missing_then_reassigned() {
    r6_partition(ChildWindow::Missing, false, false);
}

#[test]
fn r6_truncated_then_reassigned() {
    r6_partition(ChildWindow::Truncated, false, false);
}

#[test]
fn r6_earlier_conflict_then_reassigned() {
    r6_partition(ChildWindow::EarlierConflict, false, false);
}

#[test]
fn r6_ledger_identity() {
    r6_partition(ChildWindow::ChangedStart, false, false);
}

#[test]
fn r6_venue_identity() {
    r6_partition(ChildWindow::ChangedQty, false, false);
}

fn r6_isolate(same: bool, reassign: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            external(&state);
            let rows = |status| vec![(42, status), (43, status)];
            set_slice(&state, "0.0015");
            let child = {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(rows("activated"));
                p.history_offset_ms = Some(2000);
                p.executed_by_id.insert(42, "0.001");
                p.slices.truncate(1);
                p.slices[0].clone()
            };
            *state.current_qty.lock().unwrap() = Some("0.001");
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(!ctx.risk_gate().reconcile_blocking());
            let manager = ctx.nuke_manager();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows_after_cancel = Some(rows("terminated"));
                if reassign {
                    p.slices[0]["twapId"] = json!(43);
                }
                if same {
                    p.slices.push(child.clone());
                }
                p.slices.push(Value::Null);
            }
            let first = manager.execute_nuke(true, true, None).await.unwrap();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(rows("activated"));
                p.rows_after_cancel = Some(rows("terminated"));
                p.slices = vec![child];
            }
            let pending = ctx.risk_gate().reconcile_blocking();
            let retry = manager.execute_nuke(true, false, None).await.unwrap();
            let rec = ctx.reconcile_account_recovery().await;
            assert!(
                first.latched && first.verified_at_ms.is_none() && first.close_attempts.is_empty()
            );
            assert!(
                first
                    .failure_reasons
                    .iter()
                    .any(|r| r.contains("Malformed Hyperliquid TWAP slice fills"))
            );
            if !reassign {
                assert_eq!(first.state, HaltedForManualReview);
                rec.unwrap();
                assert_recovered_cancel(&ctx, &retry, pending).await;
                assert!(!ctx.risk_gate().reconcile_blocking());
                return Ok(());
            }
            for r in [&first, &retry] {
                assert_disputed_cancel(r, 42);
                assert_disputed_cancel(r, 43);
            }
            assert!(rec.is_err() && ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn r6_reassigned_child_on_failed_read() {
    r6_isolate(false, true);
}
#[test]
fn r6_identity_joint_bad() {
    r6_isolate(true, true);
}
#[test]
fn r6_identity_plain_bad() {
    r6_isolate(false, false);
}

// R4: use the real zero-target sweep and account recovery for both scopes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Evidence {
    Zero,
    Side,
    Amount,
    Reduce,
    Minutes,
    Random,
    DifferentShape,
    OtherCoin,
    DifferentStart,
    KnownStart,
    Drop,
    Reversed,
    SameTime,
    Increase,
    Known,
    Duplicate,
    Replay,
    OlderHigher,
    DiscardedHigher,
}

#[derive(Clone, Copy, Debug)]
enum ReadAt {
    Discovery,
    Preflight,
    Final,
}

fn set_evidence(p: &mut MockPlans, case: Evidence) {
    use Evidence::*;
    let start = p.start.unwrap();
    p.rows = Some(vec![(42, "terminated")]);
    p.history_offset_ms = Some(20);
    p.history_field = None;
    p.history_row = None;
    p.executed = None;
    p.reduction = false;
    p.starts.insert(42, start);
    match case {
        Zero => {}
        Side => p.history_field = Some(("side", json!("A"))),
        Amount => p.history_field = Some(("sz", json!("0.003"))),
        Reduce => p.history_field = Some(("reduceOnly", json!(true))),
        Minutes => p.history_field = Some(("minutes", json!(10))),
        Random => p.history_field = Some(("randomize", json!(true))),
        DifferentShape => p.reduction = true,
        OtherCoin => p.history_field = Some(("coin", json!("ETH"))),
        DifferentStart | KnownStart => {
            p.starts.insert(42, start + 1);
        }
        Known => p.executed = Some("0.001"),
        Replay | OlderHigher => {
            p.history_offset_ms = Some(10);
            if case == OlderHigher {
                p.executed = Some("0.001");
            }
        }
        Drop | Reversed | SameTime | Increase | Duplicate | DiscardedHigher => {
            p.rows = Some(vec![(42, "terminated"); 2]);
            match case {
                Drop | Reversed => {
                    p.history_row = Some((usize::from(case == Reversed), 10, "0.001"))
                }
                SameTime => p.history_row = Some((1, 20, "0.001")),
                Increase => {
                    p.history_row = Some((1, 10, "0"));
                    p.executed = Some("0.001");
                }
                DiscardedHigher => {
                    // Both rows agree, but the losing row refutes the prior zero at +20.
                    p.history_row = Some((1, 10, "0.001"));
                    p.history_offset_ms = Some(30);
                    p.executed = Some("0.001");
                }
                Duplicate => {}
                _ => unreachable!(),
            }
        }
    }
}

fn check_evidence(scoped: bool, at: ReadAt, case: Evidence) {
    use Evidence::*;
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            place(&ctx, &state, BUY).await;
            if case == KnownStart {
                ctx.reconcile_account_recovery().await.unwrap();
            }
            let manager = ctx.nuke_manager();
            let sweep = manager.execute_nuke(!scoped, true, scoped.then_some(id));
            *state.twap_reads.lock().unwrap() = Some(vec![]);
            let report = if matches!(at, ReadAt::Discovery) {
                set_evidence(&mut state.native_twap.lock().unwrap(), case);
                sweep.await
            } else {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let (resume, wait) = tokio::sync::oneshot::channel();
                {
                    let mut p = state.native_twap.lock().unwrap();
                    set_evidence(&mut p, Zero);
                    if matches!(at, ReadAt::Preflight) {
                        p.slice_pause = Some((tx, wait));
                    } else if scoped {
                        *state.dex.scoped_pause.lock().unwrap() = Some((tx, wait));
                    } else {
                        p.pause = Some((tx, wait));
                    }
                }
                tokio::join!(sweep, async {
                    timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                    let prior = state
                        .twap_reads
                        .lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .iter()
                        .filter(|r| r[0] == "twapHistory")
                        .count();
                    assert_eq!(
                        prior,
                        if matches!(at, ReadAt::Preflight) {
                            1
                        } else {
                            2
                        }
                    );
                    set_evidence(&mut state.native_twap.lock().unwrap(), case);
                    resume.send(()).unwrap();
                })
                .0
            }
            .unwrap();
            let valid = matches!(case, Zero | DifferentStart | Duplicate | Replay);
            assert_eq!(
                report.state,
                if valid {
                    CompletedLatched
                } else {
                    HaltedForManualReview
                },
                "{case:?} {at:?} scoped={scoped} {report:?}"
            );
            assert!(report.latched);
            assert_eq!(report.verified_at_ms.is_some(), valid);
            assert_eq!(report.failure_reasons.is_empty(), valid);
            assert!(report.canceled_orders.is_empty() && report.close_attempts.is_empty());
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
            // A nonzero first cumulative still needs independent fills.
            // At a later check that same row refutes the earlier zero.
            let contradicted =
                !valid && !(matches!(at, ReadAt::Discovery) && matches!(case, Known | Increase));
            if contradicted {
                // Clean rereads cannot release a contradicted reservation.
                set_evidence(&mut state.native_twap.lock().unwrap(), Zero);
            }
            for _ in 0..2 {
                let recovery = ctx.reconcile_account_recovery().await;
                assert_eq!(recovery.is_ok(), valid, "{case:?} {at:?} {recovery:?}");
                if contradicted {
                    let reason = recovery.unwrap_err();
                    assert!(
                        reason.contains("Contradictory TWAP evidence for 42"),
                        "{case:?} {at:?} {reason}"
                    );
                }
                let risk = ctx.risk_gate().status();
                assert_eq!(risk.open_orders_count, usize::from(!valid));
                assert_eq!(
                    risk.total_open_notional,
                    if valid {
                        Decimal::ZERO
                    } else {
                        Decimal::from(103)
                    }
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

macro_rules! evidence_cases {
    ($($name:ident, $scoped:literal, $case:ident;)*) => {
        $(
            #[test]
            fn $name() {
                check_evidence($scoped, ReadAt::Discovery, Evidence::$case);
            }
        )*
    };
}

evidence_cases! {
    audit_control, false, Zero;
    audit_single, false, Known;
    audit_drop, false, Drop;
    audit_reversed, false, Reversed;
    audit_side, false, Side;
    cross_twap_0_zero, false, Zero;
    cross_twap_0_side, false, Side;
    cross_twap_0_different_start, false, DifferentStart;
    cross_twap_0_other_coin, false, OtherCoin;
    cross_twap_0_different_shape, false, DifferentShape;
    cross_twap_0_dup, false, Reversed;
    cross_twap_0_same_time, false, SameTime;
    cross_twap_0_increase, false, Increase;
    cross_twap_0_known, false, Known;
    cross_twap_0_amount, false, Amount;
    cross_twap_0_reduce, false, Reduce;
    cross_twap_0_minutes, false, Minutes;
    cross_twap_0_random, false, Random;
    cross_twap_0_known_start, false, KnownStart;
    cross_twap_1_zero, true, Zero;
    cross_twap_1_side, true, Side;
    cross_twap_1_different_start, true, DifferentStart;
    cross_twap_1_other_coin, true, OtherCoin;
    cross_twap_1_different_shape, true, DifferentShape;
    cross_twap_1_dup, true, Reversed;
    cross_twap_1_same_time, true, SameTime;
    cross_twap_1_increase, true, Increase;
    cross_twap_1_known, true, Known;
    cross_twap_1_amount, true, Amount;
    cross_twap_1_reduce, true, Reduce;
    cross_twap_1_minutes, true, Minutes;
    cross_twap_1_random, true, Random;
    cross_twap_1_known_start, true, KnownStart;
}

#[test]
fn zero_target_preflight_and_final_recheck_parent_evidence() {
    use Evidence::*;
    for at in [ReadAt::Preflight, ReadAt::Final] {
        for scoped in [false, true] {
            for case in [
                Side,
                Amount,
                Reduce,
                Minutes,
                Random,
                OtherCoin,
                DifferentShape,
                Zero,
                KnownStart,
                Drop,
                Reversed,
                Known,
                OlderHigher,
                DiscardedHigher,
                Duplicate,
                Replay,
            ] {
                check_evidence(scoped, at, case);
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum FirstRead {
    Account,
    Btc,
    Recovery,
}

fn assert_local_risk(ctx: &LiveNodeContext, reserved: bool) {
    let risk = ctx.risk_gate().status();
    assert_eq!(risk.open_orders_count, usize::from(reserved));
    assert_eq!(
        risk.total_open_notional,
        if reserved {
            Decimal::from(103)
        } else {
            Decimal::ZERO
        }
    );
}

fn check_first_start(first: FirstRead, shift: i64, valid: bool, repeat: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let before = get_atomic_clock_realtime().get_time_ms();
            place(&ctx, &state, BUY).await;
            let after = get_atomic_clock_realtime().get_time_ms();
            let start = {
                let mut p = state.native_twap.lock().unwrap();
                let accepted = p.starts[&42];
                assert!((before..=after).contains(&accepted));
                let reported = accepted.checked_add_signed(shift).unwrap();
                if !valid {
                    assert!(reported + 20 < before || reported > after + 3_600_000);
                }
                set_evidence(&mut p, Evidence::Zero);
                p.starts.insert(42, reported);
                accepted
            };
            assert_local_risk(&ctx, true);
            if matches!(first, FirstRead::Recovery) {
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), valid, "{first:?} {shift} {result:?}");
                assert_local_risk(&ctx, !valid);
            } else {
                let all = matches!(first, FirstRead::Account);
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(all, true, (!all).then_some(id))
                    .await
                    .unwrap();
                assert_eq!(
                    report.state,
                    if valid {
                        CompletedLatched
                    } else {
                        HaltedForManualReview
                    },
                    "{first:?} {shift} {report:?}"
                );
                assert!(
                    report.latched
                        && report.canceled_orders.is_empty()
                        && report.close_attempts.is_empty()
                );
                assert_eq!(report.verified_at_ms.is_some(), valid);
                assert_eq!(report.failure_reasons.is_empty(), valid);
                // A certified, zero-execution terminal plan retires under
                // the emergency latch. An invalid start retains its hold.
                assert_local_risk(&ctx, !valid);
            }
            if !valid {
                if repeat {
                    for _ in 0..2 {
                        assert!(ctx.reconcile_account_recovery().await.is_err());
                        assert_local_risk(&ctx, true);
                    }
                }
                state.native_twap.lock().unwrap().starts.insert(42, start);
            }
            for _ in 0..2 {
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), valid, "{first:?} {shift} {result:?}");
                if !valid {
                    assert!(
                        result
                            .unwrap_err()
                            .contains("Contradictory TWAP evidence for 42")
                    );
                    assert!(ctx.risk_gate().reconcile_blocking());
                }
                assert_local_risk(&ctx, !valid);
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
fn b80_old_first_all() {
    for shift in [-86_400_000, 86_400_000] {
        check_first_start(FirstRead::Account, shift, false, true);
    }
}

#[test]
fn b80_old_first_btc() {
    for shift in [-86_400_000, 86_400_000] {
        check_first_start(FirstRead::Btc, shift, false, true);
    }
}

#[test]
fn b80_old_first_normal() {
    for shift in [-86_400_000, 86_400_000] {
        check_first_start(FirstRead::Recovery, shift, false, true);
    }
}

#[test]
fn b80_first_plus_one() {
    for first in [FirstRead::Account, FirstRead::Btc, FirstRead::Recovery] {
        check_first_start(first, 1, true, false);
    }
}

#[test]
fn b80_compare_first_windows() {
    for first in [FirstRead::Account, FirstRead::Btc, FirstRead::Recovery] {
        // Immediately restore the real start after the initial read.
        for (shift, valid) in [
            (-1, true),
            (1, true),
            (-86_400_000, false),
            (86_400_000, false),
        ] {
            check_first_start(first, shift, valid, false);
        }
    }
}

fn check_active_replay(series: [u64; 5]) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            for ms in series {
                state.native_twap.lock().unwrap().history_offset_ms = Some(ms);
                let result = ctx.reconcile_account_recovery().await;
                assert!(result.is_ok(), "{series:?} at +{ms}: {result:?}");
                assert!(!ctx.risk_gate().reconcile_blocking());
                assert_local_risk(&ctx, true);
                query_account_twaps(&ctx).await;
                assert!(!ctx.risk_gate().reconcile_blocking());
                assert_local_risk(&ctx, true);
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
fn b80_active_replay() {
    check_active_replay([10, 30, 20, 20, 30]);
}

#[test]
fn b80_time_controls() {
    check_active_replay([30, 20, 10, 20, 30]);
    check_active_replay([10, 20, 30, 30, 30]);
}

async fn verify_active_child(ctx: &LiveNodeContext, state: &MockLiveState, child_ms: u64) -> u64 {
    ready(ctx).await;
    place(ctx, state, BUY).await;
    set_slice(state, "0.0015");
    *state.current_qty.lock().unwrap() = Some("0.001");
    let start = {
        let mut p = state.native_twap.lock().unwrap();
        let start = p.starts[&42];
        p.slices.truncate(1);
        p.slices[0]["fill"]["time"] = json!(start + child_ms);
        p.history_offset_ms = Some(10);
        start
    };
    ctx.reconcile_account_recovery().await.unwrap();
    assert!(!ctx.risk_gate().reconcile_blocking());
    assert_local_risk(ctx, true);
    {
        let mut p = state.native_twap.lock().unwrap();
        p.executed = Some("0.001");
        p.history_offset_ms = Some(30);
    }
    ctx.reconcile_account_recovery().await.unwrap();
    assert!(!ctx.risk_gate().reconcile_blocking());
    assert_local_risk(ctx, true);
    start
}

#[derive(Clone, Copy)]
enum ActiveRead {
    Query(u64),
    Monitor(u64),
}

fn check_child_replay(child_ms: u64, steps: &'static [ActiveRead]) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            let start = verify_active_child(&ctx, &state, child_ms).await;
            for &step in steps {
                let (ActiveRead::Query(offset) | ActiveRead::Monitor(offset)) = step;
                state.native_twap.lock().unwrap().history_offset_ms = Some(offset);
                *state.twap_reads.lock().unwrap() = Some(vec![]);
                match step {
                    ActiveRead::Query(_) => query_account_twaps(&ctx).await,
                    ActiveRead::Monitor(_) => {
                        let handle = ctx
                            .venue
                            .adapter
                            .as_ref()
                            .unwrap()
                            .execution_handle()
                            .unwrap();
                        let rows = history(&state, &json!(handle.account_address));
                        let entered = Arc::new(tokio::sync::Notify::new());
                        let release = Arc::new(tokio::sync::Notify::new());
                        state.native_twap.lock().unwrap().history_barrier =
                            Some((entered.clone(), release.clone()));
                        state.settlement.send_replace(json!([{
                            "channel":"user","data":{"twapHistory":rows}
                        }]));
                        timeout(Duration::from_secs(8), entered.notified())
                            .await
                            .unwrap();
                        release.notify_one();
                        // HTTP records the response before writing it. Check
                        // throughout delivery, before a retry can reopen the gate.
                        for _ in 0..6 {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            assert!(!ctx.risk_gate().reconcile_blocking());
                        }
                    }
                }
                assert!(
                    !ctx.risk_gate().reconcile_blocking(),
                    "child +{child_ms}, parent +{offset}"
                );
                assert_local_risk(&ctx, true);
                let reads = state.twap_reads.lock().unwrap().take().unwrap();
                let raw = &reads.iter().find(|r| r[0] == "twapHistory").unwrap()[1][0];
                assert_eq!(raw["time"], start + offset);
                assert_eq!(raw["state"]["executedSz"], "0.001");
            }
            open_limit(&ctx, "0.001").await.unwrap();
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn r80_min_late() {
    use ActiveRead::Query;
    check_child_replay(50, &[Query(30)]);
    check_child_replay(50, &[Query(20), Query(30), Query(20)]);
}

#[test]
fn r80_min_early() {
    use ActiveRead::Query;
    check_child_replay(5, &[Query(30)]);
    check_child_replay(30, &[Query(30), Query(20)]);
}

#[test]
fn r80_min_monitor() {
    use ActiveRead::{Monitor, Query};
    check_child_replay(50, &[Monitor(30)]);
    check_child_replay(50, &[Query(30), Monitor(20), Query(20)]);
    check_child_replay(5, &[Query(30), Monitor(20)]);
}

#[test]
fn r80_verified_child_does_not_mask_a_new_fill_or_a_dispute() {
    for change in ["child", "regression", "identity"] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                let start = verify_active_child(&ctx, &state, 50).await;
                if change == "child" {
                    set_slice(&state, "0.0015");
                    let mut p = state.native_twap.lock().unwrap();
                    p.slices[0]["fill"]["time"] = json!(start + 50);
                    p.slices[1]["fill"]["time"] = json!(start + 60);
                } else {
                    let mut p = state.native_twap.lock().unwrap();
                    p.history_offset_ms = Some(40);
                    if change == "regression" {
                        p.executed = Some("0");
                    } else {
                        p.starts.insert(42, start + 1);
                    }
                }
                query_account_twaps(&ctx).await;
                assert!(ctx.risk_gate().reconcile_blocking(), "{change}");
                assert_eq!(
                    open_limit(&ctx, "0.001").await.unwrap_err(),
                    "recovery_in_progress"
                );
                assert_local_risk(&ctx, true);
                if change == "child" {
                    *state.current_qty.lock().unwrap() = Some("0.0015");
                    ctx.reconcile_account_recovery().await.unwrap();
                    assert!(!ctx.risk_gate().reconcile_blocking());
                } else {
                    {
                        let mut p = state.native_twap.lock().unwrap();
                        p.executed = Some("0.001");
                        p.starts.insert(42, start);
                    }
                    assert!(ctx.reconcile_account_recovery().await.is_err());
                    assert!(ctx.risk_gate().reconcile_blocking());
                }
                assert_local_risk(&ctx, true);
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

// A malformed history response can arrive after venue acceptance, before
// the host knows which ID belongs to the serialized submission.
async fn with_paused_ack(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    during: impl Future<Output = ()>,
) {
    let (entered, accepted) = tokio::sync::oneshot::channel();
    let (resume, wait) = tokio::sync::oneshot::channel();
    state.native_twap.lock().unwrap().ack_pause = Some((entered, wait));
    // The bounded join owns resume. Cancellation, timeout or unwinding drops
    // the sender, which also releases the mock WS handler.
    timeout(Duration::from_secs(5), async {
        tokio::join!(place(ctx, state, BUY), async move {
            accepted.await.unwrap();
            during.await;
            drop(resume);
        });
    })
    .await
    .unwrap();
}

#[derive(Clone, Copy)]
enum DisputeAt {
    BeforeAck,
    BeforeAckWithReread,
    AfterAck,
}

fn check_disputed_ids(ids: &'static [u64], scoped: bool, at: DisputeAt) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let read = async {
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(ids.iter().map(|&id| (id, "activated")).collect());
                    p.executed = Some("0.003");
                    p.history_offset_ms = Some(10);
                }
                let query = Command::parse_repl("query twap 42").unwrap();
                let error = ctx.execute_manual_command(&query, None).await.unwrap_err();
                assert_eq!(error.code, "venue_snapshot_invalid");
                assert!(error.message.contains("Invalid TWAP market or quantities"));
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(42, "activated")]);
                    p.executed = Some("0");
                    p.history_offset_ms = Some(20);
                    p.terminate_on_cancel = true;
                }
                if matches!(at, DisputeAt::BeforeAckWithReread) {
                    query_account_twaps(&ctx).await;
                }
            };
            if matches!(at, DisputeAt::AfterAck) {
                place(&ctx, &state, BUY).await;
                read.await;
            } else {
                with_paused_ack(&ctx, &state, read).await;
            }
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let report = ctx
                .nuke_manager()
                .execute_nuke(!scoped, true, scoped.then_some(id))
                .await
                .unwrap();
            assert_eq!(report.state, HaltedForManualReview, "{report:?}");
            assert!(
                report.latched
                    && report.verified_at_ms.is_none()
                    && report.close_attempts.is_empty()
            );
            assert_eq!(report.canceled_orders.len(), 1);
            let order = &report.canceled_orders[0];
            assert_eq!(order.venue_order_id.as_deref(), Some("twap:42"));
            if ids.contains(&42) {
                assert_disputed_cancel(&report, 42);
            } else {
                assert_eq!(order.status, "canceled");
                assert!(order.message.is_none());
            }
            assert_local_risk(&ctx, true);
            for _ in 0..2 {
                assert!(ctx.reconcile_account_recovery().await.is_err());
                assert_local_risk(&ctx, true);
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
fn r80_two_before() {
    check_disputed_ids(&[41, 42], false, DisputeAt::BeforeAck);
}

#[test]
fn r80_two_reversed() {
    check_disputed_ids(&[42, 41], true, DisputeAt::BeforeAck);
}

#[test]
fn r80_two_before_then_good() {
    check_disputed_ids(&[41, 42], false, DisputeAt::BeforeAckWithReread);
    check_disputed_ids(&[44, 42, 41, 40], true, DisputeAt::BeforeAckWithReread);
}

#[test]
fn r80_two_after() {
    check_disputed_ids(&[41, 42], false, DisputeAt::AfterAck);
}

#[test]
fn r80_two_higher() {
    check_disputed_ids(&[42, 44], false, DisputeAt::BeforeAck);
}

#[test]
fn r80_two_only_self() {
    check_disputed_ids(&[42], false, DisputeAt::BeforeAck);
}

#[test]
fn r80_two_only_other() {
    check_disputed_ids(&[41], false, DisputeAt::BeforeAck);
    check_disputed_ids(&[41, 44], true, DisputeAt::BeforeAckWithReread);
}

mod late_cancel {
    use super::*;
    use tokio::sync::Notify;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Receipt {
        Ack,
        Rejected,
        Missing,
        Delayed,
    }

    // Observe actual adapter posts, independently of the audit fields. The
    // shared mock counts cancels but always acknowledges them immediately.
    #[derive(Default)]
    struct Wire {
        actions: Mutex<Vec<Value>>,
        posted: Notify,
        release: Notify,
    }

    async fn intercept(
        upstream: SocketAddr,
        wire: Arc<Wire>,
        receipt: Receipt,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let wire = wire.clone();
                tokio::spawn(async move {
                    let Ok(mut client) = accept_async(stream).await else {
                        return;
                    };
                    let (mut server, _) =
                        tokio_tungstenite::connect_async(format!("ws://{upstream}/ws"))
                            .await
                            .unwrap();
                    loop {
                        tokio::select! {
                            request = client.next() => {
                                let Some(Ok(msg)) = request else { break };
                                if let Message::Text(text) = &msg
                                    && let Ok(frame) = serde_json::from_str::<Value>(text)
                                    && let Some(action) = frame.pointer("/request/payload/action")
                                    && action["type"] == "twapCancel"
                                {
                                    wire.actions.lock().unwrap().push(action.clone());
                                    wire.posted.notify_one();
                                }
                                if server.send(msg).await.is_err() { break; }
                            }
                            response = server.next() => {
                                let Some(Ok(mut msg)) = response else { break };
                                if let Message::Text(text) = &msg
                                    && let Ok(mut frame) = serde_json::from_str::<Value>(text)
                                    && let Some(reply) = frame.pointer_mut("/data/response/payload/response")
                                    && reply["type"] == "twapCancel"
                                {
                                    match receipt {
                                        Receipt::Ack => {}
                                        Receipt::Missing => continue,
                                        Receipt::Delayed => wire.release.notified().await,
                                        Receipt::Rejected => {
                                            reply["data"]["status"] = json!({"error":"cancel rejected"});
                                            msg = Message::Text(frame.to_string().into());
                                        }
                                    }
                                }
                                if client.send(msg).await.is_err() { break; }
                            }
                        }
                    }
                });
            }
        });
        (addr, task)
    }

    async fn unknown(ctx: &LiveNodeContext, state: &MockLiveState, nuke: bool) {
        ready(ctx).await;
        state.native_twap.lock().unwrap().rows = Some(vec![]);
        let err = ctx
            .execute_manual_command(&Command::parse_repl(BUY).unwrap(), None)
            .await
            .unwrap_err();
        assert_eq!(err.code, "twap_order_outcome_unknown");
        if nuke {
            let report = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            assert!(report.canceled_orders.is_empty());
            assert!(
                report
                    .failure_reasons
                    .iter()
                    .any(|r| r.contains("TWAP submission"))
            );
            halted(ctx);
        }
        assert_eq!(state.native_twap.lock().unwrap().cancels, 0);
        assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
        assert_eq!(ctx.risk_gate().status().open_orders_count, 1);
    }

    fn halted(ctx: &LiveNodeContext) {
        let report = ctx.latest_nuke_report().unwrap();
        assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
        assert!(report.latched && report.verified_at_ms.is_none());
        assert!(ctx.risk_gate().is_paused() && ctx.risk_gate().emergency_latched());
    }

    async fn check_audit(ctx: &LiveNodeContext, outcome: &str) {
        let events = timeout(Duration::from_secs(5), async {
            loop {
                let events = fs::read_to_string(ctx.execution.audit_log.path())
                    .unwrap()
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .filter(|e| e["event"] == "native_twap")
                    .collect::<Vec<_>>();
                if events.iter().any(|e| e["action"] == outcome) {
                    break events;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("missing recovery cancel outcome");
        assert_eq!(
            events
                .iter()
                .map(|e| e["action"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "submit",
                "unknown",
                "recovered",
                "recovery_cancel_pending",
                outcome
            ]
        );
        assert!(events[0]["attempt_id"].is_string());
        for (i, event) in events.iter().enumerate() {
            assert_eq!(event["attempt_id"], events[0]["attempt_id"]);
            assert_eq!(event["instrument_id"], "BTC-USD-PERP.HYPERLIQUID");
            if i >= 2 {
                assert_eq!(event["twap_id"], 42);
            }
        }
    }

    fn with_host(
        dir: &TempDir,
        receipt: Receipt,
        check: impl AsyncFnOnce(LiveNodeContext, Arc<MockLiveState>, Arc<Wire>) -> anyhow::Result<()>
        + Send
        + 'static,
    ) {
        let dir = dir.path().to_owned();
        run_isolated_local_test(move || async move {
            // Use the same loopback HTTP and WS services with a short post
            // deadline and an explicit per-test audit sink.
            let state = Arc::new(MockLiveState {
                exit_seen: Default::default(),
                resubscribed: Default::default(),
                unified: Default::default(),
                mark_cents: Default::default(),
                spot_reads: Default::default(),
                settlement: tokio::sync::watch::channel(Value::Null).0,
                btc_quote: tokio::sync::watch::channel((50_000, 0)).0,
                btc_book: tokio::sync::watch::channel((50_000, 0)).0,
                btc_l2_subscriptions: AtomicUsize::new(0),
                btc_mark: tokio::sync::watch::channel(50_000).0,
                book_reads: AtomicUsize::new(0),
                rest_book_override: Mutex::default(),
                charge_taker: std::sync::atomic::AtomicBool::new(false),
                fill_both_legs: std::sync::atomic::AtomicBool::new(false),
                clearinghouse_time_ms: Mutex::default(),
                ioc_time_ms: AtomicU64::new(1_700_000_000_000),
                next_oid: AtomicU64::new(90_000),
                dex: MockDexSweep::default(),
                order_snapshots: AtomicUsize::new(0),
                missing_order: AtomicUsize::new(0),
                status_reads: AtomicUsize::new(0),
                history_reads: AtomicUsize::new(0),
                native_twap: Mutex::default(),
                twap_reads: Mutex::default(),
                current_qty: std::sync::Mutex::new(None),
                report_flat: tokio::sync::Notify::new(),
                spread: AtomicU64::new(1),
                entry_price: Mutex::new("50000"),
                claimed_fill: tokio::sync::watch::channel(Value::Null).0,
            });
            let (http_addr, http_task) = spawn_minimal_mock_http(None, false, state.clone()).await;
            let (ws_addr, ws_task) = spawn_minimal_mock_ws(Arc::clone(&state)).await;
            let wire = Arc::new(Wire::default());
            let (proxy_addr, proxy) = intercept(ws_addr, wire.clone(), receipt).await;
            let account_id = AccountId::from("HYPERLIQUID-001");
            let host = LiveNodeHost::build_async(LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-A2A-LIVE"),
                venue: Venue::from("HYPERLIQUID"),
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: HyperliquidLiveOptions {
                    account_id: Some(account_id),
                    base_url_http: Some(format!("http://{http_addr}/info")),
                    base_url_ws: Some(format!("ws://{proxy_addr}/ws")),
                    base_url_exchange: Some(format!("http://{http_addr}/exchange")),
                    normalize_prices: true,
                    include_builder_attribution: false,
                    ws_post_timeout_secs: 2,
                    ..HyperliquidLiveOptions::default()
                },
                credentials: Some(VenueCredentials {
                    api_secret: TEST_PRIVATE_KEY.to_owned(),
                    api_key: None,
                    account_address: None,
                    vault_address: None,
                }),
                risk_config_store: Some(velo_storage::RiskConfigStore::new(dir.join("risk.json"))),
                audit_log: Some(velo_storage::AuditLog::open(dir.join("audit.jsonl")).unwrap()),
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            })
            .await
            .unwrap();
            host.run_hosted(move |ctx| check(ctx, state, wire))
                .await
                .unwrap();
            proxy.abort();
            http_task.abort();
            ws_task.abort();
        });
    }

    fn recovered_case(receipt: Receipt) {
        with_host(
            &TempDir::new().unwrap(),
            receipt,
            async move |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                let instrument = ctx.resolve_instrument("BTC").unwrap().id();
                let reservation = || {
                    ctx.risk_gate()
                        .close_reservations(instrument, OrderSide::Buy)
                };
                let original = reservation()[0].client_order_id;
                let protected = || {
                    halted(&ctx);
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
                    assert_eq!(ctx.risk_gate().status().open_orders_count, 1);
                    assert_eq!(
                        ctx.risk_gate().status().total_open_notional,
                        Decimal::from(103)
                    );
                    assert_eq!(reservation()[0].client_order_id, original);
                };
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                recover_when_stable(&ctx).await.unwrap();
                protected();
                timeout(Duration::from_secs(3), async {
                    while state.native_twap.lock().unwrap().cancels == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("no post-recovery cancel after emergency");
                let outcome = match receipt {
                    Receipt::Ack | Receipt::Delayed => "recovery_cancel_acknowledged",
                    Receipt::Rejected => "recovery_cancel_failed",
                    Receipt::Missing => "recovery_cancel_unconfirmed",
                };
                if receipt != Receipt::Delayed {
                    check_audit(&ctx, outcome).await;
                }
                recover_when_stable(&ctx).await.unwrap();
                protected();
                state.native_twap.lock().unwrap().rows = Some(vec![]);
                recover_when_stable(&ctx).await.unwrap();
                protected();
                end_parent(&state, "0");
                recover_when_stable(&ctx).await.unwrap();
                if receipt == Receipt::Delayed {
                    wire.release.notify_one();
                    check_audit(&ctx, outcome).await;
                }
                assert_eq!(state.native_twap.lock().unwrap().cancels, 1);
                assert_eq!(
                    *wire.actions.lock().unwrap(),
                    [json!({"type":"twapCancel","a":0,"t":42})]
                );
                assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
                assert_eq!(ctx.risk_gate().status().open_orders_count, 0);
                halted(&ctx);
                Ok(())
            },
        );
    }

    #[test]
    fn audit_unacked() {
        recovered_case(Receipt::Ack);
    }

    #[test]
    fn rejected_stays_protected() {
        recovered_case(Receipt::Rejected);
    }

    #[test]
    fn lost_receipt_stays_protected() {
        recovered_case(Receipt::Missing);
    }

    #[test]
    fn late_ack_cannot_resurrect_a_committed_terminal() {
        recovered_case(Receipt::Delayed);
    }

    async fn no_cancel(
        ctx: &LiveNodeContext,
        state: &MockLiveState,
        wire: &Wire,
        unresolved: u32,
        holds: usize,
    ) {
        for _ in 0..2 {
            recover_when_stable(ctx).await.unwrap();
            tokio::task::yield_now().await;
            assert_eq!(ctx.recovery_status().native_unconfirmed_count, unresolved);
            assert_eq!(ctx.risk_gate().status().open_orders_count, holds);
        }
        assert!(wire.actions.lock().unwrap().is_empty());
        assert_eq!(state.native_twap.lock().unwrap().cancels, 0);
    }

    #[test]
    fn ambiguous_even_if_only_one_candidate_remains_visible() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                state.native_twap.lock().unwrap().rows =
                    Some(vec![(42, "activated"), (43, "activated")]);
                no_cancel(&ctx, &state, &wire, 1, 3).await;
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                no_cancel(&ctx, &state, &wire, 1, 3).await;
                halted(&ctx);
                Ok(())
            },
        );
    }

    #[test]
    fn disputed_candidate_is_not_authorized_by_a_clean_reread() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                *state.current_qty.lock().unwrap() = Some("malformed");
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                assert!(ctx.reconcile_account_recovery().await.is_err());
                *state.current_qty.lock().unwrap() = None;
                state.native_twap.lock().unwrap().sides.insert(42, "A");
                let err = ctx.reconcile_account_recovery().await.unwrap_err();
                assert!(err.contains("Conflicting TWAP identity 42"), "{err}");
                state.native_twap.lock().unwrap().sides.clear();
                no_cancel(&ctx, &state, &wire, 1, 2).await;
                halted(&ctx);
                Ok(())
            },
        );
    }

    #[test]
    fn outside_dispatch_window_stays_external() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                {
                    let mut plans = state.native_twap.lock().unwrap();
                    let start = plans.start.unwrap() - 60_000;
                    plans.starts.insert(42, start);
                    plans.rows = Some(vec![(42, "activated")]);
                }
                no_cancel(&ctx, &state, &wire, 1, 2).await;
                halted(&ctx);
                Ok(())
            },
        );
    }

    #[test]
    fn second_candidate_while_cancel_waits_for_the_account_lock() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                recover_when_stable(&ctx).await.unwrap();
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                ctx.reconcile_account_recovery().await.unwrap();
                // Enter a second recovery before yielding to the queued cancel.
                state.native_twap.lock().unwrap().rows =
                    Some(vec![(42, "activated"), (43, "activated")]);
                no_cancel(&ctx, &state, &wire, 1, 2).await;
                check_audit(&ctx, "recovery_cancel_withheld").await;
                halted(&ctx);
                Ok(())
            },
        );
    }

    #[test]
    fn terminal_at_binding_needs_no_cancel() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                end_parent(&state, "0");
                no_cancel(&ctx, &state, &wire, 0, 0).await;
                halted(&ctx);
                Ok(())
            },
        );
    }

    #[test]
    fn ordinary_recovery_preserves_the_active_plan() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, false).await;
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                no_cancel(&ctx, &state, &wire, 0, 1).await;
                assert!(ctx.latest_nuke_report().is_none());
                Ok(())
            },
        );
    }

    #[test]
    fn restart_cannot_inherit_the_prior_attempt() {
        // Rebuild the host with the same account, risk store, audit log and
        // venue start time, but no in-memory evidence from the prior run.
        let dir = TempDir::new().unwrap();
        let (send, start) = std_mpsc::channel();
        with_host(&dir, Receipt::Ack, async move |ctx, state, _| {
            unknown(&ctx, &state, true).await;
            send.send(state.native_twap.lock().unwrap().start.unwrap())
                .unwrap();
            Ok(())
        });
        let start = start.try_recv().unwrap();
        with_host(&dir, Receipt::Ack, async move |ctx, state, wire| {
            ready(&ctx).await;
            state.native_twap.lock().unwrap().start = Some(start);
            no_cancel(&ctx, &state, &wire, 0, 1).await;
            Ok(())
        });
    }

    fn check_wire(wire: &Wire, state: &MockLiveState, ids: &[u64]) {
        let actions = wire.actions.lock().unwrap();
        assert_eq!(state.native_twap.lock().unwrap().cancels, ids.len());
        assert_eq!(
            *actions,
            ids.iter()
                .map(|id| json!({"type":"twapCancel","a":0,"t":id}))
                .collect::<Vec<_>>()
        );
    }

    async fn confirm_swept(ctx: &LiveNodeContext, state: &MockLiveState, wire: &Wire) {
        check_wire(wire, state, &[42]);
        for step in 1..=2 {
            recover_when_stable(ctx).await.unwrap();
            // Wait for a decision by the queued task, including when no
            // second request should reach the socket.
            check_audit(ctx, "recovery_cancel_already_attempted").await;
            check_wire(wire, state, &[42]);
            halted(ctx);
            let risk = ctx.risk_gate().status();
            assert_eq!(risk.open_orders_count, 1);
            assert_eq!(risk.total_open_notional, Decimal::from(103));
            assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
            println!("L9 RECOVERY {step} wire={:?}", wire.actions.lock().unwrap());
        }
        state.native_twap.lock().unwrap().rows = Some(vec![]);
        recover_when_stable(ctx).await.unwrap();
        assert_eq!(ctx.risk_gate().status().open_orders_count, 1);
        assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
        end_parent(state, "0");
        recover_when_stable(ctx).await.unwrap();
        assert_eq!(ctx.risk_gate().status().open_orders_count, 0);
        assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
        check_wire(wire, state, &[42]);
        halted(ctx);
    }

    fn l9_visible_case(receipt: Receipt, scoped: bool) {
        with_host(
            &TempDir::new().unwrap(),
            receipt,
            async move |ctx, state, wire| {
                unknown(&ctx, &state, false).await;
                let scope = scoped.then(|| ctx.resolve_instrument("BTC").unwrap().id());
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(!scoped, true, scope)
                    .await
                    .unwrap();
                halted(&ctx);
                assert_eq!(report.canceled_orders.len(), 1);
                let order = &report.canceled_orders[0];
                assert_eq!(order.venue_order_id.as_deref(), Some("twap:42"));
                assert_eq!(order.status, "unconfirmed");
                assert!(
                    report
                        .failure_reasons
                        .iter()
                        .any(|r| r.contains("TWAP submission"))
                );
                match receipt {
                    Receipt::Rejected => assert!(
                        order
                            .message
                            .as_deref()
                            .unwrap()
                            .contains("twap_cancel_rejected")
                    ),
                    Receipt::Missing => assert!(
                        order
                            .message
                            .as_deref()
                            .unwrap()
                            .contains("twap_cancel_outcome_unknown")
                    ),
                    Receipt::Ack => assert!(order.message.is_none()),
                    Receipt::Delayed => unreachable!(),
                }
                println!(
                    "L9 FIRST scoped={scoped} reason={:?} wire={:?}",
                    order.message,
                    wire.actions.lock().unwrap()
                );
                confirm_swept(&ctx, &state, &wire).await;
                Ok(())
            },
        );
    }

    #[test]
    fn l9_visible_rejected() {
        l9_visible_case(Receipt::Rejected, false);
    }

    #[test]
    fn l9_visible_ack_scoped() {
        l9_visible_case(Receipt::Ack, true);
    }

    #[test]
    fn l9_visible_missing() {
        l9_visible_case(Receipt::Missing, false);
    }

    // A second ID enters the submit window with a matching side while the
    // queued send is behind a real account read. Later rows switch it back.
    fn l9_changed_other(revert: bool) {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async move |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                recover_when_stable(&ctx).await.unwrap();
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(42, "activated"), (43, "activated")]);
                    p.sides.insert(43, "A");
                }
                ctx.reconcile_account_recovery().await.unwrap();
                let stage = during_account_read(&ctx, &state, async {
                    check_wire(&wire, &state, &[]);
                    state.native_twap.lock().unwrap().sides.clear();
                    query_account_twaps(&ctx).await;
                    if revert {
                        state.native_twap.lock().unwrap().sides.insert(43, "A");
                        query_account_twaps(&ctx).await;
                    }
                    state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                    query_account_twaps(&ctx).await;
                    check_wire(&wire, &state, &[]);
                })
                .await;
                assert!(stage.unwrap_err().contains("TWAP progress changed"));
                check_audit(&ctx, "recovery_cancel_withheld").await;
                for _ in 0..2 {
                    let recheck = ctx.reconcile_account_recovery().await;
                    println!(
                        "L9 CHANGED_OTHER revert={revert} reread={recheck:?} wire={:?}",
                        wire.actions.lock().unwrap()
                    );
                    if revert {
                        recheck.unwrap();
                    } else {
                        assert!(recheck.unwrap_err().contains("conflict for 43"));
                    }
                    halted(&ctx);
                    check_wire(&wire, &state, &[]);
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
                    assert_eq!(ctx.risk_gate().status().open_orders_count, 2);
                }
                Ok(())
            },
        );
    }

    #[test]
    fn l9_second_candidate_disputed() {
        l9_changed_other(false);
    }

    #[test]
    fn l9_second_candidate_reverted() {
        l9_changed_other(true);
    }

    #[test]
    fn sweep_of_other_plan_leaves_local_cancel_and_later_nuke_independent() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, false).await;
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.sides.insert(43, "A");
                    p.rows = Some(vec![(43, "activated")]);
                    p.rows_after_cancel = Some(vec![(43, "terminated")]);
                }
                ctx.nuke_manager()
                    .execute_nuke(true, true, None)
                    .await
                    .unwrap();
                check_wire(&wire, &state, &[43]);
                halted(&ctx);
                state.native_twap.lock().unwrap().rows =
                    Some(vec![(42, "activated"), (43, "terminated")]);
                recover_when_stable(&ctx).await.unwrap();
                check_audit(&ctx, "recovery_cancel_acknowledged").await;
                recover_when_stable(&ctx).await.unwrap();
                check_wire(&wire, &state, &[43, 42]);
                assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
                assert_eq!(ctx.risk_gate().status().open_orders_count, 1);
                halted(&ctx);

                // An explicit new nuke can still cancel 42 after the recovery ACK.
                state.native_twap.lock().unwrap().terminate_on_cancel = true;
                ctx.nuke_manager()
                    .execute_nuke(true, true, None)
                    .await
                    .unwrap();
                check_wire(&wire, &state, &[43, 42, 42]);
                recover_when_stable(&ctx).await.unwrap();
                assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
                assert_eq!(ctx.risk_gate().status().open_orders_count, 0);
                halted(&ctx);
                Ok(())
            },
        );
    }

    #[test]
    fn sweep_before_submit_timeout_covers_the_later_binding() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                ready(&ctx).await;
                let cmd = Command::parse_repl(BUY).unwrap();
                tokio::join!(
                    async {
                        let err = ctx.execute_manual_command(&cmd, None).await.unwrap_err();
                        assert_eq!(err.code, "twap_order_outcome_unknown");
                        check_wire(&wire, &state, &[42]);
                    },
                    async {
                        timeout(Duration::from_secs(5), async {
                            while state.native_twap.lock().unwrap().submits == 0 {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        })
                        .await
                        .unwrap();
                        ctx.nuke_manager()
                            .execute_nuke(true, true, None)
                            .await
                            .unwrap();
                    }
                );
                confirm_swept(&ctx, &state, &wire).await;
                Ok(())
            },
        );
    }

    #[test]
    fn sweep_can_overtake_a_queued_recovery_cancel() {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async |ctx, state, wire| {
                unknown(&ctx, &state, true).await;
                recover_when_stable(&ctx).await.unwrap();
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                ctx.reconcile_account_recovery().await.unwrap();
                // Hold the next account read while a second nuke reaches 42.
                // That sweep must go out even with the recovery send queued.
                let stage = during_account_read(&ctx, &state, async {
                    check_wire(&wire, &state, &[]);
                    ctx.nuke_manager()
                        .execute_nuke(true, true, None)
                        .await
                        .unwrap();
                    check_wire(&wire, &state, &[42]);
                })
                .await;
                println!("L9 sweep during account read: {stage:?}");
                confirm_swept(&ctx, &state, &wire).await;
                Ok(())
            },
        );
    }

    fn during_submit_then_hidden(skew: u64, ambiguous: bool) {
        with_host(
            &TempDir::new().unwrap(),
            Receipt::Ack,
            async move |ctx, state, wire| {
                ready(&ctx).await;
                state.native_twap.lock().unwrap().rows = Some(vec![]);
                let cmd = Command::parse_repl(BUY).unwrap();
                let (result, (start, seen)) =
                    tokio::join!(ctx.execute_manual_command(&cmd, None), async {
                        timeout(Duration::from_secs(2), async {
                            while state.native_twap.lock().unwrap().submits == 0 {
                                tokio::time::sleep(Duration::from_millis(2)).await;
                            }
                        })
                        .await
                        .unwrap();
                        let start = {
                            let mut plans = state.native_twap.lock().unwrap();
                            let start = plans.start.unwrap() + skew;
                            plans.starts.insert(43, start);
                            plans.sides.insert(43, "A");
                            plans.rows = Some(vec![(43, "activated")]);
                            plans.history_offset_ms = Some(0);
                            start
                        };
                        // The only matching row arrives between two reads
                        // of the original sell identity, all before timeout.
                        query_account_twaps(&ctx).await;
                        state.native_twap.lock().unwrap().sides.clear();
                        query_account_twaps(&ctx).await;
                        let seen = nautilus_core::time::get_atomic_clock_realtime().get_time_ms();
                        state.native_twap.lock().unwrap().sides.insert(43, "A");
                        query_account_twaps(&ctx).await;
                        state.native_twap.lock().unwrap().rows = Some(vec![]);
                        (start, seen)
                    });
                assert_eq!(result.unwrap_err().code, "twap_order_outcome_unknown");
                let through = nautilus_core::time::get_atomic_clock_realtime().get_time_ms();
                let received = state.native_twap.lock().unwrap().start.unwrap();
                assert_eq!(seen < start, skew > 0);
                if ambiguous {
                    assert!((received..=through).contains(&start) && start + 500 < through);
                } else {
                    assert!(start > through);
                }

                let scan = ctx
                    .nuke_manager()
                    .execute_nuke(true, true, None)
                    .await
                    .unwrap();
                assert!(scan.canceled_orders.is_empty());
                check_wire(&wire, &state, &[]);
                halted(&ctx);
                assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
                let instrument = ctx.resolve_instrument("BTC").unwrap().id();
                let reservations = || {
                    ctx.risk_gate()
                        .close_reservations(instrument, OrderSide::Buy)
                };
                let original = reservations()[0].client_order_id;
                state.native_twap.lock().unwrap().rows = Some(vec![(42, "activated")]);
                for step in 1..=2 {
                    recover_when_stable(&ctx).await.unwrap();
                    if ambiguous {
                        // Keep the full negative observation window. A cancel
                        // fails this immediately even if it arrived before the wait.
                        assert!(
                            timeout(Duration::from_millis(750), wire.posted.notified())
                                .await
                                .is_err()
                        );
                        check_wire(&wire, &state, &[]);
                    } else {
                        check_audit(&ctx, "recovery_cancel_acknowledged").await;
                    }
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
                    assert_eq!(ctx.risk_gate().status().open_orders_count, 2);
                    assert!(reservations().iter().any(|r| r.client_order_id == original));
                    halted(&ctx);
                    println!(
                        "L9 R2 skew={skew} seen={seen} started={start} recovery={step} wire={:?}",
                        wire.actions.lock().unwrap()
                    );
                }
                if ambiguous {
                    let events = fs::read_to_string(ctx.execution.audit_log.path())
                        .unwrap()
                        .lines()
                        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                        .filter(|e| e["event"] == "native_twap")
                        .map(|e| e["action"].clone())
                        .collect::<Vec<_>>();
                    assert_eq!(events, [json!("submit"), json!("unknown")]);
                } else {
                    check_audit(&ctx, "recovery_cancel_acknowledged").await;
                    check_wire(&wire, &state, &[42]);
                }
                Ok(())
            },
        );
    }

    #[test]
    fn hidden_43_during_submit_synced() {
        during_submit_then_hidden(0, true);
    }

    #[test]
    fn hidden_43_during_submit_ahead() {
        during_submit_then_hidden(400, true);
    }

    #[test]
    fn hidden_43_after_the_final_window_does_not_block_42() {
        during_submit_then_hidden(60_000, false);
    }
}

// Cancellation still reaches the venue during recovery. A command issued
// while an external terminal plan is outstanding cannot claim verification.
async fn assert_recovered_cancel(
    ctx: &LiveNodeContext,
    retry: &velo_command::protocol::NukeReport,
    pending: bool,
) {
    assert!(retry.latched && retry.close_attempts.is_empty());
    if pending {
        assert_eq!(retry.state, HaltedForManualReview, "{retry:?}");
        assert!(retry.verified_at_ms.is_none());
        assert!(
            retry
                .failure_reasons
                .iter()
                .any(|reason| reason.contains("reconciliation pending")),
            "{retry:?}"
        );
        let verified = ctx
            .nuke_manager()
            .execute_nuke(true, false, None)
            .await
            .unwrap();
        assert_eq!(verified.state, CompletedLatched, "{verified:?}");
        assert!(verified.verified_at_ms.is_some() && verified.failure_reasons.is_empty());
    } else {
        assert_eq!(retry.state, CompletedLatched, "{retry:?}");
        assert!(retry.verified_at_ms.is_some() && retry.failure_reasons.is_empty());
    }
}
