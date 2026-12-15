//! Cross-client account snapshots on the real execution and risk paths.
use super::*;
use std::sync::atomic::Ordering::SeqCst;
use tokio::time::sleep;
use velo_command::protocol::RecoveryState;

async fn recovers_after_complete_read(ctx: &LiveNodeContext, state: &MockVenueState) {
    *state.position_szi.lock().unwrap() = "0".into();
    *state.hip3_position_szi.lock().unwrap() = "0".into();
    *state.raw_frontend_open_orders.lock().unwrap() = None;
    state.cash.store(100_000, SeqCst);
    state.post_twap_clearinghouse_delay_ms.store(0, SeqCst);
    ctx.reconcile_account_recovery().await.unwrap();
    assert_eq!(ctx.recovery_status().state, RecoveryState::Ready);
    let before = state.actions().len();
    ctx.execute_manual_command(
        &parse_command("limit buy 0.01 at 49000").unwrap(),
        Some("BTC"),
    )
    .await
    .unwrap();
    assert_eq!(state.actions().len(), before + 1);
}

fn remote_row(sz: &str, ro: bool) -> Value {
    json!({"coin":"BTC","oid":70001,"side":"B","sz":sz,"origSz":"0.0100","limitPx":"48000","reduceOnly":ro,"orderType":"Limit","tif":"Gtc","timestamp":1700000000000u64,"isTrigger":false,"isPositionTpsl":false,"triggerPx":"0","children":[]})
}

#[test]
fn discovered_dex_and_conflicting_orders_block_until_a_complete_read() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0".into();
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let mut cfg = make_live_config(http, ws, dir.path().join("dex.sqlite3"), None, None);
        cfg.max_account_exposure = Some(Decimal::from(500));
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let buy = parse_command("limit buy 0.01 at 49000").unwrap();
            let normal = remote_row("0.0100", false);
            for other in [
                None,
                Some(remote_row("0.0100", true)),
                Some(remote_row("0.0010", false)),
            ] {
                for reverse in [false, true] {
                    state.requests.lock().unwrap().clear();
                    if let Some(row) = other.clone() {
                        let mut rows = vec![normal.clone(), row];
                        if reverse {
                            rows.reverse();
                        }
                        *state.raw_frontend_open_orders.lock().unwrap() = Some(rows);
                    } else {
                        state.enable_hip3_dex.store(true, SeqCst);
                        *state.hip3_position_szi.lock().unwrap() = "5".into();
                    }
                    let err = ctx.reconcile_account_recovery().await.unwrap_err();
                    if other.is_none() {
                        assert!(err.contains("unknown non-zero position"), "{err}");
                        assert!(
                            state
                                .requests
                                .lock()
                                .unwrap()
                                .iter()
                                .any(|r| r == "clearinghouseState:xyz")
                        );
                    } else {
                        assert!(err.contains("Conflicting open orders"), "{err}");
                    }
                    assert_eq!(
                        ctx.recovery_status().state,
                        RecoveryState::WaitingForReconciliation
                    );
                    let count = state.actions().len();
                    let refusal = ctx
                        .execute_manual_command(&buy, Some("BTC"))
                        .await
                        .unwrap_err();
                    assert_eq!(refusal.code, "reconciliation_required");
                    assert_eq!(state.actions().len(), count);
                    recovers_after_complete_read(&ctx, &state).await;
                    ctx.execute_manual_command(&parse_command("cancel all for BTC").unwrap(), None)
                        .await
                        .unwrap();
                    state.enable_hip3_dex.store(false, SeqCst);
                }
            }
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}

fn restored_reconnect(real_ws: bool) {
    run_isolated_local_test(move || async move {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("restored.sqlite3");
        let backup = dir.path().join("bk.sqlite3");
        {
            let db = VeloIntentDatabase::open(
                &dir.path().join("src.sqlite3"),
                velod::Environment::Testnet,
                AccountId::from("HYPERLIQUID-001"),
            )
            .unwrap();
            db.backup_to(&backup).unwrap();
        }
        VeloIntentDatabase::restore_from_backup(&backup, &db_path).unwrap();
        assert_eq!(read_db_meta_restored_flag(&db_path), 1);
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0".into();
        let (started, starting) = tokio::sync::oneshot::channel();
        let (release, resumed) = tokio::sync::oneshot::channel();
        *state.delay_next_twap_history_response.lock().unwrap() = Some((started, resumed));
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let mut cfg = make_live_config(http, ws, db_path.clone(), None, None);
        cfg.max_account_exposure = Some(Decimal::from(500));
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            timeout(Duration::from_secs(15), starting)
                .await
                .unwrap()
                .unwrap();
            assert!(ctx.risk_gate.restored_reconcile_required());
            assert!(ctx.risk_gate.orphan_reconcile_required());
            let lock = rusqlite::Connection::open(&db_path).unwrap();
            lock.execute_batch("BEGIN IMMEDIATE;").unwrap();
            release.send(()).unwrap();
            timeout(Duration::from_secs(2), async {
                while ctx.risk_gate.orphan_reconcile_required() {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("waiting for snapshot before durable clear");
            assert!(ctx.risk_gate.restored_reconcile_required());
            assert_eq!(read_db_meta_restored_flag(&db_path), 1);
            let conn = ctx.connection_gate.as_ref().unwrap();
            let recovery = ctx.recovery_gate.as_ref().unwrap();
            let old_gen = conn.state().generation;
            state.requests.lock().unwrap().clear();
            *state.position_szi.lock().unwrap() = "0.02".into();
            *state.raw_frontend_open_orders.lock().unwrap() =
                Some(vec![remote_row("0.0100", false)]);
            state.post_twap_clearinghouse_delay_ms.store(3000, SeqCst);
            if real_ws {
                state.trigger_ws_disconnect();
                timeout(Duration::from_secs(1), async {
                    while conn.state().generation == old_gen {
                        sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("disconnect");
                state.drop_ws.store(false, SeqCst);
                timeout(Duration::from_secs(3), async {
                    while !conn.state().ready
                        || !state
                            .requests
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|r| r.starts_with("historicalOrders"))
                    {
                        sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("reconnect with history reread");
            } else {
                conn.close();
                recovery.close();
                conn.open(conn.state().generation);
                recovery.open(recovery.state().generation);
            }
            assert!(conn.state().ready && conn.state().generation > old_gen);
            lock.execute_batch("ROLLBACK;").unwrap();
            wait_until_running(&ctx).await;
            sleep(Duration::from_millis(100)).await;
            let status = ctx.recovery_status();
            let db_flag = read_db_meta_restored_flag(&db_path);
            let count = state.actions().len();
            let res = ctx
                .execute_manual_command(
                    &parse_command("limit buy 0.01 at 49000").unwrap(),
                    Some("BTC"),
                )
                .await;
            let sent = state.actions().len() - count;
            assert_eq!(db_flag, 1);
            assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
            assert_eq!(res.unwrap_err().code, "reconciliation_required");
            assert_eq!(sent, 0);
            assert!(ctx.risk_gate.restored_reconcile_required());
            recovers_after_complete_read(&ctx, &state).await;
            assert_eq!(read_db_meta_restored_flag(&db_path), 0);
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}
#[test]
fn restore_real_reconnect() {
    restored_reconnect(true)
}
#[test]
fn restore_gate_generation() {
    restored_reconnect(false)
}
#[test]
fn external_partial_cancel_reverse_and_flat() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0".into();
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let mut cfg = make_live_config(http, ws, dir.path().join("partial.sqlite3"), None, None);
        cfg.max_account_exposure = Some(Decimal::from(900));
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let init = state.actions().len();
            for (szi, leaves, buy, should_send) in [
                ("0.005", true, "0.01", false),
                ("0.005", false, "0.015", false),
                ("-0.01", false, "0.01", false),
                ("0", false, "0.015", true),
            ] {
                *state.position_szi.lock().unwrap() = szi.into();
                *state.raw_frontend_open_orders.lock().unwrap() = Some(if leaves {
                    vec![remote_row("0.005", false)]
                } else {
                    vec![]
                });
                ctx.reconcile_account_recovery().await.unwrap();
                let rows =
                    ctx.risk_gate
                        .open_order_reports(&ctx.cache.borrow(), ctx.account_id, None);
                assert_eq!(rows.len(), leaves as usize);
                if leaves {
                    assert_eq!(rows[0].filled_qty.as_decimal(), Decimal::new(5, 3));
                    assert!(
                        ctx.cache
                            .borrow()
                            .client_order_id(&rows[0].venue_order_id)
                            .is_none()
                    );
                }
                assert!(
                    ctx.intent_db
                        .as_ref()
                        .unwrap()
                        .list_order_intents()
                        .unwrap()
                        .is_empty()
                );
                let res = ctx
                    .execute_manual_command(
                        &parse_command(&format!("limit buy {buy} at 49000")).unwrap(),
                        Some("BTC"),
                    )
                    .await;
                if should_send {
                    assert!(res.is_ok())
                } else {
                    assert_eq!(res.unwrap_err().code, "risk_account_limit");
                }
            }
            assert_eq!(state.actions().len() - init, 1);
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}
#[test]
fn failed_balance_during_slow_join() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0".into();
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let cfg = make_live_config(http, ws, dir.path().join("slow.sqlite3"), None, None);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            state.cash.store(0, SeqCst);
            state.requests.lock().unwrap().clear();
            let (started, starting) = tokio::sync::oneshot::channel();
            let (release, resumed) = tokio::sync::oneshot::channel();
            *state.delay_next_twap_history_response.lock().unwrap() = Some((started, resumed));
            let count = state.actions().len();
            let (synced, sent) = tokio::join!(ctx.reconcile_account_recovery(), async {
                timeout(Duration::from_secs(2), starting)
                    .await
                    .unwrap()
                    .unwrap();
                timeout(Duration::from_secs(2), async {
                    while !state
                        .requests
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|s| s.starts_with("spotClearinghouseState"))
                    {
                        sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                sleep(Duration::from_millis(250)).await;
                let status = ctx.recovery_status().state;
                let res = ctx
                    .execute_manual_command(
                        &parse_command("limit buy 0.01 at 49000").unwrap(),
                        Some("BTC"),
                    )
                    .await;
                assert_eq!(status, RecoveryState::WaitingForReconciliation);
                assert_eq!(res.unwrap_err().code, "reconciliation_required");
                release.send(()).unwrap();
                state.actions().len() - count
            });
            assert!(synced.as_ref().is_err_and(|s| s.contains("balance")));
            assert_eq!(sent, 0);
            recovers_after_complete_read(&ctx, &state).await;
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}

#[test]
fn local_event_order_survives_exchange_clock_skew_and_snapshot_overlap() {
    for market in [false, true] {
        run_isolated_local_test(move || async move {
            let dir = TempDir::new().unwrap();
            let state = MockVenueState::new();
            *state.position_szi.lock().unwrap() = "0".into();
            let (http, ht) = spawn_mock_http_server(state.clone()).await;
            let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
            let mut cfg = make_live_config(http, ws, dir.path().join("clock.sqlite3"), None, None);
            cfg.max_account_exposure = (!market).then_some(Decimal::from(500));
            cfg.max_market_exposure = market.then_some(Decimal::from(500));
            let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
            host.run_hosted(move |ctx| async move {
                wait_until_running(&ctx).await;
                let cmd = parse_command("limit buy 0.01 at 49000").unwrap();
                for during in [false, true] {
                    for lag in [0, 100, 250] {
                        let before = state.actions().len();
                        let timestamp = get_atomic_clock_realtime().get_time_ns().as_millis() - lag;
                        state.order_event_ms.store(timestamp, SeqCst);
                        if during {
                            let (started, starting) = tokio::sync::oneshot::channel();
                            let (release, resumed) = tokio::sync::oneshot::channel();
                            *state.delay_next_twap_history_response.lock().unwrap() =
                                Some((started, resumed));
                            let (sync, ()) =
                                tokio::join!(ctx.reconcile_account_recovery(), async {
                                    starting.await.unwrap();
                                    ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
                                    release.send(()).unwrap();
                                });
                            sync.unwrap();
                        } else {
                            ctx.reconcile_account_recovery().await.unwrap();
                            ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
                        }
                        let rows = ctx.risk_gate.open_order_reports(
                            &ctx.cache.borrow(),
                            ctx.account_id,
                            None,
                        );
                        assert_eq!(rows.len(), 1);
                        let denied = ctx
                            .execute_manual_command(&cmd, Some("BTC"))
                            .await
                            .unwrap_err();
                        assert_eq!(
                            denied.code,
                            if market {
                                "risk_market_limit"
                            } else {
                                "risk_account_limit"
                            }
                        );
                        assert_eq!(ctx.recovery_status().state, RecoveryState::Ready);
                        assert_eq!(state.actions().len() - before, 1);
                        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
                        ctx.execute_manual_command(
                            &parse_command("cancel all for BTC").unwrap(),
                            None,
                        )
                        .await
                        .unwrap();
                        assert!(state.open_orders.lock().unwrap().is_empty());
                        assert!(
                            ctx.risk_gate
                                .open_order_reports(&ctx.cache.borrow(), ctx.account_id, None)
                                .is_empty()
                        );
                    }
                }
                // Captured before the fill, acknowledged and partially filled
                // at the very same exchange timestamp. The cache owns leaves
                // until the next complete account report takes them over.
                let Some(ExchangeResult::Order(order)) = ctx
                    .execute_manual_command(&cmd, Some("BTC"))
                    .await
                    .unwrap()
                    .exchange
                else {
                    panic!("expected an accepted order")
                };
                ctx.reconcile_account_recovery().await.unwrap();
                ctx.exec_engine
                    .borrow_mut()
                    .reconcile_fill_report(&FillReport::new(
                        order.account_id,
                        order.instrument_id,
                        order.venue_order_id,
                        TradeId::from("same-ms"),
                        OrderSide::Buy,
                        Quantity::from("0.0050"),
                        Price::from("49000.00"),
                        Money::new(0.0, Currency::USDC()),
                        LiquiditySide::Maker,
                        order.client_order_id,
                        None,
                        order.ts_last,
                        order.ts_last,
                        None,
                    ));
                state.open_orders.lock().unwrap()[0].sz = "0.0050".into();
                *state.position_szi.lock().unwrap() = "0.0050".into();
                for refresh in [false, true] {
                    if refresh {
                        ctx.reconcile_account_recovery().await.unwrap();
                    }
                    let rows =
                        ctx.risk_gate
                            .open_order_reports(&ctx.cache.borrow(), ctx.account_id, None);
                    assert_eq!(rows.len(), 1);
                    assert_eq!(
                        rows[0].quantity.as_decimal() - rows[0].filled_qty.as_decimal(),
                        Decimal::new(50, 4)
                    );
                    let before = state.actions().len();
                    let denied = ctx
                        .execute_manual_command(&cmd, Some("BTC"))
                        .await
                        .unwrap_err();
                    assert_eq!(
                        denied.code,
                        if market {
                            "risk_market_limit"
                        } else {
                            "risk_account_limit"
                        }
                    );
                    assert_eq!(state.actions().len(), before);
                }
                ctx.execute_manual_command(&parse_command("cancel all for BTC").unwrap(), None)
                    .await
                    .unwrap();
                // 0.005 BTC position + 245 replacement fits the limit only if
                // the canceled leaves have already been released exactly once.
                ctx.execute_manual_command(
                    &parse_command("limit buy 0.005 at 49000").unwrap(),
                    Some("BTC"),
                )
                .await
                .unwrap();
                ctx.execute_manual_command(&parse_command("cancel all for BTC").unwrap(), None)
                    .await
                    .unwrap();
                recovers_after_complete_read(&ctx, &state).await;
                Ok(())
            })
            .await
            .unwrap();
            ht.abort();
            wt.abort();
        });
    }
}

#[test]
fn percentage_sizing_refreshes_required_inputs_before_parent_or_wire_order() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let cfg = make_live_config(http, ws, dir.path().join("sizes.sqlite3"), None, None);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let mgr = std::rc::Rc::new(velod::smart_order_manager::SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let before = state.actions().len();
            for (reduce, commands) in [
                (
                    false,
                    &[
                        "limit buy 10% at 50000",
                        "trailing buy 10% by 2% activate 50000",
                        "twap buy 10% into 2 over 5 for BTC",
                        "chase buy 10% to 50100 for BTC",
                        "swarm buy 10% into 3 irregular for BTC",
                        "twap buy 10% over 5",
                    ][..],
                ),
                (
                    true,
                    &[
                        "trailing sell 50% by 2% reduce",
                        "limit sell 50% at 51000 reduce",
                        "swarm sell 50% into 3 irregular reduce",
                        "twap sell 50% over 5 reduce",
                    ][..],
                ),
            ] {
                state.cash.store(if reduce { 10_000 } else { 0 }, SeqCst);
                state.malformed_position.store(reduce, SeqCst);
                for expression in commands {
                    state.requests.lock().unwrap().clear();
                    let command = parse_command(expression).unwrap();
                    ctx.execute_manual_command(&command, Some("BTC"))
                        .await
                        .expect_err(expression);
                    let endpoint = if reduce {
                        "clearinghouseState:default"
                    } else {
                        "spotClearinghouseState:default"
                    };
                    assert!(
                        state.requests.lock().unwrap().iter().any(|r| r == endpoint),
                        "{expression}"
                    );
                    assert_eq!(state.actions().len(), before, "{expression}");
                    assert!(mgr.query_parents(Some("BTC")).unwrap().is_empty());
                }
            }
            state.malformed_position.store(false, SeqCst);
            state.cash.store(10_000, SeqCst);
            *state.position_szi.lock().unwrap() = "0.02".into();
            // An activation price is a sizing reference, not a guaranteed
            // execution price. Inspect the planned opening quantity separately
            // from the real guard, which must still refuse this uncapped order.
            use velod::order_planner::{OrderPlanner, PlanContext, PlannedSubmission};
            let trail = parse_command("trailing buy 10% by 2% activate 50000").unwrap();
            let account = ctx
                .execute_manual_command(&parse_command("query balance").unwrap(), None)
                .await
                .unwrap();
            let Some(ExchangeResult::Account(account)) = account.exchange else {
                panic!("account")
            };
            let balance = account
                .balances
                .iter()
                .find(|b| b.currency == Currency::USDC())
                .unwrap()
                .free
                .as_decimal();
            assert_eq!(balance, Decimal::from(10_000));
            let plan = PlanContext {
                trader_id: ctx.trader_id,
                strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                instrument: &ctx.resolve_instrument("BTC").unwrap(),
                quote: None,
                mark_price: None,
                available_quote_balance: Some(balance),
                open_position_qty: None,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            };
            let PlannedSubmission::Single { order, .. } =
                OrderPlanner::plan(&trail, &plan).unwrap()
            else {
                panic!("single trailing order")
            };
            assert_eq!(order.quantity().as_decimal(), Decimal::new(2, 2));
            state.requests.lock().unwrap().clear();
            let refused = ctx
                .execute_manual_command(&trail, Some("BTC"))
                .await
                .unwrap_err();
            assert_eq!(refused.code, "risk_price_guard");
            assert!(
                state
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|r| r == "spotClearinghouseState:default")
            );
            assert_eq!(state.actions().len(), before);
            for (expression, expected) in [
                ("limit buy 10% at 50000", 200),
                ("trailing sell 50% by 2% reduce", 100),
                ("twap buy 10% into 2 over 5 for BTC", 200),
            ] {
                let result = ctx
                    .execute_manual_command(&parse_command(expression).unwrap(), Some("BTC"))
                    .await
                    .unwrap();
                let qty = match result.exchange.unwrap() {
                    ExchangeResult::Order(order) => order.quantity.as_decimal(),
                    ExchangeResult::SmartOrder(parent) => parent.total_qty,
                    other => panic!("{other:?}"),
                };
                assert!(
                    (qty - Decimal::new(expected, 4)).abs() <= Decimal::new(1, 4),
                    "{expression} {qty}"
                );
            }
            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}

fn make_historical_row(
    oid: u64,
    cloid: &str,
    order_type: &str,
    tif: &str,
    reduce_only: bool,
    (orig_sz, sz, limit_px): (&str, &str, &str),
    (status, ts_ms): (&str, u64),
) -> Value {
    json!({
        "order": {
            "coin": "BTC",
            "side": "A",
            "limitPx": limit_px,
            "sz": sz,
            "oid": oid,
            "timestamp": ts_ms,
            "triggerCondition": "N/A",
            "isTrigger": false,
            "triggerPx": "0.0",
            "children": [],
            "isPositionTpsl": false,
            "reduceOnly": reduce_only,
            "orderType": order_type,
            "origSz": orig_sz,
            "tif": tif,
            "cloid": cloid
        },
        "status": status,
        "statusTimestamp": ts_ms + 10
    })
}

fn make_fill_row(oid: u64, tid: u64, sz: &str, px: &str, ts_ms: u64) -> Value {
    json!({
        "coin": "BTC",
        "px": px,
        "sz": sz,
        "side": "A",
        "time": ts_ms,
        "startPosition": "0.1",
        "dir": "Close Long",
        "closedPnl": "0.0",
        "hash": format!("0x{:064x}", tid),
        "oid": oid,
        "crossed": true,
        "fee": "0.01",
        "tid": tid,
        "feeToken": "USDC"
    })
}
#[test]
fn external_terminal_ioc_incomplete_fill_window() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0".into();
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let cfg = make_live_config(http, ws, dir.path().join("evidence.sqlite3"), None, None);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let oid = 72222u64;
            let ts = get_atomic_clock_realtime().get_time_ns().as_millis() - 4000;
            let h = make_historical_row(
                oid,
                "0x0000000000000000000000000000d00d",
                "Limit",
                "Ioc",
                true,
                ("0.0100", "0.0030", "48500.0"),
                ("canceled", ts),
            );
            *state.historical_orders.lock().unwrap() = vec![h];
            assert!(
                ctx.cache
                    .borrow()
                    .client_order_id(&nautilus_model::identifiers::VenueOrderId::from("72222"))
                    .is_none()
            );
            let f1 = make_fill_row(oid, 10, "0.0030", "48500.0", ts + 1);
            let mut f2 = make_fill_row(oid, 11, "0.0040", "48500.0", ts + 2);
            f2["startPosition"] = json!("0.097");

            *state.fill_ranges.lock().unwrap() = Some(Vec::new());
            let commands = ["query history for BTC", "query order 72222 for BTC"];
            for other in [0, 1998, 1999, 2000] {
                let mut book = vec![f1.clone(), f2.clone()];
                if other == 2000 {
                    book[1]["time"] = json!(ts + 1);
                }
                for i in 0..other {
                    let mut unrelated =
                        make_fill_row(93000 + i, 1000 + i, "0.0010", "48500.0", ts + 20 + i);
                    unrelated["coin"] = json!("ETH");
                    book.push(unrelated);
                }
                *state.user_fills.lock().unwrap() = book;
                for cmd in commands {
                    let result = ctx
                        .execute_manual_command(&parse_command(cmd).unwrap(), None)
                        .await
                        .unwrap();
                    let row = match result.exchange.unwrap() {
                        ExchangeResult::OrderHistory(mut rows) => rows.remove(0),
                        ExchangeResult::OrderStatus(Some(order)) => order,
                        _ => panic!("missing evidence"),
                    };
                    eprintln!(
                        "external IOC newer={other} {cmd} {:?} original={} actual={}",
                        row.order_status, row.quantity, row.filled_qty
                    );
                    assert_eq!(row.order_status, OrderStatus::Canceled);
                    assert_eq!(row.quantity.as_decimal(), Decimal::new(1, 2));
                    assert_eq!(row.filled_qty.as_decimal(), Decimal::new(7, 3));
                    let ranges =
                        std::mem::take(state.fill_ranges.lock().unwrap().as_mut().unwrap());
                    if other >= 1998 {
                        assert_eq!(ranges, [(ts, ts + 10)]);
                    } else {
                        assert!(ranges.is_empty());
                    }
                }
            }

            // Repeated identical trades are not additional execution. One account read serves
            // both orders, including an IOC clipped to the only known executed amount.
            let mut second = make_historical_row(
                72223,
                "0x0000000000000000000000000000d00e",
                "Limit",
                "Ioc",
                true,
                ("0.0030", "0.0000", "48500.0"),
                ("filled", ts + 12),
            );
            let mut second_fill = make_fill_row(72223, 12, "0.0030", "48500.0", ts + 12);
            second_fill["startPosition"] = json!("0.093");
            state.historical_orders.lock().unwrap().push(second.clone());
            {
                let mut fills = state.user_fills.lock().unwrap();
                fills.insert(0, f1.clone());
                fills.insert(3, second_fill);
            }
            let result = ctx
                .execute_manual_command(&parse_command(commands[0]).unwrap(), None)
                .await
                .unwrap();
            let Some(ExchangeResult::OrderHistory(rows)) = result.exchange else {
                panic!("history")
            };
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].filled_qty.as_decimal(), Decimal::new(7, 3));
            assert_eq!(rows[1].filled_qty.as_decimal(), Decimal::new(3, 3));
            assert_eq!(rows[1].order_status, OrderStatus::Canceled);
            assert_eq!(
                rows[1].cancel_reason.as_deref(),
                Some(velo_command::protocol::ORIGINAL_QUANTITY_UNKNOWN)
            );
            assert_eq!(
                state.fill_ranges.lock().unwrap().as_ref().unwrap(),
                &[(ts, ts + 22)]
            );

            second["statusTimestamp"] = json!(ts);
            state.historical_orders.lock().unwrap()[1] = second;
            assert_eq!(
                ctx.execute_manual_command(&parse_command(commands[0]).unwrap(), None)
                    .await
                    .unwrap_err()
                    .code,
                "invalid_snapshot"
            );
            state.historical_orders.lock().unwrap().truncate(1);
            for incomplete in [vec![f2], Vec::new()] {
                *state.user_fills.lock().unwrap() = incomplete;
                for cmd in commands {
                    assert_eq!(
                        ctx.execute_manual_command(&parse_command(cmd).unwrap(), None)
                            .await
                            .unwrap_err()
                            .code,
                        "invalid_snapshot"
                    );
                }
            }
            assert!(
                ctx.cache
                    .borrow()
                    .client_order_id(&nautilus_model::identifiers::VenueOrderId::from("72222"))
                    .is_none()
            );
            assert!(
                ctx.try_pending_orders_async()
                    .await
                    .unwrap()
                    .orders
                    .is_empty()
            );
            let ledger = ctx
                .execute_manual_command(&parse_command("query ledger fills for BTC").unwrap(), None)
                .await
                .unwrap();
            assert!(matches!(ledger.exchange, Some(ExchangeResult::Fills(rows)) if rows.is_empty()));
            let history = ctx
                .execute_manual_command(&parse_command("query ledger history for BTC").unwrap(), None)
                .await
                .unwrap();
            assert!(
                matches!(history.exchange, Some(ExchangeResult::OrderHistory(rows)) if rows.is_empty())
            );
            assert!(state.actions().is_empty());
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}

#[test]
fn external_ioc_rejects_missing_backfill_and_a_stalled_millisecond() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0".into();
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let cfg = make_live_config(http, ws, dir.path().join("missing.sqlite3"), None, None);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let ts = get_atomic_clock_realtime().get_time_ns().as_millis() - 4000;
            let oid = 72222;
            *state.fill_ranges.lock().unwrap() = Some(Vec::new());
            *state.historical_orders.lock().unwrap() = vec![make_historical_row(
                oid,
                "0x0000000000000000000000000000d00d",
                "Limit",
                "Ioc",
                true,
                ("0.0070", "0.0000", "48500.0"),
                ("filled", ts),
            )];
            let mut book = vec![make_fill_row(oid, 11, "0.0040", "48500.0", ts + 2)];
            book.extend(
                (0..2000).map(|i| make_fill_row(93000 + i, 1000 + i, "0.0010", "48500.0", ts + 20)),
            );
            *state.user_fills.lock().unwrap() = book;
            for cmd in ["query history for BTC", "query order 72222 for BTC"] {
                let error = ctx
                    .execute_manual_command(&parse_command(cmd).unwrap(), None)
                    .await
                    .unwrap_err();
                assert_eq!(error.code, "invalid_snapshot");
                assert!(error.message.contains("Unverified IOC trades"));
                state
                    .user_fills
                    .lock()
                    .unwrap()
                    .retain(|row| row["oid"] != oid);
            }
            assert_eq!(
                state.fill_ranges.lock().unwrap().as_ref().unwrap(),
                &[(ts, ts + 10); 2]
            );
            // Two thousand rows at one millisecond cannot be advanced safely,
            // even if a seemingly complete target trade is present.
            {
                let mut fills = state.user_fills.lock().unwrap();
                for fill in fills.iter_mut() {
                    fill["time"] = json!(ts + 1);
                }
                fills[0] = make_fill_row(oid, 10, "0.0070", "48500.0", ts + 1);
            }
            let err = ctx
                .execute_manual_command(&parse_command("query history for BTC").unwrap(), None)
                .await
                .unwrap_err();
            assert!(
                err.message.contains("Cannot paginate user fills"),
                "{err:?}"
            );
            assert!(state.actions().is_empty());
            assert!(
                ctx.try_pending_orders_async()
                    .await
                    .unwrap()
                    .orders
                    .is_empty()
            );
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}

#[test]
fn external_ioc_alias_requires_current_account_and_both_cache_directions() {
    use nautilus_model::{events::OrderAccepted, identifiers::VenueOrderId};
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0".into();
        let (http, ht) = spawn_mock_http_server(state.clone()).await;
        let (ws, wt) = spawn_mock_ws_server(state.clone()).await;
        let cfg = make_live_config(http, ws, dir.path().join("identity.sqlite3"), None, None);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let ts = get_atomic_clock_realtime().get_time_ns();
            let t = ts.as_millis() - 1000;
            for (i, case) in ["bound", "foreign", "superseded", "opaque"]
                .into_iter()
                .enumerate()
            {
                let oid = 75000 + i as u64;
                let key = VenueOrderId::new(oid.to_string());
                let cid = ClientOrderId::new(format!("VELO-TEST-{i}"));
                let wire = velo_storage::deterministic_cloid_hex(cid);
                let trader = TraderId::from("TRADER-001");
                let strategy = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
                let account = if case == "foreign" {
                    AccountId::from("HYPERLIQUID-002")
                } else {
                    ctx.account_id
                };
                let mut order = OrderAny::Limit(LimitOrder::new(
                    trader,
                    strategy,
                    inst,
                    cid,
                    OrderSide::Sell,
                    Quantity::from("0.0100"),
                    Price::from("48500.0"),
                    TimeInForce::Gtc,
                    None,
                    false,
                    false,
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    UUID4::new(),
                    ts,
                ));
                order
                    .apply(OrderEventAny::Accepted(OrderAccepted::new(
                        trader,
                        strategy,
                        inst,
                        cid,
                        key,
                        account,
                        UUID4::new(),
                        ts,
                        ts,
                        false,
                    )))
                    .unwrap();
                ctx.cache
                    .borrow_mut()
                    .add_order(order, None, None, false)
                    .unwrap();
                let active = if case == "superseded" {
                    let other = VenueOrderId::from("85000");
                    ctx.cache
                        .borrow_mut()
                        .add_venue_order_id(&cid, &other, true)
                        .unwrap();
                    other
                } else {
                    key
                };
                assert_eq!(ctx.cache.borrow().client_order_id(&key), Some(&cid));
                assert_eq!(ctx.cache.borrow().venue_order_id(&cid), Some(&active));
                let history = make_historical_row(
                    oid,
                    cid.as_str(),
                    "Limit",
                    "Ioc",
                    true,
                    ("0.0100", "0.0030", "48500.0"),
                    ("canceled", t),
                );
                let mut alias = history.clone();
                alias["order"]["cloid"] = json!(wire);
                *state.historical_orders.lock().unwrap() = vec![history, alias];
                let mut first = make_fill_row(oid, 11, "0.003", "48500", t + 1);
                first["cloid"] = json!(wire);
                let mut duplicate = first.clone();
                duplicate["cloid"] = if case == "opaque" {
                    json!(cid.as_str().to_lowercase())
                } else {
                    json!(cid.as_str())
                };
                let mut second = make_fill_row(oid, 12, "0.004", "48500", t + 3);
                second["startPosition"] = json!("0.097");
                *state.user_fills.lock().unwrap() = vec![first, duplicate, second];
                for cmd in ["query history for BTC", "query fills for BTC"] {
                    let result = ctx
                        .execute_manual_command(&parse_command(cmd).unwrap(), None)
                        .await;
                    if case == "bound" {
                        match result.unwrap().exchange.unwrap() {
                            ExchangeResult::OrderHistory(rows) => {
                                assert_eq!(rows.len(), 1);
                                assert_eq!(rows[0].client_order_id, Some(cid));
                                assert_eq!(rows[0].filled_qty.as_decimal(), Decimal::new(7, 3));
                            }
                            ExchangeResult::Fills(rows) => assert_eq!(rows.len(), 2),
                            _ => panic!(),
                        }
                    } else {
                        assert_eq!(result.unwrap_err().code, "invalid_snapshot", "{case} {cmd}");
                    }
                }
                assert_eq!(ctx.cache.borrow().venue_order_id(&cid), Some(&active));
                assert_eq!(ctx.cache.borrow().client_order_id(&key), Some(&cid));
                assert!(
                    ctx.cache
                        .borrow()
                        .order(&cid)
                        .unwrap()
                        .filled_qty()
                        .is_zero()
                );
                if case == "bound" {
                    // Supersede the reverse mapping *after* history has been
                    // checked but before the evidence request can complete.
                    state.hold_trade_evidence.store(true, Ordering::SeqCst);
                    let query = parse_command("query history for BTC").unwrap();
                    let replacement = VenueOrderId::from("86000");
                    let (result, ()) =
                        tokio::join!(ctx.execute_manual_command(&query, None), async {
                            tokio::time::timeout(
                                Duration::from_secs(5),
                                state.evidence_started.notified(),
                            )
                            .await
                            .expect("evidence request");
                            ctx.cache
                                .borrow_mut()
                                .add_venue_order_id(&cid, &replacement, true)
                                .unwrap();
                            state.release_evidence.notify_one();
                        });
                    assert_eq!(result.unwrap_err().code, "invalid_snapshot");
                    assert_eq!(ctx.cache.borrow().venue_order_id(&cid), Some(&replacement));
                    assert!(
                        ctx.cache
                            .borrow()
                            .order(&cid)
                            .unwrap()
                            .filled_qty()
                            .is_zero()
                    );
                }
            }
            assert!(
                ctx.try_pending_orders_async()
                    .await
                    .unwrap()
                    .orders
                    .is_empty()
            );
            assert!(state.actions().is_empty());
            Ok(())
        })
        .await
        .unwrap();
        ht.abort();
        wt.abort();
    });
}
