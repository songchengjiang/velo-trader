use super::*;
use nautilus_common::msgbus::{self, switchboard::get_quotes_topic};
use velo_command::{
    protocol::{CommandError, NATIVE_TWAP_PRICE_NOTICE},
    strategy::StrategyTrade,
};

fn book(id: InstrumentId, bid: &str, ask: &str) -> QuoteTick {
    let now = get_atomic_clock_realtime().get_time_ns();
    QuoteTick::new(
        id,
        Price::from(bid),
        Price::from(ask),
        Quantity::from("1.0"),
        Quantity::from("1.0"),
        now,
        now,
    )
}

async fn place(ctx: &LiveNodeContext, strategy: bool) -> Result<ExchangeResult, CommandError> {
    let btc = ctx.resolve_instrument("BTC").unwrap();
    if strategy {
        Ok(ctx
            .execute_strategy_trade(
                StrategyId::from("VELO-TWAP-001"),
                &StrategyTrade::Twap {
                    instrument_id: btc.id(),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                },
                &btc,
            )
            .await?
            .exchange
            .unwrap())
    } else {
        Ok(ctx
            .execute_manual_command(&parse_command("twap buy 0.01 over 5").unwrap(), Some("BTC"))
            .await?
            .exchange
            .unwrap())
    }
}

#[test]
fn manual_and_strategy_require_a_book_but_send_only_native_fields() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0.0".into();
        let (http, http_task) = spawn_mock_http_server(state.clone()).await;
        let (ws, ws_task) = spawn_mock_ws_server(state.clone()).await;
        let mut cfg = make_live_config(
            http,
            ws,
            dir.path().join("intent.db"),
            None,
            Some(Decimal::from(1100)),
        );
        cfg.max_account_exposure = Some(Decimal::from(1100));
        cfg.max_adverse_price_bps = Some(1);
        cfg.max_spread_bps = Some(2);
        cfg.max_order_submit_rate = Some("2/00:01:00".into());
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            // The activeAssetData endpoint still supplies markPx throughout.
            for (levels, reason) in [
                (json!([[{"px":"49999.0","sz":"1.0","n":1}],[]]), "missing_quote"),
                (json!([[{"px":"49999.0","sz":"1.0","n":1}],[{"px":"50001.0","sz":"1.0","n":1}]]), "stale_quote"),
            ] {
                *state.l2_override.lock().unwrap() = Some(json!({"coin":"BTC","time":1_700_000_000_000u64,"levels":levels}));
                for strategy in [false, true] {
                    let err = place(&ctx, strategy).await.unwrap_err();
                    assert_eq!(err.code, "risk_price_guard", "{err}");
                    assert!(err.message.contains(reason), "{err}");
                    assert!(err.message.contains(NATIVE_TWAP_PRICE_NOTICE));
                }
            }
            *state.l2_override.lock().unwrap() = None;
            ctx.cache.borrow_mut().add_quote(book(id, "49990.0", "50010.0")).unwrap();
            for strategy in [false, true] {
                let err = place(&ctx, strategy).await.unwrap_err();
                assert!(err.message.contains("reason=wide_spread"), "{err}");
            }
            assert!(state.actions().is_empty());
            assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
            ctx.cache.borrow_mut().add_quote(book(id, "49999.0", "50001.0")).unwrap();
            for strategy in [false, true] {
                let ExchangeResult::TwapPlaced(receipt) = place(&ctx, strategy).await.unwrap() else {
                    panic!("expected a native placement");
                };
                assert_eq!(receipt.price_protection, NATIVE_TWAP_PRICE_NOTICE);
                assert_eq!(serde_json::to_value(receipt).unwrap()["price_protection"], NATIVE_TWAP_PRICE_NOTICE);
            }
            for strategy in [false, true] {
                assert_eq!(place(&ctx, strategy).await.unwrap_err().code, "risk_market_limit");
            }
            assert_eq!(ctx.risk_gate.check_submit_rate_limit(1).unwrap_err().code, "order_denied");
            let actions = state.actions();
            assert_eq!(actions.len(), 2);
            for action in actions {
                assert_eq!(action["type"], "twapOrder");
                let fields = action["twap"].as_object().unwrap();
                assert_eq!(fields.len(), 6);
                for field in ["a","b","s","r","m","t"] {
                    assert!(fields.contains_key(field), "{action}");
                }
            }
            Ok(())
        }).await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn strategy_native_rechecks_after_sqlite_and_retains_unknown_if_rejection_updates_zero_rows() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("intent.db");
        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0.0".into();
        let (http, http_task) = spawn_mock_http_server(state.clone()).await;
        let (ws, ws_task) = spawn_mock_ws_server(state.clone()).await;
        let mut cfg = make_live_config(http, ws, path.clone(), None, None);
        cfg.max_account_exposure = Some(Decimal::from(600));
        cfg.max_spread_bps = Some(2);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let db = rusqlite::Connection::open(&path).unwrap();
            for ignore_update in [false, true] {
                if ignore_update {
                    db.execute_batch("CREATE TRIGGER skip_rejection BEFORE UPDATE OF rejection ON native_order_attempts BEGIN SELECT RAISE(IGNORE); END;").unwrap();
                }
                ctx.cache.borrow_mut().add_quote(book(id, "49999.0", "50001.0")).unwrap();
                db.execute_batch("BEGIN IMMEDIATE").unwrap();
                let change_book = async {
                    timeout(Duration::from_secs(2), async {
                        while !ctx.is_blocking_db_op_in_flight() {
                            tokio::task::yield_now().await;
                        }
                    }).await.unwrap();
                    let mut updated = book(id, "49990.0", "50010.0");
                    if !ignore_update {
                        updated.ts_event = UnixNanos::from(1);
                    }
                    ctx.cache.borrow_mut().add_quote(updated).unwrap();
                    db.execute_batch("ROLLBACK").unwrap();
                };
                let (res, ()) = tokio::join!(place(&ctx, true), change_book);
                let err = res.unwrap_err();
                if ignore_update {
                    assert_eq!(err.code, "journal_error", "{err}");
                    assert!(err.message.contains("reason=wide_spread"), "{err}");
                    assert!(err.message.contains("OutcomeUnknown"), "{err}");
                    assert!(err.message.contains("updated 0"), "{err}");
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
                } else {
                    assert!(err.message.contains("reason=stale_quote"), "{err}");
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
                }
            }
            ctx.cache.borrow_mut().add_quote(book(id, "49999.0", "50001.0")).unwrap();
            assert_eq!(place(&ctx, false).await.unwrap_err().code, "risk_account_limit");
            assert!(state.actions().is_empty());
            Ok(())
        }).await.unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn queued_native_rejects_spread_and_deadline_before_socket_write() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        state.hold_twap_reply.store(true, Ordering::SeqCst);
        let (http, http_task) = spawn_mock_http_server(state.clone()).await;
        let (ws, ws_task) = spawn_mock_ws_server(state.clone()).await;
        let mut cfg = make_live_config(http, ws, dir.path().join("intent.db"), None, None);
        cfg.live_options.ws_action_limit = 1;
        cfg.max_spread_bps = Some(2);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let queued = async {
                state.twap_received.notified().await;
                let invalidate = async {
                    // Both attempts must have been journaled, and the second must have
                    // left its SQLite wait before the new quote is published.
                    while ctx.is_blocking_db_op_in_flight()
                        || ctx.recovery_status().native_unconfirmed_count != 2
                    {
                        tokio::task::yield_now().await;
                    }
                    let wide = book(id, "49990.0", "50010.0");
                    ctx.cache.borrow_mut().add_quote(wide).unwrap();
                    msgbus::publish_quote(get_quotes_topic(id), &wide);
                };
                let (res, ()) = tokio::join!(place(&ctx, true), invalidate);
                let err = res.unwrap_err();
                assert_eq!(err.code, "risk_price_guard", "{err}");
                assert!(err.message.contains("book_invalidated"), "{err}");
                ctx.risk_gate
                    .set_price_freshness_budget(Some(Duration::from_millis(300)));
                ctx.cache
                    .borrow_mut()
                    .add_quote(book(id, "49999.0", "50001.0"))
                    .unwrap();
                let err = place(&ctx, false).await.unwrap_err();
                assert!(err.message.contains("reason=stale_quote"), "{err}");
                assert_eq!(state.actions().len(), 1);
                state.release_twap.notify_one();
            };
            let (first, ()) = timeout(Duration::from_secs(4), async {
                tokio::join!(place(&ctx, false), queued)
            })
            .await
            .unwrap();
            first.unwrap();
            assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
            assert_eq!(state.actions().len(), 1);
            Ok(())
        })
        .await
        .unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn local_slices_limits_triggers_and_modifies_keep_both_price_checks() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        let (http, http_task) = spawn_mock_http_server(state.clone()).await;
        let (ws, ws_task) = spawn_mock_ws_server(state.clone()).await;
        let mut cfg = make_live_config(http, ws, dir.path().join("intent.db"), None, None);
        cfg.max_adverse_price_bps = Some(1);
        cfg.max_spread_bps = Some(2);
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let manager = std::rc::Rc::new(velod::smart_order_manager::SmartOrderManager::new());
            manager.attach_context(&ctx);
            let resting = parse_command("limit buy 0.01 at 49000").unwrap();
            let Some(ExchangeResult::Order(order)) = ctx
                .execute_manual_command(&resting, Some("BTC"))
                .await
                .unwrap()
                .exchange
            else {
                panic!("expected resting limit");
            };
            let amend = format!("amend {} at 51000", order.venue_order_id);
            for (bid, ask, reason) in [
                ("49999.0", "50001.0", "reason=adverse_price_deviation"),
                ("49990.0", "50010.0", "reason=wide_spread"),
            ] {
                ctx.cache
                    .borrow_mut()
                    .add_quote(book(id, bid, ask))
                    .unwrap();
                for cmd in [
                    "limit buy 0.01 at 51000",
                    "stop buy 0.01 at 51000",
                    "buy 0.01",
                    &amend,
                ] {
                    let err = ctx
                        .execute_manual_command(&parse_command(cmd).unwrap(), Some("BTC"))
                        .await
                        .unwrap_err();
                    assert_eq!(err.code, "risk_price_guard", "{cmd}: {err}");
                    assert!(err.message.contains(reason), "{cmd}: {err}");
                }
                let local = parse_command("twap buy 0.01 into 2 over 2").unwrap();
                let parent = manager.submit_command(&local, Some("BTC")).await.unwrap();
                timeout(Duration::from_secs(2), async {
                    loop {
                        let parents = manager.query_parents(Some("BTC")).unwrap();
                        let p = parents
                            .iter()
                            .find(|p| p.parent_id == parent.parent_id)
                            .unwrap();
                        if let Some(error) = &p.last_error {
                            assert!(error.contains(reason), "{p:?}");
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("local slice must be denied");
            }
            assert_eq!(
                state.actions().len(),
                1,
                "only the resting limit may reach the wire"
            );
            Ok(())
        })
        .await
        .unwrap();
        http_task.abort();
        ws_task.abort();
    });
}
