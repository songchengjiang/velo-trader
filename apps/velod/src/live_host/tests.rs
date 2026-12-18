use nautilus_model::orders::Order;
use std::sync::atomic::{AtomicBool, Ordering};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, Symbol},
    instruments::{Instrument, InstrumentAny},
    orders::{OrderAny, limit::LimitOrder},
    types::{Money, Price, Quantity},
};
use tokio::{
    runtime::Builder,
    sync::{oneshot, watch},
    task::LocalSet,
};
use velo_command::{
    command::Command,
    protocol::{NukeTaskState, RecoveryState},
    strategy::{StrategyBatchOrder, StrategyTrade},
};
use velo_storage::AuditLog;

use super::{lifecycle::WatcherGuard, *};

mod fault_cleanup;
pub(super) mod resume_races;
pub(super) mod startup_risk;

#[test]
fn live_position_queries_use_nautilus_cache_and_reject_stale_snapshots() {
    use nautilus_model::{
        enums::{LiquiditySide, OmsType, OrderType},
        events::OrderFilled,
        identifiers::{AccountId, PositionId, TradeId, VenueOrderId},
        position::Position,
    };
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let venue = HyperliquidAdapter::venue_id();
        let mut host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-CACHE"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        // Use the live command path without an adapter. Any venue read would fail.
        let ctx = &mut host.ctx;
        ctx.venue.live_execution_enabled = true;
        assert!(ctx.venue.adapter.is_none());
        let inst = velo_venues_core::default_decoder_for_venue(venue)
            .unwrap()
            .instrument()
            .clone();
        ctx.node
            .cache
            .borrow_mut()
            .add_instrument(inst.clone())
            .unwrap();
        let id = inst.id();
        let ts = get_atomic_clock_realtime().get_time_ns();
        let fill = |account, key: &str, side, qty| {
            OrderFilled::new(
                ctx.trader_id,
                StrategyId::from(format!("S-{key}").as_str()),
                id,
                ClientOrderId::from(key),
                VenueOrderId::from(key),
                account,
                TradeId::from(key),
                side,
                OrderType::Limit,
                Quantity::new(qty, inst.size_precision()),
                Price::new(100.0, inst.price_precision()),
                inst.quote_currency(),
                LiquiditySide::Maker,
                nautilus_core::UUID4::new(),
                ts,
                ts,
                true,
                Some(PositionId::from(key)),
                None,
                None,
            )
        };
        let add = |account, key, side, qty| {
            let pos = Position::new(&inst, fill(account, key, side, qty));
            ctx.node
                .cache
                .borrow_mut()
                .add_position_without_order(&pos, OmsType::Netting)
                .unwrap();
        };
        let query = Command::parse_repl("query positions").unwrap();
        assert!(ctx.query_positions_from_cache(None).unwrap().is_empty());
        add(
            AccountId::from("HYPERLIQUID-OTHER"),
            "1",
            OrderSide::Buy,
            9.0,
        );
        add(ctx.account_id, "2", OrderSide::Buy, 3.0);
        // The selected account has 300 of exposure. The other account's 900 must
        // not be added, and the selected account's own position must not be lost.
        let risk = VeloRiskGuard::in_memory_with_config(velo_storage::PersistedRiskConfig {
            max_market_exposure: Some(Decimal::from(400)),
            ..Default::default()
        })
        .unwrap();
        let proposed = |quantity: u32| ProposedRiskOrder {
            client_order_id: ClientOrderId::from("TEST-CACHE"),
            instrument_id: id,
            strategy_id: None,
            side: OrderSide::Buy,
            price: Price::from("100"),
            quantity: Decimal::from(quantity),
            reduce_only: false,
            notional: None,
            is_resting_limit: true,
        };
        risk.sync_account_from_cache(&ctx.node.cache.borrow(), &venue, &ctx.account_id)
            .unwrap();
        risk.admit(&[proposed(1)]).unwrap();
        risk.release(&proposed(1).client_order_id);
        assert_eq!(
            risk.admit(&[proposed(2)]).unwrap_err().code,
            "risk_market_limit"
        );
        for scope in [None, Some(id.to_string())] {
            let result = ctx
                .execute_manual_command(&query, scope.as_deref())
                .await
                .unwrap();
            let Some(ExchangeResult::PositionDetails(rows)) = result.exchange else {
                panic!("expected live position details")
            };
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].position.signed_decimal_qty, Decimal::from(3));
        }
        add(ctx.account_id, "3", OrderSide::Sell, 2.0);
        assert_eq!(
            ctx.query_positions_from_cache(Some(id)).unwrap()[0].signed_decimal_qty,
            Decimal::ONE
        );
        ctx.execution.risk_gate.set_reconcile_blocking(true);
        assert_eq!(
            ctx.execute_manual_command(&query, None)
                .await
                .unwrap_err()
                .code,
            "recovery_in_progress"
        );
        assert!(ctx.query_open_orders_from_cache(None).is_err());
        assert!(ctx.query_account_from_cache().is_err());
        ctx.execution.risk_gate.set_reconcile_blocking(false);
        let connection = OrderGate::new(velo_venues::OrderDenial::Disconnected);
        let opening = OrderGate::new(velo_venues::OrderDenial::Recovering);
        opening.bind_account_connection(&connection);
        ctx.venue.connection_gate = Some(connection.clone());
        ctx.venue.opening_gate = Some(opening.clone());
        connection.open(connection.state().generation);
        assert!(ctx.query_positions_from_cache(None).is_err());
        opening.confirm_account_snapshot(connection.state().generation);
        assert_eq!(ctx.query_positions_from_cache(None).unwrap().len(), 1);
        connection.close();
        assert!(ctx.query_positions_from_cache(None).is_err());
        connection.open(connection.state().generation);
        assert!(ctx.query_positions_from_cache(None).is_err());
        opening.confirm_account_snapshot(connection.state().generation);
        add(ctx.account_id, "4", OrderSide::Sell, 1.0);
        assert!(ctx.query_positions_from_cache(None).unwrap().is_empty());
        risk.sync_account_from_cache(&ctx.node.cache.borrow(), &venue, &ctx.account_id)
            .unwrap();
        risk.admit(&[proposed(4)]).unwrap();
    });
}

#[test]
fn cached_instrument_query_pages_sorted_markets_and_clamps_out_of_range_page() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let venue = Venue::from("HYPERLIQUID");
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-PAPER"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let fixture = velo_venues_core::default_decoder_for_venue(venue).unwrap();
        let InstrumentAny::CryptoPerpetual(template) = fixture.instrument() else {
            panic!("fixture must be a perpetual");
        };
        for index in (0..51).rev() {
            let symbol = format!("PAGE{index:02}");
            let mut instrument = template.clone();
            instrument.id = InstrumentId::new(Symbol::from(symbol.as_str()), venue);
            instrument.raw_symbol = Symbol::from(symbol.as_str());
            host.ctx
                .node
                .cache
                .borrow_mut()
                .add_instrument(InstrumentAny::CryptoPerpetual(instrument))
                .unwrap();
        }

        for (expression, expected_page, expected_symbols) in [
            ("query instruments", 1, 0..50),
            ("query instruments --page 2", 2, 50..51),
            ("query instruments --page 3", 2, 50..51),
        ] {
            let command = Command::parse_repl(expression).unwrap();
            let result = host
                .ctx
                .execute_manual_command(&command, None)
                .await
                .unwrap();
            let Some(ExchangeResult::Instruments(page)) = result.exchange else {
                panic!("expected instrument page for {expression}");
            };
            assert_eq!(page.page, expected_page);
            assert_eq!(page.page_size, 50);
            assert_eq!(page.total, 51);
            let symbols: Vec<_> = page.instruments.into_iter().map(|row| row.symbol).collect();
            assert_eq!(
                symbols,
                expected_symbols
                    .map(|index| format!("PAGE{index:02}"))
                    .collect::<Vec<_>>()
            );
        }
    });
}

#[test]
fn recovery_waits_for_joined_retry_before_reporting_ready() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(LocalSet::new().run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-RETRY"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let retry = ctx.execution.reconcile_lock.lock().await;
            *ctx.execution.last_reconcile_error.borrow_mut() = Some("snapshot failed".into());
            assert!(!ctx.execution.risk_gate.reconcile_blocking());
            for status in [ctx.recovery_status(), ctx.recovery_status_async().await] {
                assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
                assert_eq!(status.last_error.as_deref(), Some("snapshot failed"));
            }
            *ctx.execution.last_reconcile_error.borrow_mut() = None;
            drop(retry);
            for status in [ctx.recovery_status(), ctx.recovery_status_async().await] {
                assert_eq!(status.state, RecoveryState::Ready);
                assert!(status.last_error.is_none());
            }
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn watcher_guard_aborts_in_flight_task_when_finish_is_cancelled() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let retained = Rc::new(());
        let weak_retained = Rc::downgrade(&retained);
        let opened_gate = Arc::new(AtomicBool::new(false));
        let opened_gate_task = Arc::clone(&opened_gate);

        let mut guard = WatcherGuard::new(tokio::task::spawn_local(async move {
            let _hold = retained;
            let _ = started_tx.send(());
            let _ = release_rx.await;
            opened_gate_task.store(true, Ordering::SeqCst);
        }));

        started_rx.await.unwrap();

        {
            let mut finish_fut = Box::pin(guard.finish(&cancel_tx));
            tokio::select! {
                biased;
                () = &mut finish_fut => panic!("watcher should still be blocked in flight"),
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
        drop(guard);

        let _ = release_tx.send(());
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        assert!(weak_retained.upgrade().is_none());
        assert!(!opened_gate.load(Ordering::SeqCst));
    }));
}

#[test]
fn effective_reconcile_grace_respects_budgets() {
    let now = Instant::now();
    assert_eq!(
        compute_effective_reconcile_grace(Duration::from_secs(4), None, now),
        Duration::from_secs(4)
    );
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_secs(18)),
            now,
        ),
        Duration::from_secs(4)
    );
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_secs(2)),
            now,
        ),
        Duration::from_millis(1_500)
    );
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_millis(800)),
            now,
        ),
        Duration::ZERO
    );
}

#[test]
fn strategy_order_amend_batch_fail_fast_without_http_fallback_when_quote_missing_or_stale() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-NO-HTTP"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let fixture = velo_venues_core::default_decoder_for_venue(venue).unwrap();
        let InstrumentAny::CryptoPerpetual(mut eth_perp) = fixture.instrument().clone() else {
            panic!("fixture must be a perpetual");
        };
        eth_perp.id = InstrumentId::new(Symbol::from("NOQUOTE-USD-PERP"), venue);
        eth_perp.raw_symbol = Symbol::from("NOQUOTE");
        let inst = InstrumentAny::CryptoPerpetual(eth_perp);
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.node
                .cache
                .borrow_mut()
                .add_instrument(inst.clone())
                .unwrap();
            ctx.execution
                .risk_gate
                .set_price_freshness_budget(Some(Duration::from_secs(5)));

            let strategy_id = StrategyId::from("STRAT-NO-HTTP");
            let cid = ClientOrderId::from("O-NO-HTTP-1");
            let existing = OrderAny::Limit(LimitOrder::new(
                ctx.trader_id,
                strategy_id,
                inst.id(),
                cid,
                OrderSide::Buy,
                Quantity::from("0.01"),
                Price::from("50000.0"),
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
                nautilus_core::UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
            ));
            ctx.node
                .cache
                .borrow_mut()
                .add_order(existing, None, None, false)
                .unwrap();

            let limit_trade = StrategyTrade::Limit {
                instrument_id: inst.id(),
                side: OrderSide::Buy,
                amount: "0.01".to_owned(),
                price: "50000".to_owned(),
                tif: None,
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            };
            let amend_trade = StrategyTrade::Amend {
                instrument_id: inst.id(),
                order_id: cid.to_string(),
                price: Some("49900".to_owned()),
                amount: None,
                ttl_ms: None,
            };
            let batch_trade = StrategyTrade::Batch {
                instrument_id: inst.id(),
                orders: vec![StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".to_owned(),
                    price: "50000".to_owned(),
                    tif: None,
                    reduce_only: false,
                }],
                ttl_ms: None,
                client_order_id: None,
            };

            // Case 1: Cache has no quote -> immediate quote_unavailable.
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &limit_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_unavailable"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &amend_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_unavailable"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &batch_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_unavailable"
            );

            // Case 2: Cache has stale quote (60s old > 5s budget) -> immediate quote_stale.
            let stale_ts = get_atomic_clock_realtime()
                .get_time_ns()
                .as_u64()
                .saturating_sub(60_000_000_000);
            ctx.node
                .cache
                .borrow_mut()
                .add_quote(QuoteTick::new(
                    inst.id(),
                    Price::from("50000.0"),
                    Price::from("50001.0"),
                    Quantity::from("1.0"),
                    Quantity::from("1.0"),
                    stale_ts.into(),
                    stale_ts.into(),
                ))
                .unwrap();

            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &limit_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_stale"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &amend_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_stale"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &batch_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_stale"
            );
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn stateless_execute_kill_switch_halts_freezes_cancels_and_audits() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let audit_path = dir.path().join("audit.jsonl");

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-KILL-SWITCH"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let audit_log = AuditLog::open(&audit_path).unwrap();
        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.execution.audit_log = audit_log;
            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            tokio::time::timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("fixture quote");
            let buy_cmd = Command::parse_repl("limit buy 0.01 49000").unwrap();
            ctx.execute_manual_command(&buy_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(
                !ctx.node
                    .cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );

            let report = crate::nuke_manager::execute_kill_switch(&ctx, None, false)
                .await
                .unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched);
            assert!(report.verified_at_ms.is_some());
            assert!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );
            assert!(ctx.execution.risk_gate.is_paused());
            assert!(!report.canceled_orders.is_empty());
            let _ = std::mem::replace(&mut ctx.execution.audit_log, AuditLog::noop());
            Ok(())
        })
        .await
        .unwrap();
    }));

    let audit_contents = std::fs::read_to_string(&audit_path).unwrap();
    assert!(
        audit_contents.contains("kill_switch"),
        "expected kill_switch audit entry, got: {audit_contents}"
    );
}

fn submit_pending_fixture(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    strategy_id: StrategyId,
    cid: ClientOrderId,
) {
    use nautilus_model::events::{OrderEventAny, OrderSubmitted};
    let existing = OrderAny::Limit(LimitOrder::new(
        ctx.trader_id,
        strategy_id,
        inst.id(),
        cid,
        OrderSide::Buy,
        Quantity::from("0.01"),
        Price::from("50000.0"),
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
        nautilus_core::UUID4::new(),
        get_atomic_clock_realtime().get_time_ns(),
    ));
    ctx.node
        .cache
        .borrow_mut()
        .add_order(existing, None, None, false)
        .unwrap();

    let now = get_atomic_clock_realtime().get_time_ns();
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        ctx.trader_id,
        strategy_id,
        inst.id(),
        cid,
        ctx.account_id,
        nautilus_core::UUID4::new(),
        now,
        now,
    ));
    ctx.node
        .cache
        .borrow_mut()
        .update_order(&submitted)
        .unwrap();
}
#[test]
fn nuke_waits_for_submitted_orders_and_cancels_late_ack() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let audit_path = dir.path().join("audit.jsonl");

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-KILL-SWITCH"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let audit_log = AuditLog::open(&audit_path).unwrap();
        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.execution.audit_log = audit_log;
            use nautilus_model::events::OrderEventAny;
            let inst = velo_venues_core::default_decoder_for_venue(venue)
                .unwrap()
                .instrument()
                .clone();
            ctx.node
                .cache
                .borrow_mut()
                .add_instrument(inst.clone())
                .unwrap();
            let strategy_id = StrategyId::from("STRAT-NO-HTTP");
            let cid = ClientOrderId::from("O-NO-HTTP-1");
            submit_pending_fixture(&ctx, &inst, strategy_id, cid);
            assert_eq!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_inflight(None, None, None, None, None)
                    .len(),
                1
            );
            assert!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );
            let report = resume_races::nuke_after_write(&mut ctx, dir.path()).await;
            assert_eq!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_inflight(None, None, None, None, None)
                    .len(),
                1
            );
            assert!(
                report.verified_at_ms.is_none(),
                "state={:?}, verified={:?}, canceled={}",
                report.state,
                report.verified_at_ms,
                report.canceled_orders.len()
            );
            assert_eq!(report.state, NukeTaskState::Canceling);
            assert_eq!(report.canceled_orders[0].status, "awaiting_ack");
            let assert_resume_blocked = async || {
                let err = ctx
                    .execute_manual_command(&Command::Resume, None)
                    .await
                    .expect_err("resume must not disable late cancellation");
                assert_eq!(err.code, "nuke_in_progress");
                assert!(ctx.execution.risk_gate.is_paused());
                assert!(ctx.latest_nuke_report().unwrap().latched);
            };
            assert_resume_blocked().await;
            let now = get_atomic_clock_realtime().get_time_ns();
            let ack = nautilus_model::events::OrderAccepted::new(
                ctx.trader_id,
                strategy_id,
                inst.id(),
                cid,
                nautilus_model::identifiers::VenueOrderId::from("707"),
                ctx.account_id,
                nautilus_core::UUID4::new(),
                now,
                now,
                false,
            );
            ctx.node
                .cache
                .borrow_mut()
                .update_order(&OrderEventAny::Accepted(ack))
                .unwrap();
            ctx.execution.nuke_state.cancel_late_ack(
                &ctx,
                strategy_id,
                inst.id(),
                cid,
                ack.venue_order_id,
            );
            let latest = ctx.latest_nuke_report().unwrap();
            assert_eq!(latest.canceled_orders[0].status, "cancel_sent");
            assert_eq!(
                latest.canceled_orders[0].venue_order_id.as_deref(),
                Some("707")
            );
            assert!(latest.verified_at_ms.is_none());
            assert_resume_blocked().await;
            let canceled = nautilus_model::events::OrderCanceled::new(
                ctx.trader_id,
                strategy_id,
                inst.id(),
                cid,
                nautilus_core::UUID4::new(),
                now,
                now,
                false,
                Some(ack.venue_order_id),
                Some(ctx.account_id),
                None,
            );
            ctx.node
                .cache
                .borrow_mut()
                .update_order(&OrderEventAny::Canceled(canceled))
                .unwrap();
            ctx.execution.nuke_state.confirm_late_terminal(&ctx, cid);
            let done = ctx.latest_nuke_report().unwrap();
            assert_eq!(done.state, NukeTaskState::CompletedLatched);
            assert!(done.verified_at_ms.is_some());
            assert_eq!(done.canceled_orders[0].status, "canceled");
            ctx.execute_manual_command(&Command::Resume, None)
                .await
                .unwrap();
            assert!(!ctx.execution.risk_gate.is_paused());
            assert!(!ctx.latest_nuke_report().unwrap().latched);
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn strategy_fault_tracks_late_and_replaced_ids_until_terminal_without_affecting_peers() {
    use nautilus_core::UUID4;
    use nautilus_model::{
        events::{OrderAccepted, OrderCanceled, OrderEventAny, OrderUpdated},
        identifiers::VenueOrderId,
    };
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(LocalSet::new().run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-FAULT"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let inst = velo_venues_core::default_decoder_for_venue(venue)
                .unwrap()
                .instrument()
                .clone();
            ctx.node
                .cache
                .borrow_mut()
                .add_instrument(inst.clone())
                .unwrap();
            let id = StrategyId::from("VELO-FAULT-01");
            let peer = StrategyId::from("VELO-HEALTHY-02");
            let manual = StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID);
            let cid = ClientOrderId::from("O-FAULT-01");
            let other = ClientOrderId::from("O-HEALTHY-02");
            let desk = ClientOrderId::from("O-MANUAL-03");
            for (sid, key) in [(id, cid), (peer, other), (manual, desk)] {
                submit_pending_fixture(&ctx, &inst, sid, key);
            }
            assert_eq!(ctx.cancel_strategy_orders_on_fault(id, 7), 1);
            assert!(ctx.ensure_fault_cleanup_complete(peer).is_ok());
            assert!(ctx.ensure_fault_cleanup_complete(manual).is_ok());
            assert_eq!(
                ctx.ensure_fault_cleanup_complete(id).unwrap_err().code,
                "strategy_cleanup_pending"
            );
            let now = get_atomic_clock_realtime().get_time_ns();
            let vid = VenueOrderId::from("707");
            let updated = VenueOrderId::from("708");
            let accept = |sid, key| {
                OrderEventAny::Accepted(OrderAccepted::new(
                    ctx.trader_id,
                    sid,
                    inst.id(),
                    key,
                    vid,
                    ctx.account_id,
                    UUID4::new(),
                    now,
                    now,
                    false,
                ))
            };
            let apply = |ev: OrderEventAny| {
                ctx.node.cache.borrow_mut().update_order(&ev).unwrap();
                ctx.observe_fault_order(&ev);
            };
            ctx.observe_fault_order(&accept(peer, cid));
            assert_eq!(ctx.fault_sent(id, cid), None);
            apply(accept(id, cid));
            assert_eq!(ctx.fault_sent(id, cid), Some(vid));
            apply(OrderEventAny::Updated(OrderUpdated::new(
                ctx.trader_id,
                id,
                inst.id(),
                cid,
                Quantity::from("0.01"),
                UUID4::new(),
                now,
                now,
                false,
                Some(updated),
                Some(ctx.account_id),
                Some(Price::from("50001.0")),
                None,
                None,
                false,
            )));
            assert_eq!(ctx.fault_sent(id, cid), Some(updated));
            assert!(ctx.ensure_fault_cleanup_complete(id).is_err());
            apply(OrderEventAny::Canceled(OrderCanceled::new(
                ctx.trader_id,
                id,
                inst.id(),
                cid,
                UUID4::new(),
                now,
                now,
                false,
                Some(updated),
                Some(ctx.account_id),
                None,
            )));
            assert!(ctx.ensure_fault_cleanup_complete(id).is_ok());
            for (owner, key) in [(peer, other), (manual, desk)] {
                let cache = ctx.node.cache.borrow();
                let open = cache.orders_inflight(None, None, Some(&owner), None, None);
                assert_eq!(open.len(), 1);
                assert_eq!(open[0].client_order_id(), key);
            }
            Ok(())
        })
        .await
        .unwrap();
    }));
}
