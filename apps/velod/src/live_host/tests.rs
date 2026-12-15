use std::sync::atomic::{AtomicBool, Ordering};

use nautilus_core::UnixNanos;
use nautilus_model::{
    identifiers::ClientOrderId,
    instruments::{Instrument, InstrumentAny},
};
use tokio::{
    runtime::Builder,
    sync::{oneshot, watch},
    task::LocalSet,
};
use velo_command::strategy::StrategyTrade;
use velo_venues::VenueRegistry;

use super::{handover::collect_unresolved_intent_db_orders, lifecycle::WatcherGuard, *};

#[test]
fn cached_instrument_query_pages_sorted_markets_and_clamps_out_of_range_page() {
    use nautilus_model::{identifiers::Symbol, types::Money};

    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let venue = Venue::from("HYPERLIQUID");
        let host = LiveNodeHost::build_paper(
            &VenueRegistry::with_defaults(),
            TraderId::from("TRADER-PAPER"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let fixture = velo_replay::default_decoder_for_venue(venue).unwrap();
        let InstrumentAny::CryptoPerpetual(template) = fixture.instrument() else {
            panic!("fixture must be a perpetual");
        };
        for index in (0..51).rev() {
            let symbol = format!("PAGE{index:02}");
            let mut instrument = template.clone();
            instrument.id = InstrumentId::new(Symbol::from(symbol.as_str()), venue);
            instrument.raw_symbol = Symbol::from(symbol.as_str());
            host.ctx
                .cache
                .borrow_mut()
                .add_instrument(InstrumentAny::CryptoPerpetual(instrument))
                .unwrap();
        }

        for (expression, expected_page, expected_symbols) in [
            ("query instruments", 1, 0..50),
            ("query instruments 2", 2, 50..51),
            ("query instruments 3", 2, 50..51),
        ] {
            let command = velo_command::dsl::compile(expression).unwrap();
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
fn recovery_waits_for_joined_retry_before_reporting_ready_after_twap_error() {
    use nautilus_model::types::Money;
    use velo_command::protocol::RecoveryState;

    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(LocalSet::new().run_until(async {
        let registry = VenueRegistry::with_defaults();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-RETRY"),
            registry.default_venue(),
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            // Simulate the interval after the TWAP latch clears but before the
            // concurrent open-order retry completes and publishes a joint result.
            let retry = ctx.reconcile_lock.lock().await;
            *ctx.last_reconcile_error.borrow_mut() = Some("twapHistory failed".into());
            assert!(!ctx.risk_gate.account_reconcile_blocking());
            for status in [ctx.recovery_status(), ctx.recovery_status_async().await] {
                assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
                assert_eq!(status.last_error.as_deref(), Some("twapHistory failed"));
            }
            *ctx.last_reconcile_error.borrow_mut() = None;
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
            // Deliberately ignore `_cancel_rx` to model a blocked `.await` inside the watcher.
            let _ = release_rx.await;
            opened_gate_task.store(true, Ordering::SeqCst);
        }));

        started_rx.await.unwrap();

        // Start awaiting `guard.finish(...)`, then cancel it while suspended on the task join.
        {
            let mut finish_fut = Box::pin(guard.finish(&cancel_tx));
            tokio::select! {
                biased;
                () = &mut finish_fut => panic!("watcher should still be blocked in flight"),
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
        drop(guard);

        // Release the blocked channel and yield so an unaborted task would run to completion.
        let _ = release_tx.send(());
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        assert!(
            weak_retained.upgrade().is_none(),
            "aborted watcher task must drop retained handles"
        );
        assert!(
            !opened_gate.load(Ordering::SeqCst),
            "aborted watcher task must never run post-reconciliation gate opening"
        );
    }));
}

#[test]
fn handover_intent_db_check_fails_closed_for_cache_absent_intents() {
    use nautilus_common::cache::database::CacheDatabaseAdapter as _;
    use nautilus_model::{
        enums::{OrderSide, TimeInForce},
        orders::MarketOrder,
        types::Quantity,
    };

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("intents.sqlite");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(
        &db_path,
        velo_command::protocol::Environment::Testnet,
        account_id,
    )
    .unwrap();
    let inst_btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let inst_eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let strat_a = StrategyId::from("VELO-STRAT-A");
    let strat_b = StrategyId::from("VELO-STRAT-B");

    let cid_a = ClientOrderId::from("O-UNRECONCILED-A");
    let order_a = OrderAny::Market(MarketOrder::new(
        TraderId::from("TRADER-001"),
        strat_a,
        inst_btc,
        cid_a,
        OrderSide::Buy,
        Quantity::from("0.01"),
        TimeInForce::Ioc,
        nautilus_core::UUID4::new(),
        UnixNanos::from(1),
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
    ));
    let cid_eth = ClientOrderId::from("O-OTHER-INST");
    let order_eth = OrderAny::Market(MarketOrder::new(
        TraderId::from("TRADER-001"),
        strat_b,
        inst_eth,
        cid_eth,
        OrderSide::Buy,
        Quantity::from("0.1"),
        TimeInForce::Ioc,
        nautilus_core::UUID4::new(),
        UnixNanos::from(2),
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
    ));
    db.add_order(&order_a, None).unwrap();
    db.add_order(&order_eth, None).unwrap();
    let seq = db.record_native_attempt(inst_btc, "twap buy 0.1").unwrap();
    db.flush_writes().unwrap();

    // Empty Cache simulates persisted pre-submission intents absent from in-memory Cache.
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let cache = RefCell::new(Cache::default());
    let mut unresolved = Vec::new();
    rt.block_on(collect_unresolved_intent_db_orders(
        &db,
        &cache,
        strat_a,
        Some(inst_btc),
        &mut unresolved,
    ))
    .unwrap();
    assert!(
        unresolved.contains(&cid_a.to_string()),
        "cache-absent intent for strat_a/BTC must block handover: {unresolved:?}"
    );
    assert!(
        unresolved.contains(&format!("TWAP-UNKNOWN-{seq}")),
        "pending native attempt on BTC must block handover: {unresolved:?}"
    );
    assert!(
        !unresolved.contains(&cid_eth.to_string()),
        "unrelated ETH intent for strat_b should not block BTC strat_a: {unresolved:?}"
    );

    // Even when strat_b hands over on BTC, the cache-absent BTC intent fails closed!
    let mut unresolved_b = Vec::new();
    rt.block_on(collect_unresolved_intent_db_orders(
        &db,
        &cache,
        strat_b,
        Some(inst_btc),
        &mut unresolved_b,
    ))
    .unwrap();
    assert!(
        unresolved_b.contains(&cid_a.to_string()),
        "cache-absent intent on target instrument must fail closed: {unresolved_b:?}"
    );
}

#[test]
fn native_twap_quote_clocks_at_cache_sqlite_and_wire_reject_without_leaks() {
    use nautilus_common::msgbus::switchboard;
    use nautilus_core::time::get_atomic_clock_realtime;
    use nautilus_model::{
        data::QuoteTick,
        enums::OrderSide,
        types::{Money, Price, Quantity},
    };
    use std::sync::atomic::AtomicUsize;
    use velo_engine_core::risk_gate::ProposedRiskOrder;
    use velo_venues::{OrderGuard, VenueResult, VenueTwapParams};

    #[derive(Clone, Copy, Debug)]
    enum ClockCase {
        Future,
        LocalExpiry,
        OldEvent,
    }

    fn quote(inst: InstrumentId, case: Option<ClockCase>) -> QuoteTick {
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let (event, receipt) = match case {
            Some(ClockCase::Future) => (now + 60_000_000_000, now),
            // 200 ms skew. Venue time alone would still allow another 150 ms.
            Some(ClockCase::LocalExpiry) => (now - 9_850_000_000, now - 10_050_000_000),
            Some(ClockCase::OldEvent) => (now - 60_000_000_000, now),
            // A still-valid, skewed quote with eight seconds left on its local clock.
            None => (now - 1_800_000_000, now - 2_000_000_000),
        };
        QuoteTick::new(
            inst,
            Price::from("49999.0"),
            Price::from("50000.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            event.into(),
            receipt.into(),
        )
    }

    #[derive(Debug)]
    struct WireBarrier {
        venue: Venue,
        case: ClockCase,
        refreshes: AtomicUsize,
        guards: AtomicUsize,
        sends: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl VenueExtension for WireBarrier {
        fn venue(&self) -> Venue {
            self.venue
        }
        async fn query_quote(&self, inst: &InstrumentAny) -> VenueResult<QuoteTick> {
            self.refreshes.fetch_add(1, Ordering::SeqCst);
            Ok(quote(inst.id(), None))
        }
        async fn submit_native_twap_with_pre_send_guard(
            &self,
            inst: &InstrumentAny,
            _: VenueTwapParams,
            guard: Option<OrderGuard>,
        ) -> VenueResult<u64> {
            let guard = guard.expect("opening TWAP must carry the production wire guard");
            guard.check().unwrap();
            self.guards.fetch_add(1, Ordering::SeqCst);
            match self.case {
                ClockCase::LocalExpiry => {
                    // No new data. Advance only the monotonic writer clock by the receipt
                    // budget. A deadline based solely on event time would still be open.
                    tokio::time::pause();
                    tokio::time::advance(Duration::from_secs(8)).await;
                    tokio::time::resume();
                }
                case => msgbus::publish_quote(
                    switchboard::get_quotes_topic(inst.id()),
                    &quote(inst.id(), Some(case)),
                ),
            }
            guard.check()?;
            self.sends.fetch_add(1, Ordering::SeqCst);
            Ok(123)
        }
    }

    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let mut host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-GUARD"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let ctx = &mut host.ctx;
        let fixture = velo_replay::default_decoder_for_venue(venue).unwrap();
        let inst = fixture.instrument();
        ctx.cache.borrow_mut().add_instrument(inst.clone()).unwrap();
        for case in [
            ClockCase::Future,
            ClockCase::LocalExpiry,
            ClockCase::OldEvent,
        ] {
            for at_wire in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("twap.sqlite3");
                ctx.intent_db = Some(
                    VeloIntentDatabase::open(
                        &path,
                        velo_command::protocol::Environment::Testnet,
                        ctx.account_id,
                    )
                    .unwrap(),
                );
                ctx.risk_gate = RiskAdmissionGate::in_memory(None, Some(Decimal::from(600)));
                let barrier = Arc::new(WireBarrier {
                    venue,
                    case,
                    refreshes: AtomicUsize::new(0),
                    guards: AtomicUsize::new(0),
                    sends: AtomicUsize::new(0),
                });
                ctx.extensions.insert(venue, barrier.clone());
                // A bad cached quote must trigger a venue refresh before admission.
                ctx.cache
                    .borrow_mut()
                    .add_quote(quote(inst.id(), Some(case)))
                    .unwrap();
                let writer = rusqlite::Connection::open(&path).unwrap();
                writer.execute_batch("BEGIN IMMEDIATE").unwrap();
                let err = {
                    let send = ctx.execute_native_twap(
                        inst,
                        OrderSide::Buy,
                        Quantity::from("0.01"),
                        5,
                        false,
                        false,
                        None,
                    );
                    tokio::pin!(send);
                    // Poll through the synchronous refresh and admission to the blocked
                    // record_native_attempt. Replace the cache before allowing SQLite to commit.
                    tokio::select! {
                        biased;
                        reply = &mut send => panic!("expected blocked persistence: {reply:?}"),
                        () = std::future::ready(()) => {}
                    }
                    assert_eq!(barrier.refreshes.load(Ordering::SeqCst), 1);
                    if !at_wire {
                        ctx.cache
                            .borrow_mut()
                            .add_quote(quote(inst.id(), Some(case)))
                            .unwrap();
                    }
                    writer.execute_batch("ROLLBACK").unwrap();
                    send.await.unwrap_err()
                };
                assert_eq!(
                    err.code, "risk_price_guard",
                    "{case:?} at_wire={at_wire}: {err}"
                );
                let reason = match (at_wire, case) {
                    (true, ClockCase::LocalExpiry) => "reason=stale_quote",
                    (true, _) => "reason=book_invalidated",
                    (false, ClockCase::Future) => "reason=future_quote",
                    (false, _) => "reason=stale_quote",
                };
                assert!(err.message.contains(reason), "{err}");
                assert_eq!(barrier.guards.load(Ordering::SeqCst), usize::from(at_wire));
                assert_eq!(barrier.sends.load(Ordering::SeqCst), 0);
                let (total, rejected): (i64, i64) = writer
                    .query_row(
                        "SELECT COUNT(*), COUNT(CASE WHEN venue_order_id IS NULL
                        AND instr(rejection, ?1) > 0 THEN 1 END) FROM native_order_attempts",
                        [reason],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap();
                assert_eq!((total, rejected), (1, 1));
                // A leaked $500 reservation would put this second order over the $600 cap.
                ctx.risk_gate
                    .admit(
                        &ctx.cache.borrow(),
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from("AFTER-REJECTION"),
                            instrument_id: inst.id(),
                            reduce_only: false,
                            notional: Some(Decimal::from(500)),
                        }],
                    )
                    .unwrap();
                drop(writer);
                ctx.intent_db = None;
            }
        }
    });
}

#[test]
fn handover_cancels_or_holds_accepted_strategy_native_twap_with_empty_order_cache() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    use std::sync::Mutex as StdMutex;

    use nautilus_model::{
        enums::OrderSide,
        types::{Currency, Money, Quantity},
    };
    use velo_venues::{
        VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
        VenueTwapParams, VenueTwapStatus,
    };

    #[derive(Debug)]
    struct MockTwapExtension {
        venue: Venue,
        allow_cancel: AtomicBool,
        status: StdMutex<VenueTwapStatus>,
        canceled_ids: StdMutex<Vec<u64>>,
    }

    #[async_trait::async_trait]
    impl VenueExtension for MockTwapExtension {
        fn venue(&self) -> Venue {
            self.venue
        }

        async fn submit_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _params: VenueTwapParams,
        ) -> VenueResult<u64> {
            *self.status.lock().unwrap() = VenueTwapStatus::Activated;
            Ok(4242)
        }

        async fn cancel_native_twap(
            &self,
            _instrument: &InstrumentAny,
            twap_id: u64,
        ) -> VenueResult<()> {
            if !self.allow_cancel.load(Ordering::Acquire) {
                return Err(VenueError::rejected(
                    "cancel_failed",
                    "simulated venue cancel failure",
                ));
            }
            self.canceled_ids.lock().unwrap().push(twap_id);
            *self.status.lock().unwrap() = VenueTwapStatus::Terminated;
            Ok(())
        }

        async fn query_twap_history(
            &self,
            instrument: &InstrumentAny,
            _limit: Option<usize>,
        ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
            Ok(vec![VenueTwapHistoryEntry {
                twap_id: Some(4242),
                instrument_id: instrument.id(),
                side: OrderSide::Buy,
                quantity: Quantity::from("0.01"),
                executed_qty: Quantity::from("0"),
                executed_notional: Decimal::ZERO,
                minutes: 10,
                reduce_only: false,
                randomize: false,
                status: *self.status.lock().unwrap(),
                ts_created: UnixNanos::from(1),
                ts_event: UnixNanos::from(2),
            }])
        }
    }

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-TWAP-HO"),
            venue,
            Money::new(10_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("twap_handover.sqlite");
        let account_id = host.ctx.account_id;
        let mock_ext = Arc::new(MockTwapExtension {
            venue,
            allow_cancel: AtomicBool::new(false),
            status: StdMutex::new(VenueTwapStatus::Activated),
            canceled_ids: StdMutex::new(Vec::new()),
        });
        let mock_ext_ref = Arc::clone(&mock_ext);

        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.intent_db = Some(VeloIntentDatabase::open(
                &db_path,
                velo_command::protocol::Environment::Testnet,
                account_id,
            )?);
            ctx.extensions.insert(venue, mock_ext_ref.clone());
            let inst = ctx.resolve_instrument("btc").unwrap();
            let strat_a = StrategyId::from("VELO-STRAT-TWAP-SRC");

            // Submit accepted native TWAP via the typed strategy execution path.
            let trade = StrategyTrade::Twap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                minutes: 10,
                randomize: false,
                reduce_only: false,
            };
            let res = ctx
                .execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap();
            assert!(matches!(
                res.exchange,
                Some(ExchangeResult::TwapPlaced(ref placed)) if placed.twap_id == 4242
            ));
            // A replacement instance may reuse the strategy ID. Neither scope
            // may reach a native TWAP from the earlier run.
            let denied = ctx
                .execute_strategy_trade_with_epoch(
                    strat_a,
                    2,
                    &StrategyTrade::CancelTwap {
                        instrument_id: inst.id(),
                        twap_id: "4242".into(),
                    },
                    &inst,
                )
                .await
                .unwrap_err();
            assert_eq!(denied.code, "twap_ownership_denied");
            let batch = ctx
                .execute_strategy_trade_with_epoch(
                    strat_a,
                    2,
                    &StrategyTrade::CancelAllOwned {},
                    &inst,
                )
                .await
                .unwrap();
            let Some(ExchangeResult::CancelBatch(batch)) = batch.exchange else {
                panic!()
            };
            assert!(batch.items.is_empty());

            // Standard order cache and `pending_native_attempts` are both empty!
            assert!(
                ctx.cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );
            assert!(
                ctx.intent_db
                    .as_ref()
                    .unwrap()
                    .pending_native_attempts()
                    .unwrap()
                    .is_empty()
            );

            // 1. When TWAP cancel cannot succeed, handover MUST hold with `TWAP-4242`!
            let held_err = ctx
                .cancel_strategy_orders_for_handover(
                    strat_a,
                    Some(inst.id()),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap_err();
            assert_eq!(held_err.code, "handover_unresolved_orders");
            assert!(
                held_err.message.contains("TWAP-4242"),
                "{}",
                held_err.message
            );

            // 2. Once venue cancels and `twapHistory` confirms `Terminated`, handover succeeds!
            mock_ext_ref.allow_cancel.store(true, Ordering::Release);
            let canceled = ctx
                .cancel_strategy_orders_for_handover(
                    strat_a,
                    Some(inst.id()),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap();
            assert_eq!(canceled, 1);
            assert_eq!(*mock_ext_ref.canceled_ids.lock().unwrap(), vec![4242]);
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn handover_tracks_strategy_native_twap_across_outcome_unknown_and_resolve_twap() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    use std::sync::Mutex as StdMutex;

    use nautilus_model::{
        enums::OrderSide,
        types::{Currency, Money, Quantity},
    };
    use velo_venues::{
        VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
        VenueTwapParams, VenueTwapStatus,
    };

    #[derive(Debug)]
    struct UnknownThenRecoverTwapExt {
        venue: Venue,
        allow_cancel: AtomicBool,
        status: StdMutex<VenueTwapStatus>,
    }

    #[async_trait::async_trait]
    impl VenueExtension for UnknownThenRecoverTwapExt {
        fn venue(&self) -> Venue {
            self.venue
        }

        async fn submit_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _params: VenueTwapParams,
        ) -> VenueResult<u64> {
            Err(VenueError::outcome_unknown(
                "twap_submit_unknown",
                "simulated network drop after submit",
            ))
        }

        async fn cancel_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _twap_id: u64,
        ) -> VenueResult<()> {
            if !self.allow_cancel.load(Ordering::Acquire) {
                return Err(VenueError::rejected("cancel_failed", "still active"));
            }
            *self.status.lock().unwrap() = VenueTwapStatus::Terminated;
            Ok(())
        }

        async fn query_twap_history(
            &self,
            instrument: &InstrumentAny,
            _limit: Option<usize>,
        ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
            Ok(vec![VenueTwapHistoryEntry {
                twap_id: Some(7777),
                instrument_id: instrument.id(),
                side: OrderSide::Buy,
                quantity: Quantity::from("0.01"),
                executed_qty: Quantity::from("0"),
                executed_notional: Decimal::ZERO,
                minutes: 10,
                reduce_only: false,
                randomize: false,
                status: *self.status.lock().unwrap(),
                ts_created: UnixNanos::from(1),
                ts_event: UnixNanos::from(2),
            }])
        }
    }

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-TWAP-UNK"),
            venue,
            Money::new(10_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("twap_unknown_resolve.sqlite");
        let account_id = host.ctx.account_id;
        let mock_ext = Arc::new(UnknownThenRecoverTwapExt {
            venue,
            allow_cancel: AtomicBool::new(false),
            status: StdMutex::new(VenueTwapStatus::Activated),
        });

        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.intent_db = Some(VeloIntentDatabase::open(
                &db_path,
                velo_command::protocol::Environment::Testnet,
                account_id,
            )?);
            ctx.extensions.insert(venue, mock_ext.clone());
            let inst = ctx.resolve_instrument("btc").unwrap();
            let strat_a = StrategyId::from("VELO-STRAT-UNK-TWAP");

            // 1. Strategy submits native TWAP and gets `OutcomeUnknown`.
            let trade = StrategyTrade::Twap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                minutes: 10,
                randomize: false,
                reduce_only: false,
            };
            let submit_err = ctx
                .execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap_err();
            assert_eq!(submit_err.code, "twap_submit_unknown");

            let pending = ctx
                .intent_db
                .as_ref()
                .unwrap()
                .pending_native_attempts()
                .unwrap();
            assert_eq!(pending.len(), 1);
            let seq = pending[0].sequence;

            // 2. Operator resolves the unknown attempt as accepted venue TWAP ID 7777.
            ctx.resolve_unknown_native_twap(seq, Some(7777), Some("btc"))
                .await
                .unwrap();
            assert!(
                ctx.intent_db
                    .as_ref()
                    .unwrap()
                    .pending_native_attempts()
                    .unwrap()
                    .is_empty(),
                "resolved row drops out of pending_native_attempts"
            );
            assert!(
                ctx.cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty(),
                "standard order cache is empty"
            );

            // 3. Handover MUST still track recovered TWAP 7777 and hold while cancel fails!
            let held = ctx
                .cancel_strategy_orders_for_handover(
                    strat_a,
                    Some(inst.id()),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap_err();
            assert_eq!(held.code, "handover_unresolved_orders");
            assert!(held.message.contains("TWAP-7777"), "{}", held.message);

            // 4. Once cancel succeeds and history confirms Terminated, handover completes!
            mock_ext.allow_cancel.store(true, Ordering::Release);
            let canceled = ctx
                .cancel_strategy_orders_for_handover(
                    strat_a,
                    Some(inst.id()),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap();
            assert_eq!(canceled, 1);
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn handover_sees_terminal_twap_beyond_default_50_row_history_limit() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    use std::sync::atomic::AtomicUsize;

    use nautilus_model::{
        enums::OrderSide,
        types::{Currency, Money, Quantity},
    };
    use velo_venues::{
        VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
        VenueTwapParams, VenueTwapStatus,
    };

    #[derive(Debug)]
    struct DeepHistoryTwapExt {
        venue: Venue,
        cancel_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl VenueExtension for DeepHistoryTwapExt {
        fn venue(&self) -> Venue {
            self.venue
        }

        async fn submit_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _params: VenueTwapParams,
        ) -> VenueResult<u64> {
            Ok(1001)
        }

        async fn cancel_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _twap_id: u64,
        ) -> VenueResult<()> {
            self.cancel_calls.fetch_add(1, Ordering::Relaxed);
            Err(VenueError::rejected(
                "twap_already_finished",
                "cannot cancel terminal TWAP",
            ))
        }

        async fn query_twap_history(
            &self,
            instrument: &InstrumentAny,
            limit: Option<usize>,
        ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
            // Mirror Hyperliquid's `limit.or(Some(50))` truncation with 60 newer rows ahead of 1001.
            let mut rows = Vec::with_capacity(61);
            for idx in 0..60u64 {
                rows.push(VenueTwapHistoryEntry {
                    twap_id: Some(2000 + idx),
                    instrument_id: instrument.id(),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.01"),
                    executed_qty: Quantity::from("0.01"),
                    executed_notional: Decimal::ZERO,
                    minutes: 5,
                    reduce_only: false,
                    randomize: false,
                    status: VenueTwapStatus::Finished,
                    ts_created: UnixNanos::from(1000 + idx),
                    ts_event: UnixNanos::from(2000 + idx),
                });
            }
            rows.push(VenueTwapHistoryEntry {
                twap_id: Some(1001),
                instrument_id: instrument.id(),
                side: OrderSide::Buy,
                quantity: Quantity::from("0.01"),
                executed_qty: Quantity::from("0.01"),
                executed_notional: Decimal::ZERO,
                minutes: 5,
                reduce_only: false,
                randomize: false,
                status: VenueTwapStatus::Finished,
                ts_created: UnixNanos::from(10),
                ts_event: UnixNanos::from(20),
            });
            if let Some(cap) = limit.or(Some(50)) {
                rows.truncate(cap);
            }
            Ok(rows)
        }
    }

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-TWAP-DEEP"),
            venue,
            Money::new(10_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let mock_ext = Arc::new(DeepHistoryTwapExt {
            venue,
            cancel_calls: AtomicUsize::new(0),
        });

        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.extensions.insert(venue, mock_ext.clone());
            let inst = ctx.resolve_instrument("btc").unwrap();
            let strat_a = StrategyId::from("VELO-STRAT-OLD-TWAP");

            let trade = StrategyTrade::Twap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                minutes: 5,
                randomize: false,
                reduce_only: false,
            };
            ctx.execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap();

            // Even though 1001 sits at row index 60 (outside the default 50-row window) and
            // cancel_native_twap rejects, handover queries unbounded history (`Some(usize::MAX)`),
            // sees Finished, prunes 1001, skips cancel, and completes cleanly!
            let canceled = ctx
                .cancel_strategy_orders_for_handover(
                    strat_a,
                    Some(inst.id()),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap();
            assert_eq!(canceled, 0);
            assert_eq!(mock_ext.cancel_calls.load(Ordering::Relaxed), 0);
            assert!(ctx.strategy_native_twaps.borrow().is_empty());
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn handover_cancels_multiple_slow_twaps_concurrently_within_budget() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    use std::sync::{
        Mutex as StdMutex,
        atomic::{AtomicU64, AtomicUsize},
    };

    use nautilus_model::{
        enums::OrderSide,
        types::{Currency, Money, Quantity},
    };
    use velo_venues::{
        VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry, VenueTwapParams,
        VenueTwapStatus,
    };

    #[derive(Debug)]
    struct SlowMultiTwapExt {
        venue: Venue,
        next_id: AtomicU64,
        cancel_delay: Duration,
        history_calls: AtomicUsize,
        statuses: StdMutex<HashMap<u64, VenueTwapStatus>>,
    }

    #[async_trait::async_trait]
    impl VenueExtension for SlowMultiTwapExt {
        fn venue(&self) -> Venue {
            self.venue
        }

        async fn submit_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _params: VenueTwapParams,
        ) -> VenueResult<u64> {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            self.statuses
                .lock()
                .unwrap()
                .insert(id, VenueTwapStatus::Activated);
            Ok(id)
        }

        async fn cancel_native_twap(
            &self,
            _instrument: &InstrumentAny,
            twap_id: u64,
        ) -> VenueResult<()> {
            tokio::time::sleep(self.cancel_delay).await;
            self.statuses
                .lock()
                .unwrap()
                .insert(twap_id, VenueTwapStatus::Terminated);
            Ok(())
        }

        async fn query_twap_history(
            &self,
            instrument: &InstrumentAny,
            _limit: Option<usize>,
        ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
            self.history_calls.fetch_add(1, Ordering::Relaxed);
            let rows = self
                .statuses
                .lock()
                .unwrap()
                .iter()
                .map(|(&twap_id, &status)| VenueTwapHistoryEntry {
                    twap_id: Some(twap_id),
                    instrument_id: instrument.id(),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.01"),
                    executed_qty: Quantity::from("0"),
                    executed_notional: Decimal::ZERO,
                    minutes: 5,
                    reduce_only: false,
                    randomize: false,
                    status,
                    ts_created: UnixNanos::from(1),
                    ts_event: UnixNanos::from(2),
                })
                .collect();
            Ok(rows)
        }
    }

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-TWAP-CONC"),
            venue,
            Money::new(10_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let mock_ext = Arc::new(SlowMultiTwapExt {
            venue,
            next_id: AtomicU64::new(8001),
            cancel_delay: Duration::from_millis(250),
            history_calls: AtomicUsize::new(0),
            statuses: StdMutex::new(HashMap::new()),
        });

        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.extensions.insert(venue, mock_ext.clone());
            let inst = ctx.resolve_instrument("btc").unwrap();
            let strat_a = StrategyId::from("VELO-STRAT-MULTI-TWAP");

            let trade = StrategyTrade::Twap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                minutes: 5,
                randomize: false,
                reduce_only: false,
            };
            ctx.execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap();
            ctx.execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap();

            // 2 cancels x 250ms = 500ms sequential, ~250ms concurrent.
            // Tight 450ms deadline proves concurrent `join_all` cancellation AND batched
            // per-instrument history lookup (1 before + 1 after = 2 calls, not 4!).
            let started = tokio::time::Instant::now();
            let canceled = ctx
                .cancel_strategy_orders_for_handover(
                    strat_a,
                    Some(inst.id()),
                    started + Duration::from_millis(450),
                )
                .await
                .unwrap();
            assert_eq!(canceled, 2);
            assert_eq!(mock_ext.history_calls.load(Ordering::Relaxed), 2);
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn handover_catches_native_twap_resolved_during_in_flight_handover() {
    use std::sync::{Mutex as StdMutex, atomic::AtomicUsize};

    use nautilus_model::{
        enums::OrderSide,
        types::{Currency, Money, Quantity},
    };
    use velo_venues::{
        VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
        VenueTwapParams, VenueTwapStatus,
    };

    #[derive(Debug)]
    struct ConcurrentResolveTwapExt {
        venue: Venue,
        submit_count: AtomicUsize,
        allow_cancel_b: AtomicBool,
        cancel_a_entered: Arc<tokio::sync::Notify>,
        cancel_a_release: Arc<tokio::sync::Notify>,
        statuses: StdMutex<HashMap<u64, VenueTwapStatus>>,
        canceled_ids: StdMutex<Vec<u64>>,
    }

    #[async_trait::async_trait]
    impl VenueExtension for ConcurrentResolveTwapExt {
        fn venue(&self) -> Venue {
            self.venue
        }

        async fn submit_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _params: VenueTwapParams,
        ) -> VenueResult<u64> {
            match self.submit_count.fetch_add(1, Ordering::Relaxed) {
                0 => {
                    self.statuses
                        .lock()
                        .unwrap()
                        .insert(4242, VenueTwapStatus::Activated);
                    Ok(4242)
                }
                1 => {
                    self.statuses
                        .lock()
                        .unwrap()
                        .insert(7777, VenueTwapStatus::Activated);
                    Err(VenueError::outcome_unknown(
                        "twap_submit_unknown",
                        "simulated network drop for TWAP B",
                    ))
                }
                2 => {
                    self.statuses
                        .lock()
                        .unwrap()
                        .insert(5252, VenueTwapStatus::Activated);
                    Ok(5252)
                }
                _ => {
                    self.statuses
                        .lock()
                        .unwrap()
                        .insert(8888, VenueTwapStatus::Activated);
                    Err(VenueError::outcome_unknown(
                        "twap_submit_unknown",
                        "simulated network drop for TWAP C",
                    ))
                }
            }
        }

        async fn cancel_native_twap(
            &self,
            _instrument: &InstrumentAny,
            twap_id: u64,
        ) -> VenueResult<()> {
            if twap_id == 4242 || twap_id == 5252 {
                self.cancel_a_entered.notify_one();
                self.cancel_a_release.notified().await;
            }
            if twap_id == 7777 && !self.allow_cancel_b.load(Ordering::Acquire) {
                return Err(VenueError::rejected("cancel_failed", "TWAP B still active"));
            }
            self.canceled_ids.lock().unwrap().push(twap_id);
            self.statuses
                .lock()
                .unwrap()
                .insert(twap_id, VenueTwapStatus::Terminated);
            Ok(())
        }

        async fn query_twap_history(
            &self,
            instrument: &InstrumentAny,
            _limit: Option<usize>,
        ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
            let rows = self
                .statuses
                .lock()
                .unwrap()
                .iter()
                .map(|(&twap_id, &status)| VenueTwapHistoryEntry {
                    twap_id: Some(twap_id),
                    instrument_id: instrument.id(),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.01"),
                    executed_qty: Quantity::from("0"),
                    executed_notional: Decimal::ZERO,
                    minutes: 5,
                    reduce_only: false,
                    randomize: false,
                    status,
                    ts_created: UnixNanos::from(1),
                    ts_event: UnixNanos::from(2),
                })
                .collect();
            Ok(rows)
        }
    }

    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-TWAP-RACE"),
            venue,
            Money::new(10_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("twap_concurrent_resolve.sqlite");
        let account_id = host.ctx.account_id;
        let cancel_a_entered = Arc::new(tokio::sync::Notify::new());
        let cancel_a_release = Arc::new(tokio::sync::Notify::new());
        let mock_ext = Arc::new(ConcurrentResolveTwapExt {
            venue,
            submit_count: AtomicUsize::new(0),
            allow_cancel_b: AtomicBool::new(false),
            cancel_a_entered: Arc::clone(&cancel_a_entered),
            cancel_a_release: Arc::clone(&cancel_a_release),
            statuses: StdMutex::new(HashMap::new()),
            canceled_ids: StdMutex::new(Vec::new()),
        });

        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.intent_db = Some(VeloIntentDatabase::open(
                &db_path,
                velo_command::protocol::Environment::Testnet,
                account_id,
            )?);
            ctx.extensions.insert(venue, mock_ext.clone());
            let inst = ctx.resolve_instrument("btc").unwrap();
            let strat_a = StrategyId::from("VELO-STRAT-RACE-TWAP");
            let trade = StrategyTrade::Twap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                minutes: 5,
                randomize: false,
                reduce_only: false,
            };

            // Case 1: Submit TWAP A (4242, accepted) and TWAP B (OutcomeUnknown -> resolved to 7777
            // while TWAP A's cancel RPC is blocked). TWAP B cannot be canceled, so handover MUST
            // catch TWAP-7777 and hold fail-closed instead of returning Ok!
            ctx.execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap();
            let _ = ctx
                .execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap_err();
            let seq_b = ctx
                .intent_db
                .as_ref()
                .unwrap()
                .pending_native_attempts()
                .unwrap()[0]
                .sequence;

            let ctx_for_ho = ctx.clone();
            let inst_id = inst.id();
            let ho_task = tokio::task::spawn_local(async move {
                ctx_for_ho
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst_id),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
            });

            // Wait until handover is mid-flight canceling TWAP 4242, then resolve pending TWAP B!
            cancel_a_entered.notified().await;
            ctx.resolve_unknown_native_twap(seq_b, Some(7777), Some("btc"))
                .await
                .unwrap();
            cancel_a_release.notify_one();

            let held = ho_task.await.unwrap().unwrap_err();
            assert_eq!(held.code, "handover_unresolved_orders");
            assert!(
                held.message.contains("TWAP-7777"),
                "newly resolved TWAP-7777 must not escape handover: {}",
                held.message
            );

            // Clean up TWAP 7777 now that cancel is allowed.
            mock_ext.allow_cancel_b.store(true, Ordering::Release);
            assert_eq!(
                ctx.cancel_strategy_orders_for_handover(
                    strat_a,
                    Some(inst_id),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap(),
                1
            );

            // Case 2: Repeat with TWAP 5252 (accepted) + TWAP C (OutcomeUnknown -> resolved to
            // 8888 while 5252's cancel is blocked), where 8888 CAN be canceled: handover loops,
            // cancels + verifies BOTH 5252 and 8888, and returns Ok(2)!
            ctx.execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap();
            let _ = ctx
                .execute_strategy_trade(strat_a, &trade, &inst)
                .await
                .unwrap_err();
            let seq_c = ctx
                .intent_db
                .as_ref()
                .unwrap()
                .pending_native_attempts()
                .unwrap()[0]
                .sequence;

            let ctx_for_ho2 = ctx.clone();
            let ho_task2 = tokio::task::spawn_local(async move {
                ctx_for_ho2
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst_id),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
            });

            cancel_a_entered.notified().await;
            ctx.resolve_unknown_native_twap(seq_c, Some(8888), Some("btc"))
                .await
                .unwrap();
            cancel_a_release.notify_one();

            let canceled = ho_task2.await.unwrap().unwrap();
            assert_eq!(canceled, 2);
            assert!(ctx.strategy_native_twaps.borrow().is_empty());
            assert!(ctx.strategy_pending_native_twaps.borrow().is_empty());
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn effective_reconcile_grace_and_wave_scaled_position_timeout_respect_budgets() {
    let now = Instant::now();
    // Without startup_deadline: returns configured grace unchanged.
    assert_eq!(
        compute_effective_reconcile_grace(Duration::from_secs(4), None, now),
        Duration::from_secs(4)
    );
    // Plenty of remaining budget: capped at configured grace (4s).
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_secs(18)),
            now,
        ),
        Duration::from_secs(4)
    );
    // Tight remaining budget (2s > 1s headroom): leaves 500ms headroom -> 1.5s grace.
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_secs(2)),
            now,
        ),
        Duration::from_millis(1_500)
    );
    // Near-deadline remaining budget (<= 1s): immediately parks with ZERO inline wait!
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_millis(800)),
            now,
        ),
        Duration::ZERO
    );
    assert_eq!(
        compute_effective_reconcile_grace(Duration::from_secs(4), Some(now), now),
        Duration::ZERO
    );

    // Wave-scaled outer timeout:
    // 1..=16 DEXes -> 20s floor; 65 DEXes (5 waves) -> 39s; 296 DEXes (19 waves) -> 123s.
    assert_eq!(
        position_snapshot_timeout_for_dexes(1),
        Duration::from_secs(20)
    );
    assert_eq!(
        position_snapshot_timeout_for_dexes(16),
        Duration::from_secs(20)
    );
    assert_eq!(
        position_snapshot_timeout_for_dexes(32),
        Duration::from_secs(21)
    );
    assert_eq!(
        position_snapshot_timeout_for_dexes(65),
        Duration::from_secs(39)
    );
    assert_eq!(
        position_snapshot_timeout_for_dexes(296),
        Duration::from_secs(123)
    );
}

#[test]
fn sync_account_requires_complete_snapshot_even_without_limits() {
    use nautilus_model::{
        enums::{AccountType, OrderSide},
        events::AccountState,
        types::{AccountBalance, Money},
    };
    use velo_venues::{
        VenueExtension, VenueOpenOrder, VenuePositionSnapshot, VenueResult, VenueTwapHistoryEntry,
    };
    #[derive(Debug)]
    struct OtherClient {
        account: AccountId,
        id: InstrumentId,
        has_order: AtomicBool,
        missing_position: AtomicBool,
        missing_price: AtomicBool,
    }
    #[async_trait::async_trait]
    impl VenueExtension for OtherClient {
        fn venue(&self) -> Venue {
            self.id.venue
        }
        async fn query_account_state(&self) -> VenueResult<AccountState> {
            let cash = Money::from("1234 USDC");
            Ok(AccountState::new(
                self.account,
                AccountType::Margin,
                vec![AccountBalance::new(cash, Money::from("0 USDC"), cash)],
                vec![],
                true,
                nautilus_core::UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(1),
                None,
            ))
        }
        async fn query_all_position_snapshots(
            &self,
            _: &[InstrumentAny],
        ) -> VenueResult<VenuePositionSnapshot> {
            let mut snapshot = VenuePositionSnapshot::default();
            if self.missing_position.load(Ordering::SeqCst) {
                snapshot.failed_clearinghouses.push("missing".into());
            } else {
                snapshot.covered_instruments.insert(self.id);
            }
            Ok(snapshot)
        }
        async fn query_all_twap_history(
            &self,
            _: &[InstrumentAny],
        ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
            Ok(Vec::new())
        }
        async fn query_open_orders(&self, _: &[InstrumentAny]) -> VenueResult<Vec<VenueOpenOrder>> {
            if !self.has_order.load(Ordering::SeqCst) {
                return Ok(vec![]);
            }
            Ok(vec![VenueOpenOrder {
                instrument_id: self.id,
                venue_order_id: "789".into(),
                cloid: None,
                side: OrderSide::Buy,
                quantity: Decimal::from(3),
                filled_qty: Decimal::ONE,
                order_type: nautilus_model::enums::OrderType::Limit,
                time_in_force: nautilus_model::enums::TimeInForce::Gtc,
                post_only: false,
                ts_accepted: UnixNanos::from(100),
                limit_price: (!self.missing_price.load(Ordering::SeqCst))
                    .then_some(Decimal::from(100)),
                trigger_price: None,
                reduce_only: false,
            }])
        }
    }
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let mut host = LiveNodeHost::build_paper(
                &registry,
                TraderId::from("TRADER-EXT"),
                venue,
                Money::from("1000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let ctx = &mut host.ctx;
            let fixture = velo_replay::default_decoder_for_venue(venue).unwrap();
            let inst = fixture.instrument();
            ctx.cache.borrow_mut().add_instrument(inst.clone()).unwrap();
            let venue_state = Arc::new(OtherClient {
                account: ctx.account_id,
                id: inst.id(),
                has_order: AtomicBool::new(true),
                missing_position: AtomicBool::new(true),
                missing_price: AtomicBool::new(false),
            });
            ctx.extensions.insert(venue, venue_state.clone());
            ctx.live_execution_enabled = true;
            ctx.risk_gate.set_orphan_reconcile_required(true);
            let error = ctx.reconcile_account_recovery().await.unwrap_err();
            assert!(error.contains("Incomplete clearinghouse"), "{error}");
            assert!(ctx.risk_gate.account_reconcile_blocking());
            assert!(ctx.query_open_orders_from_cache(None).is_empty());
            venue_state.missing_position.store(false, Ordering::SeqCst);
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(!ctx.risk_gate.account_reconcile_blocking());
            let command = velo_command::dsl::compile("query orders").unwrap();
            let result = ctx.execute_manual_command(&command, None).await.unwrap();
            let Some(ExchangeResult::Orders(orders)) = result.exchange else {
                panic!("missing open orders");
            };
            assert_eq!(orders.len(), 1);
            assert_eq!(orders[0].venue_order_id.as_str(), "789");
            assert_eq!(orders[0].filled_qty.as_decimal(), Decimal::ONE);
            assert_eq!(orders[0].quantity.as_decimal(), Decimal::from(3));
            assert_eq!(
                orders[0].order_status,
                nautilus_model::enums::OrderStatus::PartiallyFilled
            );
            assert_eq!(
                ctx.query_account_from_cache().unwrap().balances[0].total,
                Money::from("1234 USDC")
            );
            // Unavailable history must not quietly turn into an empty local result.
            for cmd in ["query history", "query fills", "query order 789"] {
                let command = velo_command::dsl::compile(cmd).unwrap();
                assert!(
                    ctx.execute_manual_command(&command, None).await.is_err(),
                    "{cmd}"
                );
            }
            venue_state.missing_price.store(true, Ordering::SeqCst);
            assert!(ctx.reconcile_account_recovery().await.is_err());
            assert!(ctx.risk_gate.account_reconcile_blocking());
            assert_eq!(ctx.query_open_orders_from_cache(None).len(), 1);
            venue_state.has_order.store(false, Ordering::SeqCst);
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(ctx.query_open_orders_from_cache(None).is_empty());
            assert!(!ctx.risk_gate.account_reconcile_blocking());
        });
}

#[test]
fn strategy_order_amend_batch_fail_fast_without_http_fallback_when_quote_missing_or_stale() {
    use nautilus_core::time::get_atomic_clock_realtime;
    use nautilus_model::{
        data::QuoteTick,
        enums::{OrderSide, TimeInForce},
        identifiers::StrategyId,
        orders::{OrderAny, limit::LimitOrder},
        types::{Money, Price, Quantity},
    };
    use std::sync::atomic::AtomicUsize;
    use velo_command::strategy::{StrategyBatchOrder, StrategyTrade};
    use velo_venues::VenueResult;

    #[derive(Debug)]
    struct CountingQuoteExtension {
        venue: Venue,
        quote_http_calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl VenueExtension for CountingQuoteExtension {
        fn venue(&self) -> Venue {
            self.venue
        }

        async fn query_quote(&self, inst: &InstrumentAny) -> VenueResult<QuoteTick> {
            self.quote_http_calls.fetch_add(1, Ordering::SeqCst);
            let now = get_atomic_clock_realtime().get_time_ns();
            Ok(QuoteTick::new(
                inst.id(),
                Price::from("50000.0"),
                Price::from("50001.0"),
                Quantity::from("1.0"),
                Quantity::from("1.0"),
                now,
                now,
            ))
        }
    }

    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-NO-HTTP"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let fixture = velo_replay::default_decoder_for_venue(venue).unwrap();
        let InstrumentAny::CryptoPerpetual(mut eth_perp) = fixture.instrument().clone() else {
            panic!("fixture must be a perpetual");
        };
        eth_perp.id = InstrumentId::new(
            nautilus_model::identifiers::Symbol::from("NOQUOTE-USD-PERP"),
            venue,
        );
        eth_perp.raw_symbol = nautilus_model::identifiers::Symbol::from("NOQUOTE");
        let inst = InstrumentAny::CryptoPerpetual(eth_perp);
        let quote_http_calls = Arc::new(AtomicUsize::new(0));
        let quote_http_calls_check = Arc::clone(&quote_http_calls);
        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.cache.borrow_mut().add_instrument(inst.clone()).unwrap();
            ctx.extensions.insert(
                venue,
                Arc::new(CountingQuoteExtension {
                    venue,
                    quote_http_calls: Arc::clone(&quote_http_calls),
                }),
            );
            ctx.risk_gate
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
            ctx.cache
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
            };
            let amend_trade = StrategyTrade::Amend {
                instrument_id: inst.id(),
                order_id: cid.to_string(),
                price: Some("49900".to_owned()),
                amount: None,
            };
            let batch_legs = vec![StrategyBatchOrder::Limit {
                side: OrderSide::Buy,
                amount: "0.01".to_owned(),
                price: "50000".to_owned(),
                tif: None,
                reduce_only: false,
            }];

            // Case 1: Cache has no quote at all -> immediate quote_unavailable with 0 HTTP calls.
            let err = ctx
                .execute_strategy_trade(strategy_id, &limit_trade, &inst)
                .await
                .unwrap_err();
            assert_eq!(err.code, "quote_unavailable", "{err:?}");

            let err = ctx
                .execute_strategy_trade(strategy_id, &amend_trade, &inst)
                .await
                .unwrap_err();
            assert_eq!(err.code, "quote_unavailable", "{err:?}");

            let err = ctx
                .execute_strategy_batch(strategy_id, &batch_legs, &inst)
                .await
                .unwrap_err();
            assert_eq!(err.code, "quote_unavailable", "{err:?}");
            assert_eq!(quote_http_calls.load(Ordering::SeqCst), 0);

            // Case 2: Cache has a stale quote (60s old > 5s budget) -> immediate quote_stale with 0 HTTP calls.
            let stale_ts = get_atomic_clock_realtime()
                .get_time_ns()
                .as_u64()
                .saturating_sub(60_000_000_000);
            ctx.cache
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

            let err = ctx
                .execute_strategy_trade(strategy_id, &limit_trade, &inst)
                .await
                .unwrap_err();
            assert_eq!(err.code, "quote_stale", "{err:?}");

            let err = ctx
                .execute_strategy_trade(strategy_id, &amend_trade, &inst)
                .await
                .unwrap_err();
            assert_eq!(err.code, "quote_stale", "{err:?}");

            let err = ctx
                .execute_strategy_batch(strategy_id, &batch_legs, &inst)
                .await
                .unwrap_err();
            assert_eq!(err.code, "quote_stale", "{err:?}");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(quote_http_calls_check.load(Ordering::SeqCst), 0);
    }));
}
