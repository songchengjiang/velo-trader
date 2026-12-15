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

use super::{lifecycle::WatcherGuard, *};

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
        let mock_ext = Arc::new(MockTwapExtension {
            venue,
            allow_cancel: AtomicBool::new(false),
            status: StdMutex::new(VenueTwapStatus::Activated),
            canceled_ids: StdMutex::new(Vec::new()),
        });
        let mock_ext_ref = Arc::clone(&mock_ext);

        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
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

            // Standard order cache is empty!
            assert!(
                ctx.cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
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

#[test]
fn stateless_execute_kill_switch_halts_freezes_cancels_and_audits() {
    use nautilus_model::types::Money;
    use velo_command::protocol::NukeTaskState;
    use velo_storage::AuditLog;

    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let audit_path = dir.path().join("audit.jsonl");

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = LiveNodeHost::build_paper(
            &registry,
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
            ctx.audit_log = audit_log;
            // Wait for fixture quote to populate cache, then place a resting limit order.
            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            tokio::time::timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("fixture quote");
            let buy_cmd = velo_command::dsl::compile("limit buy 0.01 at 49000").unwrap();
            ctx.execute_manual_command(&buy_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(
                !ctx.cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );

            let report = crate::nuke_manager::execute_kill_switch(&ctx, None, false)
                .await
                .unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched);
            assert!(ctx.risk_gate.settings().paused);
            assert!(!report.canceled_orders.is_empty());
            let _ = std::mem::replace(&mut ctx.audit_log, AuditLog::noop());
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
