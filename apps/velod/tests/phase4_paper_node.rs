//! Phase 4 integration test verifying `--environment paper` hosted on Nautilus `LiveNode`
//! with `LiveNodeBuilder::add_simulated_exec_client` (Architecture Decision D5).

use std::{sync::Mutex, time::Duration};

static PAPER_NODE_LOCK: Mutex<()> = Mutex::new(());

use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    msgbus::{self, switchboard::get_quotes_topic},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId, Venue},
    orders::{MarketOrder, OrderAny},
    types::{Currency, Money, Quantity},
};
use tokio::{sync::mpsc, time::timeout};
use velo_command::{
    dsl::compile as parse_command,
    protocol::ExchangeResult,
    strategy::StrategyExecutionEvent,
};
use velo_venues::VenueRegistry;
use velod::{
    bridge::{
        BridgeLiveWaiters, BridgeMarketEvent, BridgeSubscriptions, BridgeTelemetry,
        VeloStrategyBridge,
    },
    live_host::LiveNodeHost,
    manual_desk::MANUAL_DESK_STRATEGY_ID,
};

#[test]
fn paper_live_node_executes_manual_and_strategy_orders_through_simulated_exec_client() {
    let _guard = PAPER_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tx, mut rx) = mpsc::channel::<Result<(), String>>(1);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            local.block_on(&rt, async {
                let registry = VenueRegistry::with_defaults();
                let host = LiveNodeHost::build_paper(
                    &registry,
                    TraderId::from("TRADER-PAPER"),
                    Venue::from("HYPERLIQUID"),
                    Money::new(100_000.0, Currency::USDC()),
                    true, // offline deterministic fixture data client
                    None,
                    None,
                    None,
                )
                .unwrap();

                host.run_hosted(|ctx| async move {
                    timeout(Duration::from_secs(5), async {
                        while !ctx.is_running() {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Paper LiveNode did not reach Running");

                    // Wait for fixture data client initial instrument + quote to populate Cache
                    let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
                    timeout(Duration::from_secs(3), async {
                        while ctx.cache.borrow().quote(&btc_id).is_none() {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Paper fixture quote did not populate Cache");

                    // 1. Manual market buy via VeloManualDesk -> RiskEngine -> LiveSimulatedPaperClient (SimulatedExchange)
                    let quote_topic = get_quotes_topic(btc_id);
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 0);
                    let buy_cmd = parse_command("buy 0.1").unwrap();
                    let (first, second) = tokio::join!(
                        ctx.execute_manual_command(&buy_cmd, Some("BTC")),
                        ctx.execute_manual_command(&buy_cmd, Some("BTC-USD-PERP.HYPERLIQUID")),
                    );
                    for result in [first, second] {
                        let buy_res = result.unwrap();
                        assert!(
                            matches!(buy_res.exchange, Some(ExchangeResult::Order(_))),
                            "Expected paper simulated order report, got {:?}",
                            buy_res.exchange
                        );
                    }
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 1);
                    assert_eq!(ctx.data_engine.borrow().subscribed_quotes(), [btc_id]);

                    // 2. Verify balance & position reflected in Cache/Portfolio
                    let pos_cmd = parse_command("query positions").unwrap();
                    let pos_res = ctx
                        .execute_manual_command(&pos_cmd, Some("BTC"))
                        .await
                        .unwrap();
                    assert!(matches!(
                        pos_res.exchange,
                        Some(ExchangeResult::Positions(ref ps)) if ps.len() == 1
                    ));

                    // 3. Hot-plug a VeloStrategyBridge via Controller inside Paper LiveNode!
                    let sid = StrategyId::from("VELO-PAPER-S1");
                    let (mkt_tx, mut mkt_rx) = mpsc::channel(32);
                    let (exec_tx, mut exec_rx) = mpsc::unbounded_channel();
                    let bridge = VeloStrategyBridge::new_live(
                        sid,
                        BridgeSubscriptions {
                            instrument_id: btc_id,
                            quotes: true,
                            trades: false,
                            book_deltas: false,
                            bar_types: vec![],
                        },
                        mkt_tx,
                        exec_tx,
                        BridgeLiveWaiters::new(),
                        ctx.risk_gate.clone(),
                        None,
                        BridgeTelemetry::default(),
                    );
                    ctx.controller.borrow().create_strategy(bridge, true).unwrap();
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 2);

                    // Strategy receives live fixture quote stream
                    let q = timeout(Duration::from_secs(3), mkt_rx.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(matches!(q, BridgeMarketEvent::Quote(qt) if qt.instrument_id == btc_id));

                    // Strategy submits market buy -> fills via SimulatedExchange with isolated PositionId!
                    let order = OrderAny::Market(MarketOrder::new(
                        ctx.trader_id,
                        sid,
                        btc_id,
                        ClientOrderId::from("VELO-PSTR-001"),
                        OrderSide::Buy,
                        Quantity::from("0.05000"),
                        TimeInForce::Ioc,
                        UUID4::new(),
                        UnixNanos::from(1_700_000_000_000_000_000u64),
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
                    let ack_rx = {
                        let mut b = try_get_actor_unchecked::<VeloStrategyBridge>(&sid.inner()).unwrap();
                        b.submit_strategy_order(order, None, None, None).unwrap()
                    };
                    let _ = timeout(Duration::from_secs(3), ack_rx).await.unwrap().unwrap();

                    // Confirm PositionOpened delivered directly from native Strategy callback
                    let mut opened = false;
                    timeout(Duration::from_secs(3), async {
                        while let Some(ev) = exec_rx.recv().await {
                            if let StrategyExecutionEvent::PositionOpened(p) = ev {
                                assert!(p.position_id.as_str().contains("VELO-PAPER-S1"));
                                opened = true;
                                break;
                            }
                        }
                    })
                    .await
                    .expect("Paper strategy did not receive PositionOpened");
                    assert!(opened);

                    ctx.controller.borrow().stop_strategy(&sid).unwrap();
                    ctx.controller.borrow().remove_strategy(&sid).unwrap();
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 1);
                    let previous = ctx.cache.borrow().quote(&btc_id).unwrap().ts_init;
                    timeout(Duration::from_secs(3), async {
                        while ctx.cache.borrow().quote(&btc_id).unwrap().ts_init == previous {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Paper stopped receiving quotes after removing the strategy");

                    ctx.controller
                        .borrow()
                        .stop_strategy(&StrategyId::from(MANUAL_DESK_STRATEGY_ID))
                        .unwrap();
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 0);
                    timeout(Duration::from_secs(3), async {
                        while ctx
                            .data_engine
                            .borrow()
                            .subscribed_quotes()
                            .contains(&btc_id)
                        {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Stopping the final owner did not release the market stream");
                    Ok(())
                })
                .await
                .unwrap();
            });
        }));
        let _ = tx.blocking_send(res.map_err(|p| {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "panic in paper node test".to_owned())
        }));
    });
    if let Err(msg) = rx.blocking_recv().unwrap() {
        panic!("Paper LiveNode test panicked: {msg}");
    }
}

#[test]
fn paper_live_node_with_max_market_exposure_allows_within_limit_and_rejects_over_limit() {
    let _guard = PAPER_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    use rust_decimal::Decimal;
    use velo_command::protocol::OrderBatchOutcome;
    use velo_command::strategy::{StrategyBatchOrder, StrategyTimeInForce};

    let (tx, mut rx) = mpsc::channel::<Result<(), String>>(1);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            local.block_on(&rt, async {
                let registry = VenueRegistry::with_defaults();
                // Configure Paper offline LiveNode WITH `--max-market-exposure 150000` (Fix 2!)
                let host = LiveNodeHost::build_paper(
                    &registry,
                    TraderId::from("TRADER-PAPER-RISK"),
                    Venue::from("HYPERLIQUID"),
                    Money::new(500_000.0, Currency::USDC()),
                    true,
                    None,
                    None,
                    Some(Decimal::from(150_000)),
                )
                .unwrap();

                host.run_hosted(|ctx| async move {
                    timeout(Duration::from_secs(5), async {
                        while !ctx.is_running() {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Paper LiveNode did not reach Running");

                    let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
                    timeout(Duration::from_secs(3), async {
                        while ctx.cache.borrow().quote(&btc_id).is_none() {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Paper fixture quote did not populate Cache");

                    // 1. Opening within $100k limit (`buy 0.01` ~= $500) MUST succeed on Paper
                    //    (must NOT fail with `Unable to verify active native TWAP exposure`)!
                    let ok_cmd = parse_command("buy 0.01").unwrap();
                    let ok_res = ctx
                        .execute_manual_command(&ok_cmd, Some("BTC"))
                        .await
                        .expect("Paper opening within max_market_exposure must succeed");
                    assert!(matches!(ok_res.exchange, Some(ExchangeResult::Order(_))));

                    // 2. Opening exceeding $150k limit (`limit buy 4.0 at 50000` = $200k > $150k)
                    //    MUST still be rejected by RiskAdmissionGate!
                    let over_cmd = parse_command("limit buy 4.0 at 50000").unwrap();
                    let err = ctx
                        .execute_manual_command(&over_cmd, Some("BTC"))
                        .await
                        .expect_err("Paper opening exceeding max_market_exposure must be rejected");
                    assert_eq!(err.code, "risk_market_limit", "got: {err:?}");

                    // 3. Also verify Paper batch IOC partial fill + canceled remainder (Fix 3):
                    //    FixtureDataClient quotes ask_size = 2.0 BTC; submitting a 2.5 BTC IOC
                    //    batch leg fills 2.0 BTC and cancels the 0.5 BTC remainder -> MUST report
                    //    `canceled == 1`, `filled == 0`, `OrderBatchOutcome::Canceled(report)`
                    //    with `filled_qty == 2.0 < quantity == 2.5`!
                    let sid = StrategyId::from("VELO-PAPER-IOC-BATCH");
                    let (mkt_tx, _mkt_rx) = mpsc::channel(32);
                    let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
                    let bridge = VeloStrategyBridge::new_live(
                        sid,
                        BridgeSubscriptions {
                            instrument_id: btc_id,
                            quotes: false,
                            trades: false,
                            book_deltas: false,
                            bar_types: vec![],
                        },
                        mkt_tx,
                        exec_tx,
                        BridgeLiveWaiters::new(),
                        ctx.risk_gate.clone(),
                        None,
                        BridgeTelemetry::default(),
                    );
                    ctx.controller.borrow().create_strategy(bridge, true).unwrap();
                    let btc = ctx.resolve_instrument("BTC").unwrap();
                    let batch = ctx
                        .execute_strategy_batch(
                            sid,
                            &[StrategyBatchOrder::Limit {
                                side: OrderSide::Buy,
                                amount: "2.50000".into(),
                                price: "51000.0".into(),
                                tif: Some(StrategyTimeInForce::Ioc),
                                reduce_only: false,
                            }],
                            &btc,
                        )
                        .await
                        .expect("Paper IOC batch should return OrderBatchResult");
                    assert_eq!(batch.filled, 0, "partial IOC must NOT count as filled: {batch:?}");
                    assert_eq!(batch.canceled, 1, "partial IOC remainder cancel must count as canceled: {batch:?}");
                    match &batch.orders[0].outcome {
                        OrderBatchOutcome::Canceled(rep) => {
                            assert_eq!(rep.order_status, nautilus_model::enums::OrderStatus::Canceled);
                            assert!(
                                rep.filled_qty.as_decimal() > Decimal::ZERO
                                    && rep.filled_qty.as_decimal() < rep.quantity.as_decimal(),
                                "expected partial fill < quantity, got: {rep:?}"
                            );
                        }
                        other => panic!("expected OrderBatchOutcome::Canceled, got: {other:?}"),
                    }

                    ctx.controller.borrow().stop_strategy(&sid).unwrap();
                    ctx.controller.borrow().remove_strategy(&sid).unwrap();
                    Ok(())
                })
                .await
                .unwrap();
            });
        }));
        let _ = tx.blocking_send(res.map_err(|p| {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "panic in paper exposure/IOC test".to_owned())
        }));
    });
    if let Err(msg) = rx.blocking_recv().unwrap() {
        panic!("Paper exposure/IOC test panicked: {msg}");
    }
}
