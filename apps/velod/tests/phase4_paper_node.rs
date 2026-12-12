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
    data::{Data, QuoteTick},
    enums::{OrderSide, OrderStatus, TimeInForce},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::Instrument,
    orders::{MarketOrder, Order, OrderAny},
    types::{Currency, Money, Price, Quantity},
};
use tokio::{sync::mpsc, time::timeout};
use velo_command::{
    dsl::compile as parse_command, protocol::ExchangeResult, strategy::StrategyExecutionEvent,
};
use velo_venues::VenueRegistry;
use velod::{
    bridge::{
        BridgeLiveWaiters, BridgeMarketEvent, BridgeSubscriptions, BridgeTelemetry,
        VeloStrategyBridge,
    },
    live_host::{LiveNodeContext, LiveNodeHost},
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
                    ctx.controller
                        .borrow()
                        .create_strategy(bridge, true)
                        .unwrap();
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 2);

                    // Strategy receives live fixture quote stream
                    let q = timeout(Duration::from_secs(3), mkt_rx.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(
                        matches!(q, BridgeMarketEvent::Quote(qt) if qt.instrument_id == btc_id)
                    );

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
                        let mut b =
                            try_get_actor_unchecked::<VeloStrategyBridge>(&sid.inner()).unwrap();
                        b.submit_strategy_order(order, None, None, None).unwrap()
                    };
                    let _ = timeout(Duration::from_secs(3), ack_rx)
                        .await
                        .unwrap()
                        .unwrap();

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

                    check_paper_batch_quote_lifetime(&ctx, btc_id).await;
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

async fn check_paper_batch_quote_lifetime(ctx: &LiveNodeContext, btc_id: InstrumentId) {
    use velo_command::strategy::{StrategyBatchOrder, StrategyTimeInForce};

    let eth = ctx.resolve_instrument("ETH").unwrap();
    let eth_id = eth.id();
    let eth_topic = get_quotes_topic(eth_id);
    let make_bridge = |strategy_id, quotes| {
        let (market_tx, market_rx) = mpsc::channel(32);
        let (exec_tx, _) = mpsc::unbounded_channel();
        let bridge = VeloStrategyBridge::new_live(
            strategy_id,
            BridgeSubscriptions {
                instrument_id: eth_id,
                quotes,
                trades: false,
                book_deltas: false,
                bar_types: vec![],
            },
            market_tx,
            exec_tx,
            BridgeLiveWaiters::new(),
            ctx.risk_gate(),
            None,
            BridgeTelemetry::default(),
        );
        (bridge, market_rx)
    };

    let batch_id = StrategyId::from("VELO-PAPER-BATCH");
    let (bridge, mut market_rx) = make_bridge(batch_id, false);
    ctx.attach_strategy(bridge).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 0);
    assert_eq!(ctx.data_engine.borrow().subscribed_quotes(), [btc_id]);

    let legs = ["2900", "2800"].map(|price| StrategyBatchOrder::Limit {
        side: OrderSide::Buy,
        amount: "0.0200".into(),
        price: price.into(),
        tif: Some(StrategyTimeInForce::Gtc),
        reduce_only: false,
    });
    let receipt = ctx
        .execute_strategy_batch(batch_id, &legs, &eth)
        .await
        .unwrap();
    assert_eq!(receipt.accepted, 2, "{receipt:?}");
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 1);
    let first_id = ClientOrderId::from(receipt.orders[0].client_order_id.as_str());
    let second_id = ClientOrderId::from(receipt.orders[1].client_order_id.as_str());
    assert!(matches!(
        market_rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    ctx.remove_strategy(&batch_id).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 1);
    {
        let cache = ctx.cache.borrow();
        assert!(cache.order(&first_id).unwrap().is_open());
        assert!(cache.order(&second_id).unwrap().is_open());
    }
    let previous = ctx.cache.borrow().quote(&eth_id).unwrap().ts_init;
    let quote = timeout(Duration::from_secs(3), async {
        loop {
            let quote = *ctx.cache.borrow().quote(&eth_id).unwrap();
            if quote.ts_init > previous {
                break quote;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("The ETH stream stopped with strategy orders still resting");

    // Cross the first leg using a fresh quote after its strategy has been removed.
    let cross = QuoteTick {
        bid_price: Price::from("2849.00"),
        ask_price: Price::from("2850.00"),
        ts_event: (quote.ts_event.as_u64() + 1).into(),
        ts_init: (quote.ts_init.as_u64() + 1).into(),
        ..quote
    };
    ctx.data_engine
        .borrow_mut()
        .process_data(Data::Quote(cross));
    timeout(Duration::from_secs(3), async {
        loop {
            if ctx.cache.borrow().order(&first_id).unwrap().status() == OrderStatus::Filled {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("The resting batch order did not fill after removing its strategy");
    assert!(ctx.cache.borrow().order(&second_id).unwrap().is_open());

    // The BTC observer was removed first. For ETH, release the desk first.
    let observer_id = StrategyId::from("VELO-PAPER-OBSERVER");
    let (observer, mut observer_rx) = make_bridge(observer_id, true);
    ctx.attach_strategy(observer).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 2);
    ctx.controller
        .borrow()
        .stop_strategy(&StrategyId::from(MANUAL_DESK_STRATEGY_ID))
        .unwrap();
    assert_eq!(
        msgbus::exact_subscriber_count_quotes(get_quotes_topic(btc_id)),
        0
    );
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 1);
    let update = timeout(Duration::from_secs(3), observer_rx.recv())
        .await
        .expect("Desk cleanup stopped the ETH observer");
    assert!(matches!(update, Some(BridgeMarketEvent::Quote(q)) if q.instrument_id == eth_id));
    timeout(Duration::from_secs(3), async {
        while ctx.data_engine.borrow().subscribed_quotes() != [eth_id] {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Desk cleanup did not release BTC while preserving ETH");
    ctx.remove_strategy(&observer_id).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 0);
    timeout(Duration::from_secs(3), async {
        while !ctx.data_engine.borrow().subscribed_quotes().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Stopping the final owner did not release the market stream");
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
                    ctx.controller
                        .borrow()
                        .create_strategy(bridge, true)
                        .unwrap();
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
                    assert_eq!(
                        batch.filled, 0,
                        "partial IOC must NOT count as filled: {batch:?}"
                    );
                    assert_eq!(
                        batch.canceled, 1,
                        "partial IOC remainder cancel must count as canceled: {batch:?}"
                    );
                    match &batch.orders[0].outcome {
                        OrderBatchOutcome::Canceled(rep) => {
                            assert_eq!(
                                rep.order_status,
                                nautilus_model::enums::OrderStatus::Canceled
                            );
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

#[tokio::test(flavor = "current_thread")]
async fn paper_manual_only_confirms_empty_ask_and_fills_on_a_fresh_quote() {
    let _guard = PAPER_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    tokio::task::LocalSet::new()
        .run_until(async {
            let host = LiveNodeHost::build_paper(
                &VenueRegistry::with_defaults(),
                TraderId::from("TRADER-PAPER-MANUAL"),
                Venue::from("HYPERLIQUID"),
                Money::new(100_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            host.run_hosted(|ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5))
                    .await
                    .unwrap();
                let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
                let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
                let (startup, btc_quote) = timeout(Duration::from_secs(3), async {
                    loop {
                        let quotes = {
                            let cache = ctx.cache.borrow();
                            cache.quote(&eth).copied().zip(cache.quote(&btc).copied())
                        };
                        if let Some(quotes) = quotes {
                            break quotes;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("Paper fixture did not publish its startup quotes");
                assert!(ctx.data_engine.borrow().subscribed_quotes().is_empty());

                // Freeze fixture timers between commands. The blocking task prevents Tokio
                // from automatically starting another tick while an order waits for a reply.
                let (release, hold) = std::sync::mpsc::channel();
                tokio::time::pause();
                let frozen = tokio::time::Instant::now();
                let clock_hold =
                    tokio::task::spawn_blocking(move || hold.recv_timeout(Duration::from_secs(5)));
                let submit = async |expression: &str| {
                    let result = ctx
                        .execute_manual_command(&parse_command(expression).unwrap(), Some("ETH"))
                        .await
                        .unwrap();
                    let Some(ExchangeResult::Order(order)) = result.exchange else {
                        panic!("Expected an order receipt for {expression}: {result:?}");
                    };
                    order
                };
                let resting = submit("limit buy 6 at 2900 tif gtc").await;
                assert_eq!(resting.order_status, OrderStatus::Accepted);
                let deadline = std::time::Instant::now() + Duration::from_secs(2);
                let current = loop {
                    let quote = *ctx.cache.borrow().quote(&eth).unwrap();
                    if quote.ts_init > startup.ts_init {
                        break quote;
                    }
                    assert!(std::time::Instant::now() < deadline, "No manual ETH quote");
                    tokio::task::yield_now().await;
                };
                assert_eq!(current.ask_price, Price::from("3001.00"));
                assert_eq!(ctx.data_engine.borrow().subscribed_quotes(), [eth]);
                assert_eq!(
                    msgbus::exact_subscriber_count_quotes(get_quotes_topic(eth)),
                    1
                );

                let amend =
                    parse_command(&format!("amend {} at 3001", resting.venue_order_id)).unwrap();
                ctx.execute_manual_command(&amend, Some("ETH"))
                    .await
                    .unwrap();
                let query =
                    parse_command(&format!("query order {}", resting.venue_order_id)).unwrap();
                let read_order = async || {
                    let reply = ctx
                        .execute_manual_command(&query, Some("ETH"))
                        .await
                        .unwrap();
                    let Some(ExchangeResult::OrderStatus(Some(order))) = reply.exchange else {
                        panic!("Expected the resting order: {reply:?}");
                    };
                    order
                };
                let assert_empty = async || {
                    let started = std::time::Instant::now();
                    let report = submit("buy 0.01").await;
                    assert!(
                        started.elapsed() < Duration::from_secs(3),
                        "Zero-fill IOC did not return promptly: {report:?}"
                    );
                    let order = read_order().await;
                    assert_eq!(
                        report.order_status,
                        OrderStatus::Canceled,
                        "IOC receipt: {report:?}; resting order: {order:?}"
                    );
                    assert!(report.filled_qty.is_zero(), "{report:?}");
                    assert_eq!(order.order_status, OrderStatus::PartiallyFilled);
                    assert_eq!(order.filled_qty, Quantity::from("5.0000"));
                };
                assert_empty().await;

                let restamped = QuoteTick {
                    ts_init: (current.ts_init.as_u64() + 2).into(),
                    ..current
                };
                let mut stale = current;
                stale.ts_event = (current.ts_event.as_u64() - 1).into();
                stale.ts_init = (current.ts_init.as_u64() + 1).into();
                let mut fresh_btc = btc_quote;
                fresh_btc.ts_event = stale.ts_init;
                fresh_btc.ts_init = stale.ts_init;
                for quote in [current, restamped, stale, fresh_btc] {
                    ctx.data_engine
                        .borrow_mut()
                        .process_data(Data::Quote(quote));
                    assert_empty().await;
                }
                let resized = QuoteTick {
                    ask_size: Quantity::from("0.4000"),
                    ts_init: (current.ts_init.as_u64() + 3).into(),
                    ..current
                };
                let next_event = QuoteTick {
                    ts_event: (resized.ts_event.as_u64() + 1).into(),
                    ts_init: (resized.ts_init.as_u64() + 1).into(),
                    ..resized
                };
                for (quote, expected) in [(resized, "5.4000"), (next_event, "5.8000")] {
                    ctx.data_engine
                        .borrow_mut()
                        .process_data(Data::Quote(quote));
                    let deadline = std::time::Instant::now() + Duration::from_secs(2);
                    loop {
                        let order = read_order().await;
                        if order.filled_qty == Quantity::from(expected) {
                            break;
                        }
                        assert!(
                            std::time::Instant::now() < deadline,
                            "Quote {quote:?} did not fill up to {expected}: {order:?}"
                        );
                        tokio::task::yield_now().await;
                    }
                }
                assert_eq!(tokio::time::Instant::now(), frozen);

                // Only the manual desk owns the ETH stream. Its next 3,001 ask
                // must fill the last 0.2 after the fixture clock resumes.
                release.send(()).unwrap();
                clock_hold.await.unwrap().unwrap();
                tokio::time::resume();
                timeout(Duration::from_secs(3), async {
                    while read_order().await.order_status != OrderStatus::Filled {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("Fresh manual ETH quote did not fill the remainder");
                let filled = read_order().await;
                assert_eq!(filled.filled_qty, Quantity::from("6.0000"));
                let fills_query = parse_command("query fills").unwrap();
                let reply = ctx
                    .execute_manual_command(&fills_query, Some("ETH"))
                    .await
                    .unwrap();
                let Some(ExchangeResult::Fills(fills)) = reply.exchange else {
                    panic!("Expected ETH fill reports: {reply:?}");
                };
                let mut sizes = Vec::new();
                for fill in fills
                    .iter()
                    .filter(|f| f.venue_order_id == resting.venue_order_id)
                {
                    assert_eq!(fill.last_px, current.ask_price);
                    sizes.push(fill.last_qty.as_decimal());
                }
                sizes.sort_unstable();
                assert_eq!(
                    sizes,
                    [
                        Quantity::from("0.2000").as_decimal(),
                        Quantity::from("0.4000").as_decimal(),
                        Quantity::from("0.4000").as_decimal(),
                        Quantity::from("5.0000").as_decimal()
                    ]
                );
                Ok(())
            })
            .await
            .unwrap();
        })
        .await;
}
