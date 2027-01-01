//! Phase 4 integration test verifying `--environment paper` hosted on Nautilus `LiveNode`
//! with `LiveNodeBuilder::add_simulated_exec_client` (Architecture Decision D5).

#[path = "support/execution_probe.rs"]
mod execution_probe;

use std::time::Duration;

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
use tokio::{
    sync::{Mutex, mpsc},
    time::timeout,
};
use velo_command::{command::Command, protocol::ExchangeResult};
use velo_strategy_step::StrategyExecutionEvent;
use velod::{
    bridge::{BridgeSubscriptions, BridgeTelemetry, MailboxDriver, VeloStrategyBridge},
    live_host::{LiveNodeContext, LiveNodeHost},
    manual_desk::MANUAL_DESK_STRATEGY_ID,
};

static PAPER_NODE_LOCK: Mutex<()> = Mutex::const_new(());

#[test]
fn paper_live_node_executes_manual_and_strategy_orders_through_simulated_exec_client() {
    let _guard = PAPER_NODE_LOCK.blocking_lock();
    let (tx, mut rx) = mpsc::channel::<Result<(), String>>(1);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            local.block_on(&rt, async {
                let host = LiveNodeHost::build_paper(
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
                        while ctx.node.cache.borrow().quote(&btc_id).is_none() {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Paper fixture quote did not populate Cache");

                    // 1. Manual market buy via VeloManualDesk -> RiskEngine -> LiveSimulatedPaperClient (SimulatedExchange)
                    let quote_topic = get_quotes_topic(btc_id);
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 0);
                    let buy_cmd = Command::parse_repl("buy 0.1").unwrap();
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
                    assert_eq!(ctx.node.data_engine.borrow().subscribed_quotes(), [btc_id]);

                    // 2. Verify balance & position reflected in Cache/Portfolio
                    let pos_cmd = Command::parse_repl("query positions").unwrap();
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
                    let mb = velod::bridge::MarketMailbox::new(vec![btc_id]);
                    let (driver, mut exec_rx) =
                        execution_probe::observe(MailboxDriver::new(mb.clone()));
                    let (driver, acks) =
                        velo_live_core::mailbox::StrategyOrderAcks::bind(sid, driver);
                    let bridge = VeloStrategyBridge::new(
                        sid,
                        BridgeSubscriptions {
                            instrument_id: btc_id,
                            extra_instruments: vec![],
                            quotes: true,
                            trades: false,
                            book_deltas: false,
                            bar_types: vec![],
                            mark_funding: false,
                            timer_ms: None,
                            role_gate: None,
                        }
                        .with_quote_depth(),
                        driver,
                        ctx.execution.risk_gate.guard().clone(),
                        BridgeTelemetry::default(),
                    );
                    ctx.node
                        .controller
                        .borrow()
                        .create_strategy(bridge, true)
                        .unwrap();
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 2);

                    // Strategy receives live fixture quote stream
                    let q = timeout(Duration::from_secs(3), async {
                        loop {
                            let mut batch = velo_strategy_step::StepBatch::default();
                            if mb.drain_into_batch(&mut batch) && !batch.quotes.is_empty() {
                                return batch.quotes.pop().unwrap();
                            }
                            mb.notified().await;
                        }
                    })
                    .await
                    .unwrap();
                    assert_eq!(q.instrument_id, btc_id);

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
                        acks.submit_strategy_order(&mut b, order, None, None, None)
                            .unwrap()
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

                    ctx.node.controller.borrow().stop_strategy(&sid).unwrap();
                    ctx.node.controller.borrow().remove_strategy(&sid).unwrap();
                    assert_eq!(msgbus::exact_subscriber_count_quotes(quote_topic), 1);
                    let previous = ctx.node.cache.borrow().quote(&btc_id).unwrap().ts_init;
                    timeout(Duration::from_secs(3), async {
                        while ctx.node.cache.borrow().quote(&btc_id).unwrap().ts_init == previous {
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
    use velo_command::strategy::StrategyTimeInForce;
    use velo_strategy_step::{StrategyBatchOrder, StrategyTrade};

    let eth = ctx.resolve_instrument("ETH").unwrap();
    let eth_id = eth.id();
    let eth_topic = get_quotes_topic(eth_id);
    let make_bridge = |strategy_id, quotes| {
        let mb = velod::bridge::MarketMailbox::new(vec![eth_id]);
        let bridge = VeloStrategyBridge::new(
            strategy_id,
            BridgeSubscriptions {
                instrument_id: eth_id,
                extra_instruments: vec![],
                quotes,
                trades: false,
                book_deltas: false,
                bar_types: vec![],
                mark_funding: false,
                timer_ms: None,
                role_gate: None,
            }
            .with_quote_depth(),
            MailboxDriver::new(mb.clone()),
            ctx.risk_gate().into_guard(),
            BridgeTelemetry::default(),
        );
        (bridge, mb)
    };

    let batch_id = StrategyId::from("VELO-PAPER-BATCH");
    let (bridge, market_mb) = make_bridge(batch_id, false);
    ctx.attach_strategy(bridge).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 0);
    assert_eq!(ctx.node.data_engine.borrow().subscribed_quotes(), [btc_id]);

    let legs = ["2900", "2800"].map(|price| StrategyBatchOrder::Limit {
        side: OrderSide::Buy,
        amount: "0.0200".into(),
        price: price.into(),
        tif: Some(StrategyTimeInForce::Gtc),
        reduce_only: false,
    });
    let batch_trade = StrategyTrade::Batch {
        instrument_id: eth_id,
        orders: legs.to_vec(),
        ttl_ms: None,
        client_order_id: None,
    };
    ctx.dispatch_strategy_trade_fire_and_forget(batch_id, &batch_trade, &eth)
        .unwrap();
    let (first_id, second_id) = timeout(Duration::from_secs(3), async {
        loop {
            let open: Vec<_> = ctx
                .node
                .cache
                .borrow()
                .orders_open(None, Some(&eth_id), Some(&batch_id), None, None)
                .into_iter()
                .filter(|o| o.status() == OrderStatus::Accepted)
                .map(|o| (o.price().unwrap(), o.client_order_id()))
                .collect();
            if open.len() == 2 {
                let first = open
                    .iter()
                    .find(|(p, _)| *p == Price::from("2900.00"))
                    .unwrap()
                    .1;
                let second = open
                    .iter()
                    .find(|(p, _)| *p == Price::from("2800.00"))
                    .unwrap()
                    .1;
                break (first, second);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Paper batch legs were not accepted");
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 1);
    let mut empty_batch = velo_strategy_step::StepBatch::default();
    assert!(!market_mb.drain_into_batch(&mut empty_batch));

    ctx.remove_strategy(&batch_id).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 1);
    {
        let cache = ctx.node.cache.borrow();
        assert!(cache.order(&first_id).unwrap().is_open());
        assert!(cache.order(&second_id).unwrap().is_open());
    }
    let previous = ctx.node.cache.borrow().quote(&eth_id).unwrap().ts_init;
    let quote = timeout(Duration::from_secs(3), async {
        loop {
            let quote = *ctx.node.cache.borrow().quote(&eth_id).unwrap();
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
    ctx.node
        .data_engine
        .borrow_mut()
        .process_data(Data::Quote(cross));
    timeout(Duration::from_secs(3), async {
        loop {
            if ctx.node.cache.borrow().order(&first_id).unwrap().status() == OrderStatus::Filled {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("The resting batch order did not fill after removing its strategy");
    assert!(ctx.node.cache.borrow().order(&second_id).unwrap().is_open());

    // The BTC observer was removed first. For ETH, release the desk first.
    let observer_id = StrategyId::from("VELO-PAPER-OBSERVER");
    let (observer, observer_mb) = make_bridge(observer_id, true);
    ctx.attach_strategy(observer).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 2);
    ctx.node
        .controller
        .borrow()
        .stop_strategy(&StrategyId::from(MANUAL_DESK_STRATEGY_ID))
        .unwrap();
    assert_eq!(
        msgbus::exact_subscriber_count_quotes(get_quotes_topic(btc_id)),
        0
    );
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 1);
    let update = timeout(Duration::from_secs(3), async {
        loop {
            let mut batch = velo_strategy_step::StepBatch::default();
            if observer_mb.drain_into_batch(&mut batch) && !batch.quotes.is_empty() {
                return batch.quotes.pop().unwrap();
            }
            observer_mb.notified().await;
        }
    })
    .await
    .expect("Desk cleanup stopped the ETH observer");
    assert_eq!(update.instrument_id, eth_id);
    timeout(Duration::from_secs(3), async {
        while ctx.node.data_engine.borrow().subscribed_quotes() != [eth_id] {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Desk cleanup did not release BTC while preserving ETH");
    ctx.remove_strategy(&observer_id).unwrap();
    assert_eq!(msgbus::exact_subscriber_count_quotes(eth_topic), 0);
    timeout(Duration::from_secs(3), async {
        while !ctx.node.data_engine.borrow().subscribed_quotes().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Stopping the final owner did not release the market stream");
}

#[test]
fn paper_live_node_with_max_market_exposure_allows_within_limit_and_rejects_over_limit() {
    let _guard = PAPER_NODE_LOCK.blocking_lock();
    use rust_decimal::Decimal;
    use velo_command::strategy::StrategyTimeInForce;
    use velo_strategy_step::{StrategyBatchOrder, StrategyTrade};

    let (tx, mut rx) = mpsc::channel::<Result<(), String>>(1);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            local.block_on(&rt, async {
                let host = LiveNodeHost::build_paper(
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
                        while ctx.node.cache.borrow().quote(&btc_id).is_none() {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                        }
                    })
                    .await
                    .expect("Paper fixture quote did not populate Cache");

                    let ok_cmd = Command::parse_repl("buy 0.01").unwrap();
                    let ok_res = ctx
                        .execute_manual_command(&ok_cmd, Some("BTC"))
                        .await
                        .expect("Paper opening within max_market_exposure must succeed");
                    assert!(matches!(ok_res.exchange, Some(ExchangeResult::Order(_))));

                    let over_cmd = Command::parse_repl("limit buy 4.0 50000").unwrap();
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
                    let mb = velod::bridge::MarketMailbox::new(vec![btc_id]);
                    let bridge = VeloStrategyBridge::new(
                        sid,
                        BridgeSubscriptions {
                            instrument_id: btc_id,
                            extra_instruments: vec![],
                            quotes: false,
                            trades: false,
                            book_deltas: false,
                            bar_types: vec![],
                            mark_funding: false,
                            timer_ms: None,
                            role_gate: None,
                        }
                        .with_quote_depth(),
                        MailboxDriver::new(mb),
                        ctx.execution.risk_gate.guard().clone(),
                        BridgeTelemetry::default(),
                    );
                    ctx.node
                        .controller
                        .borrow()
                        .create_strategy(bridge, true)
                        .unwrap();
                    let btc = ctx.resolve_instrument("BTC").unwrap();
                    let ioc_batch = StrategyTrade::Batch {
                        instrument_id: btc_id,
                        orders: vec![StrategyBatchOrder::Limit {
                            side: OrderSide::Buy,
                            amount: "2.50000".into(),
                            price: "51000.0".into(),
                            tif: Some(StrategyTimeInForce::Ioc),
                            reduce_only: false,
                        }],
                        ttl_ms: None,
                        client_order_id: None,
                    };
                    ctx.dispatch_strategy_trade_fire_and_forget(sid, &ioc_batch, &btc)
                        .expect("Paper IOC batch dispatch should succeed");
                    let (status, filled_qty, qty) = timeout(Duration::from_secs(3), async {
                        loop {
                            let found = ctx
                                .node
                                .cache
                                .borrow()
                                .orders(None, Some(&btc_id), Some(&sid), None, None)
                                .into_iter()
                                .find(|o| o.status() == OrderStatus::Canceled)
                                .map(|o| {
                                    (
                                        o.status(),
                                        o.filled_qty().as_decimal(),
                                        o.quantity().as_decimal(),
                                    )
                                });
                            if let Some(info) = found {
                                break info;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .expect("Paper partial IOC order did not finish in Canceled status");
                    assert_eq!(status, OrderStatus::Canceled);
                    assert!(
                        filled_qty > Decimal::ZERO && filled_qty < qty,
                        "expected partial fill < quantity, got filled={filled_qty}, qty={qty}"
                    );

                    ctx.node.controller.borrow().stop_strategy(&sid).unwrap();
                    ctx.node.controller.borrow().remove_strategy(&sid).unwrap();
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
    let _guard = PAPER_NODE_LOCK.lock().await;
    tokio::task::LocalSet::new()
        .run_until(async {
            let host = LiveNodeHost::build_paper(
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
                            let cache = ctx.node.cache.borrow();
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
                assert!(ctx.node.data_engine.borrow().subscribed_quotes().is_empty());

                // Freeze fixture timers between commands. The blocking task prevents Tokio
                // from automatically starting another tick while an order waits for a reply.
                let (release, hold) = std::sync::mpsc::channel();
                tokio::time::pause();
                let frozen = tokio::time::Instant::now();
                let clock_hold =
                    tokio::task::spawn_blocking(move || hold.recv_timeout(Duration::from_secs(5)));
                let submit = async |expression: &str| {
                    let result = ctx
                        .execute_manual_command(
                            &Command::parse_repl(expression).unwrap(),
                            Some("ETH"),
                        )
                        .await
                        .unwrap();
                    let Some(ExchangeResult::Order(order)) = result.exchange else {
                        panic!("Expected an order receipt for {expression}: {result:?}");
                    };
                    order
                };
                let resting = submit("limit buy 6 2900 --tif gtc").await;
                assert_eq!(
                    resting.status,
                    velo_command::protocol::VeloOrderStatus::Accepted
                );
                let deadline = std::time::Instant::now() + Duration::from_secs(2);
                let current = loop {
                    let quote = *ctx.node.cache.borrow().quote(&eth).unwrap();
                    if quote.ts_init > startup.ts_init {
                        break quote;
                    }
                    assert!(std::time::Instant::now() < deadline, "No manual ETH quote");
                    tokio::task::yield_now().await;
                };
                assert_eq!(current.ask_price, Price::from("3001.00"));
                assert_eq!(ctx.node.data_engine.borrow().subscribed_quotes(), [eth]);
                assert_eq!(
                    msgbus::exact_subscriber_count_quotes(get_quotes_topic(eth)),
                    1
                );

                let amend =
                    Command::parse_repl(&format!("amend {} --price 3001", resting.venue_order_id))
                        .unwrap();
                ctx.execute_manual_command(&amend, Some("ETH"))
                    .await
                    .unwrap();
                let query = Command::parse_repl(&format!("query order {}", resting.venue_order_id))
                    .unwrap();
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
                        report.status,
                        velo_command::protocol::VeloOrderStatus::Canceled,
                        "IOC receipt: {report:?}; resting order: {order:?}"
                    );
                    assert!(report.filled_qty.is_zero(), "{report:?}");
                    assert_eq!(
                        order.status,
                        velo_command::protocol::VeloOrderStatus::PartiallyFilled
                    );
                    assert_eq!(order.filled_qty, Quantity::from("5.0000").as_decimal());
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
                    ctx.node
                        .data_engine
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
                    ctx.node
                        .data_engine
                        .borrow_mut()
                        .process_data(Data::Quote(quote));
                    let deadline = std::time::Instant::now() + Duration::from_secs(2);
                    loop {
                        let order = read_order().await;
                        if order.filled_qty == Quantity::from(expected).as_decimal() {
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
                    while read_order().await.status
                        != velo_command::protocol::VeloOrderStatus::Filled
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("Fresh manual ETH quote did not fill the remainder");
                let filled = read_order().await;
                assert_eq!(filled.filled_qty, Quantity::from("6.0000").as_decimal());
                let fills_query = Command::parse_repl("query fills").unwrap();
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
                    assert_eq!(fill.last_px, current.ask_price.as_decimal());
                    sizes.push(fill.last_qty);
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

#[test]
fn paper_multi_instrument_hft_mm_batch_modify_and_modify_chain_fire_and_forget() {
    let _guard = PAPER_NODE_LOCK.blocking_lock();
    use velo_command::strategy::{StrategyBatchModifyLeg, StrategyTimeInForce};
    use velo_strategy_step::StrategyTrade;

    let (tx, mut rx) = mpsc::channel::<Result<(), String>>(1);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt.block_on(local.run_until(async {
                let host = LiveNodeHost::build_paper(
                    TraderId::from("TRADER-PAPER-HFT"),
                    Venue::from("HYPERLIQUID"),
                    Money::new(100_000.0, Currency::USDC()),
                    true,
                    None,
                    None,
                    None,
                )
                .unwrap();

                host.run_hosted(move |ctx| async move {
                    ctx.wait_until_running(Duration::from_secs(5)).await?;
                    let btc = ctx.resolve_instrument("BTC").unwrap();
                    let eth = ctx.resolve_instrument("ETH").unwrap();
                    let btc_id = btc.id();
                    let eth_id = eth.id();

                    // Mount ONE multi-instrument HFT strategy subscribed to BOTH BTC and ETH via MarketMailbox.
                    let sid = StrategyId::from("VELO-PAPER-HFT-MM");
                    let mb = velod::bridge::MarketMailbox::new(vec![btc_id, eth_id]);
                    let (driver, mut exec_rx) = execution_probe::observe(MailboxDriver::new(mb.clone()));
                    let bridge = VeloStrategyBridge::new(
                        sid,
                        BridgeSubscriptions {
                            instrument_id: btc_id,
                            extra_instruments: vec![eth_id],
                            quotes: true,
                            trades: false,
                            book_deltas: false,
                            bar_types: vec![],
                            mark_funding: false,
                            timer_ms: Some(50),
                            role_gate: None,
                        }.with_quote_depth(),
                        driver,
                        ctx.risk_gate().into_guard(),
                        BridgeTelemetry::default(),
                    );
                    ctx.attach_strategy(bridge).unwrap();

                    // Verify mailbox receives quotes & book snapshots for BOTH BTC and ETH!
                    let mut seen_btc = false;
                    let mut seen_eth = false;
                    let mut seen_snap = false;
                    timeout(Duration::from_secs(3), async {
                        while !(seen_btc && seen_eth && seen_snap) {
                            let mut batch = velo_strategy_step::StepBatch::default();
                            if mb.drain_into_batch(&mut batch) {
                                for q in &batch.quotes {
                                    if q.instrument_id == btc_id {
                                        seen_btc = true;
                                    } else if q.instrument_id == eth_id {
                                        seen_eth = true;
                                    }
                                }
                                if !batch.book_snapshots.is_empty() {
                                    seen_snap = true;
                                }
                            } else {
                                mb.notified().await;
                            }
                        }
                    })
                    .await
                    .expect("multi-instrument MarketMailbox did not receive both BTC & ETH quotes + book snapshot");

                    // Fire-and-Forget place two resting BTC quotes + one ETH hedge quote with deterministic cloids.
                    for (inst, cloid, side, px) in [
                        (&btc, "SHFT-1", OrderSide::Buy, "48000.0"),
                        (&btc, "SHFT-2", OrderSide::Sell, "52000.0"),
                        (&eth, "SHFT-3", OrderSide::Buy, "2800.0"),
                    ] {
                        ctx.dispatch_strategy_trade_fire_and_forget(
                            sid,
                            &StrategyTrade::Limit {
                                instrument_id: inst.id(),
                                side,
                                amount: "0.0100".into(),
                                price: px.into(),
                                tif: Some(StrategyTimeInForce::Gtc),
                                sl: None,
                                tp: None,
                                reduce_only: false,
                                ttl_ms: Some(10_000),
                                client_order_id: Some(cloid.into()),
                            },
                            inst,
                        )
                        .expect("fire-and-forget limit dispatch should succeed");
                    }

                    // Wait for all 3 orders to be Accepted via exec_rx.
                    let mut accepted = std::collections::HashSet::new();
                    timeout(Duration::from_secs(3), async {
                        while accepted.len() < 3 {
                            if let Some(StrategyExecutionEvent::OrderAccepted(ev)) = exec_rx.recv().await {
                                accepted.insert(ev.client_order_id.to_string());
                            }
                        }
                    })
                    .await
                    .expect("all 3 multi-instrument fire-and-forget orders must be accepted");
                    assert!(accepted.contains("SHFT-1"));
                    assert!(accepted.contains("SHFT-2"));
                    assert!(accepted.contains("SHFT-3"));

                    // Issue TWO consecutive BatchModify calls back-to-back WITHOUT waiting for first ACK
                    // (verifies atomic BatchModify + unlocked VecDeque ModifyChain pipelining!).
                    ctx.dispatch_strategy_trade_fire_and_forget(
                        sid,
                        &StrategyTrade::BatchModify {
                            instrument_id: btc_id,
                            modifies: vec![
                                StrategyBatchModifyLeg {
                                    order_id: "SHFT-1".into(),
                                    price: Some("48100.0".into()),
                                    amount: None,
                                },
                                StrategyBatchModifyLeg {
                                    order_id: "SHFT-2".into(),
                                    price: Some("51900.0".into()),
                                    amount: None,
                                },
                            ],
                            ttl_ms: Some(5_000),
                        },
                        &btc,
                    )
                    .expect("first BatchModify must succeed");

                    ctx.dispatch_strategy_trade_fire_and_forget(
                        sid,
                        &StrategyTrade::BatchModify {
                            instrument_id: btc_id,
                            modifies: vec![
                                StrategyBatchModifyLeg {
                                    order_id: "SHFT-1".into(),
                                    price: Some("48200.0".into()),
                                    amount: None,
                                },
                                StrategyBatchModifyLeg {
                                    order_id: "SHFT-2".into(),
                                    price: Some("51800.0".into()),
                                    amount: None,
                                },
                            ],
                            ttl_ms: Some(5_000),
                        },
                        &btc,
                    )
                    .expect("second pipelined BatchModify (ModifyChain) must not be rejected");

                    // Wait until both resting BTC orders reflect the final pipelined prices.
                    let cid1 = ClientOrderId::from("SHFT-1");
                    let cid2 = ClientOrderId::from("SHFT-2");
                    timeout(Duration::from_secs(3), async {
                        loop {
                            let ok = {
                                let cache = ctx.node.cache.borrow();
                                let p1 = cache.order(&cid1).and_then(|o| o.price());
                                let p2 = cache.order(&cid2).and_then(|o| o.price());
                                p1 == Some(Price::from("48200.0"))
                                    && p2 == Some(Price::from("51800.0"))
                            };
                            if ok {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .expect("pipelined BatchModify final prices did not converge");

                    // Clean up via BatchCancel fire-and-forget.
                    ctx.dispatch_strategy_trade_fire_and_forget(
                        sid,
                        &StrategyTrade::BatchCancel {
                            instrument_id: btc_id,
                            order_ids: vec!["SHFT-1".into(), "SHFT-2".into()],
                        },
                        &btc,
                    )
                    .expect("BatchCancel must succeed");

                    ctx.remove_strategy(&sid).unwrap();
                    Ok(())
                })
                .await
                .unwrap();
            }));
        }));
        let _ = tx.blocking_send(res.map_err(|p| {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "panic in multi-instrument HFT test".to_owned())
        }));
    });
    if let Err(msg) = rx.blocking_recv().unwrap() {
        panic!("Paper multi-instrument HFT MM test panicked: {msg}");
    }
}
