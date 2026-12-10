//! Phase 4 integration test verifying `--environment paper` hosted on Nautilus `LiveNode`
//! with `LiveNodeBuilder::add_simulated_exec_client` (Architecture Decision D5).

use std::time::Duration;

use nautilus_common::actor::registry::try_get_actor_unchecked;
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
};

#[test]
fn paper_live_node_executes_manual_and_strategy_orders_through_simulated_exec_client() {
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
                    let buy_cmd = parse_command("buy 0.1").unwrap();
                    let buy_res = ctx
                        .execute_manual_command(&buy_cmd, Some("BTC"))
                        .await
                        .unwrap();
                    assert!(
                        matches!(buy_res.exchange, Some(ExchangeResult::Order(_))),
                        "Expected paper simulated order report, got {:?}",
                        buy_res.exchange
                    );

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
