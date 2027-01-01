use super::*;
use nautilus_common::cache::Cache;
use nautilus_core::UUID4;
use nautilus_model::{
    enums::{LiquiditySide, OmsType},
    events::OrderFilled,
    identifiers::{ClientOrderId, PositionId, TradeId, VenueOrderId},
    position::Position,
};

pub(super) fn seed_long(cache: &mut Cache, inst: &InstrumentAny, sid: StrategyId) {
    let fill = OrderFilled::new(
        TraderId::from("TRADER-BT"),
        sid,
        inst.id(),
        ClientOrderId::from("ENTRY-1"),
        VenueOrderId::from("1"),
        AccountId::from("HYPERLIQUID-001"),
        TradeId::from("1"),
        OrderSide::Buy,
        OrderType::Limit,
        Quantity::from("0.01000"),
        Price::from("50000.0"),
        Currency::USDC(),
        LiquiditySide::Maker,
        UUID4::new(),
        1.into(),
        1.into(),
        false,
        Some(PositionId::from("P-1")),
        None,
        None,
    );
    cache
        .add_position_without_order(&Position::new(inst, fill), OmsType::Netting)
        .unwrap();
}

#[test]
fn pending_exits_and_amendments_share_the_strategy_position() {
    let btc = historical_btc();
    let id = btc.id();
    let sid = StrategyId::from("STRAT-CHECK");
    let mut cache = Cache::default();
    seed_long(&mut cache, &btc, sid);
    let gate = VeloRiskGuard::in_memory();
    let submit = |qty: &str, cache: &Cache, reduce_only: bool| {
        let trade = StrategyTrade::Limit {
            instrument_id: id,
            side: OrderSide::Sell,
            amount: qty.into(),
            price: "52000".into(),
            tif: Some(StrategyTimeInForce::Gtc),
            sl: None,
            tp: None,
            reduce_only,
            ttl_ms: None,
            client_order_id: None,
        };
        let BufferedStrategyCommand::SubmitOrder {
            order,
            risk,
            position_id,
            ..
        } = plan_backtest_trade(sid, &btc, trade, Some(cache), 100).unwrap()
        else {
            panic!("expected sell")
        };
        assert_eq!(position_id, reduce_only.then_some(PositionId::from("P-1")));
        let bound =
            gate.strategy_exit_position(cache, sid, id, None, std::slice::from_ref(&order))?;
        assert_eq!(bound, position_id);
        gate.admit(&risk)?;
        Ok::<_, velo_command::protocol::CommandError>(order)
    };
    let plan = |qty: &str, cache: &Cache| submit(qty, cache, true);
    let ordinary = submit("0.006", &cache, false).unwrap();
    let cid = ordinary.client_order_id();
    assert_eq!(plan("0.005", &cache).unwrap_err().code, "invalid_input");
    let fitting = plan("0.004", &cache).unwrap();
    cache.add_order(ordinary, None, None, false).unwrap();
    assert_eq!(
        gate.check_strategy_amendments(
            &cache,
            sid,
            id,
            None,
            &[(cid, None, Some(Decimal::new(7, 3)))]
        )
        .unwrap_err()
        .code,
        "invalid_input"
    );
    gate.on_order_canceled(&cid);
    gate.on_order_canceled(&fitting.client_order_id());
    let first = plan("0.006", &cache).unwrap();
    let a = first.client_order_id();
    // Not yet acknowledged or even present in the order cache.
    assert_eq!(
        submit("0.005", &cache, false).unwrap_err().code,
        "invalid_input"
    );
    assert_eq!(plan("0.005", &cache).unwrap_err().code, "invalid_input");
    let second = plan("0.004", &cache).unwrap();
    let b = second.client_order_id();
    let change = |cid, milli| (cid, None, Some(Decimal::new(milli, 3)));
    // An exit bound to a previous position cannot be amended against the
    // current one, even if the strategy, instrument and size still match.
    let mut stale = Cache::default();
    seed_long(&mut stale, &btc, sid);
    stale
        .add_order(first.clone(), Some(PositionId::from("P-OLD")), None, false)
        .unwrap();
    assert_eq!(
        gate.check_strategy_amendments(&stale, sid, id, None, &[change(a, 6)])
            .unwrap_err()
            .code,
        "order_not_owned"
    );
    cache
        .add_order(first, Some(PositionId::from("P-1")), None, false)
        .unwrap();
    cache
        .add_order(second, Some(PositionId::from("P-1")), None, false)
        .unwrap();
    gate.check_strategy_amendments(&cache, sid, id, None, &[change(a, 6)])
        .unwrap();
    for legs in [vec![change(a, 7)], vec![change(a, 7), change(b, 3)]] {
        assert_eq!(
            gate.check_strategy_amendments(&cache, sid, id, None, &legs)
                .unwrap_err()
                .code,
            "invalid_input"
        );
    }
    gate.on_order_canceled(&b);
    let amend = [change(a, 8)];
    gate.check_strategy_amendments(&cache, sid, id, None, &amend)
        .unwrap();
    gate.admit_batch_amend(&amend, None).unwrap();
    assert_eq!(plan("0.003", &cache).unwrap_err().code, "invalid_input");
    plan("0.002", &cache).unwrap();
}

#[test]
fn strategy_cannot_reduce_an_existing_manual_position() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.001"), false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            timeout(Duration::from_secs(5), async {
                while ctx
                    .venue
                    .recovery_gate
                    .as_ref()
                    .is_some_and(|g| !g.state().ready)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            let btc = ctx.resolve_instrument("BTC").unwrap();
            let id = btc.id();
            let sid = StrategyId::from("STRAT-CHECK");
            {
                let cache = ctx.node.cache.borrow();
                let positions = cache.positions_open_refs(None, Some(&id), None, None, None);
                assert_eq!(positions.len(), 1);
                assert_ne!(positions[0].strategy_id, sid);
                assert_eq!(positions[0].quantity.as_decimal(), Decimal::new(1, 3));
            }
            let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
            ctx.node
                .cache
                .borrow_mut()
                .add_quote(QuoteTick::new(
                    id,
                    Price::from("50000.0"),
                    Price::from("50001.0"),
                    Quantity::from("1.00000"),
                    Quantity::from("1.00000"),
                    now,
                    now,
                ))
                .unwrap();
            ctx.attach_strategy(VeloStrategyBridge::new(
                sid,
                BridgeSubscriptions {
                    instrument_id: id,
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
                MailboxDriver::new(velod::bridge::MarketMailbox::new(vec![id])),
                ctx.risk_gate().into_guard(),
                BridgeTelemetry::default(),
            ))
            .unwrap();
            let before = state.next_oid.load(Ordering::SeqCst);
            for amount in ["0.00100", "50$", "100%"] {
                let trade = StrategyTrade::Limit {
                    instrument_id: id,
                    side: OrderSide::Sell,
                    amount: amount.into(),
                    price: "50000".into(),
                    tif: Some(StrategyTimeInForce::Ioc),
                    sl: None,
                    tp: None,
                    reduce_only: true,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(sid, &trade, &btc)
                    .unwrap_err();
                assert_eq!(err.code, "no_open_position");
                let cache = ctx.node.cache.borrow();
                assert_eq!(
                    plan_backtest_trade(sid, &btc, trade, Some(&cache), now.as_u64())
                        .err()
                        .unwrap()
                        .code,
                    "no_open_position"
                );
                assert!(
                    cache
                        .orders(None, Some(&id), Some(&sid), None, None)
                        .is_empty()
                );
            }
            assert_eq!(state.next_oid.load(Ordering::SeqCst), before);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
