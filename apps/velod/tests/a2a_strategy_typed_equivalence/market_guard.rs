use super::*;
#[test]
fn queued_openings_keep_the_admitted_account_market_and_quote_deadline() {
    #[derive(Clone, Copy)]
    enum Invalidation {
        MarketReconnect,
        QuoteExpiry,
        AccountResume,
    }
    for cause in [
        Invalidation::MarketReconnect,
        Invalidation::QuoteExpiry,
        Invalidation::AccountResume,
    ] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) =
                mock_host(None, false, None, None, false, BookFeedMode::Compact).await;
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                timeout(Duration::from_secs(5), async {
                    while ctx
                        .venue
                        .recovery_gate
                        .as_ref()
                        .is_some_and(|g| !g.state().ready)
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
                let btc = ctx.resolve_instrument("BTC").unwrap();
                let now_ns = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
                let quote = QuoteTick::new(
                    btc.id(),
                    Price::from("49999.0"),
                    Price::from("50000.0"),
                    Quantity::from("5.00000"),
                    Quantity::from("5.00000"),
                    now_ns,
                    now_ns,
                );
                let _ = ctx.node.cache.borrow_mut().add_quote(quote);

                let sid = StrategyId::from("VELO-A2A-LIVE");
                let mb = velod::bridge::MarketMailbox::new(vec![btc.id()]);
                ctx.attach_strategy(VeloStrategyBridge::new(
                    sid,
                    BridgeSubscriptions {
                        instrument_id: btc.id(),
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
                    ctx.risk_gate().into_guard(),
                    BridgeTelemetry::default(),
                ))
                .unwrap();

                let gate = ctx.venue.adapter.as_ref().unwrap().market_gate().unwrap();
                let order = StrategyTrade::Limit {
                    instrument_id: btc.id(),
                    side: OrderSide::Buy,
                    amount: "0.01000".into(),
                    price: "49995".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let before = state.next_oid.load(Ordering::SeqCst);

                if matches!(cause, Invalidation::QuoteExpiry) {
                    ctx.risk_gate()
                        .set_price_freshness_budget(Some(Duration::from_millis(100)));
                }
                // Keep the single-threaded dispatcher from polling the queued command.
                ctx.dispatch_strategy_trade_fire_and_forget(sid, &order, &btc)
                    .unwrap();
                match cause {
                    Invalidation::QuoteExpiry => std::thread::sleep(Duration::from_millis(150)),
                    Invalidation::MarketReconnect => {
                        gate.close();
                        gate.open(gate.state().generation);
                    }
                    Invalidation::AccountResume => {
                        let risk = ctx.risk_gate();
                        risk.set_paused(true, Some(&ctx.node.risk_engine)).unwrap();
                        risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
                    }
                }
                timeout(Duration::from_secs(4), async {
                    loop {
                        if ctx
                            .node
                            .cache
                            .borrow()
                            .orders(None, Some(&btc.id()), Some(&sid), None, None)
                            .iter()
                            .any(|o| o.is_closed())
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await?;
                assert_eq!(before, state.next_oid.load(Ordering::SeqCst));
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}
