use super::*;
use nautilus_core::time::get_atomic_clock_realtime;
use velo_live_core::risk_supervisor::RiskLimitUpdate;

#[derive(Clone, Copy, Debug)]
enum Loss {
    Funding,
    Depth,
    Fill { delay_ms: u64 },
    FirstFill,
}

fn report(time: u64, debit: Decimal) -> Value {
    json!({
        "time": time,
        "assetPositions":[{"type":"oneWay","position":{
            "coin":"BTC","szi":"0.001","entryPx":"50000","positionValue":"50",
            "unrealizedPnl":"0","returnOnEquity":"0","marginUsed":"10",
            "leverage":{"type":"cross","value":5},
            "cumFunding":{"allTime":debit,"sinceOpen":debit,"sinceChange":debit}
        }}],
        "withdrawable":(Decimal::from(99950)-debit).to_string(),
        "crossMarginSummary":{"accountValue":(Decimal::from(100000)-debit).to_string(),
            "totalRawUsd":(Decimal::from(99950)-debit).to_string(),
            "totalNtlPos":"50","totalMarginUsed":"10"}
    })
}

#[test]
fn daily_loss_handles_late_debits_newer_depth_and_same_ms_fills() {
    for loss in [
        Loss::Funding,
        Loss::Depth,
        Loss::Fill { delay_ms: 0 },
        Loss::Fill { delay_ms: 1 },
        Loss::FirstFill,
    ] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_host(
                (!matches!(loss, Loss::FirstFill)).then_some("0.001"),
                false,
                None,
                None,
                false,
                BookFeedMode::Compact,
            )
            .await;
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                let handle = ctx
                    .venue
                    .adapter
                    .as_ref()
                    .unwrap()
                    .execution_handle()
                    .unwrap();
                let inst = ctx.resolve_instrument("BTC").unwrap();
                let id = inst.id();
                let _owner = ctx.subscribe_manual_market(id).unwrap();
                let gate = ctx.risk_gate();
                let sid = StrategyId::from("VELO-VALUATION");
                ctx.attach_strategy(VeloStrategyBridge::new(
                    sid,
                    BridgeSubscriptions {
                        instrument_id: id,
                        extra_instruments: vec![],
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                        mark_funding: false,
                        timer_ms: None,
                        role_gate: None,
                    }
                    .with_quote_depth(),
                    MailboxDriver::new(velod::bridge::MarketMailbox::new(vec![id])),
                    gate.guard().clone(),
                    BridgeTelemetry::default(),
                ))
                .unwrap();
                let wait = Duration::from_secs(5);
                let tick = || tokio::time::sleep(Duration::from_millis(5));
                let now = || get_atomic_clock_realtime().get_time_ms();
                timeout(wait, async {
                    while !handle.gates.recovery.state().ready
                        || state.btc_l2_subscriptions.load(Ordering::SeqCst) == 0
                    {
                        tick().await;
                    }
                })
                .await?;
                gate.configure(
                    RiskLimitUpdate {
                        max_daily_loss: Some(Decimal::new(
                            match loss {
                                Loss::Fill { .. } => 1,
                                Loss::FirstFill => 3,
                                _ => 10,
                            },
                            2,
                        )),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
                tick().await;
                let before_quote = now();
                tick().await;
                let first_fill = matches!(loss, Loss::FirstFill);
                let ask = if first_fill { 50_033 } else { 50_001 };
                state.btc_tick(ask, !first_fill);
                timeout(wait, async {
                    while !ctx
                        .cached_quote(&inst)
                        .is_ok_and(|q| q.ask_price.as_decimal() == Decimal::from(ask))
                        || (!first_fill
                            && gate.status().current_equity != Some(Decimal::new(1_000_000_005, 4)))
                    {
                        tick().await;
                    }
                })
                .await?;
                let buy = |price: &str, tif| StrategyTrade::Limit {
                    instrument_id: id,
                    side: OrderSide::Buy,
                    amount: "0.00100".into(),
                    price: price.into(),
                    tif: Some(tif),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                tick().await;
                let expected = match loss {
                    Loss::FirstFill => {
                        state.charge_taker.store(true, Ordering::Release);
                        state.ioc_time_ms.store(now(), Ordering::Release);
                        ctx.dispatch_strategy_trade_fire_and_forget(
                            sid,
                            &buy("50033", StrategyTimeInForce::Ioc),
                            &inst,
                        )
                        .unwrap();
                        // The 50012 / 50033 book already implies a loss of
                        // 0.0105 in addition to the 0.0250165 fee.
                        Decimal::new(999_999_644_835, 7)
                    }
                    Loss::Funding => {
                        state
                            .settlement
                            .send_replace(report(before_quote, Decimal::new(12, 2)));
                        Decimal::new(999_998_805, 4)
                    }
                    Loss::Depth => {
                        let stamp = now();
                        state.btc_book.send_replace((49_891, stamp));
                        timeout(wait, async {
                            while !ctx
                                .cached_quote(&inst)
                                .is_ok_and(|q| q.ts_event.as_millis() == stamp)
                            {
                                tick().await;
                            }
                        })
                        .await?;
                        Decimal::new(999_998_905, 4)
                    }
                    Loss::Fill { delay_ms } => {
                        let stamp = now();
                        state.settlement.send_replace(report(stamp, Decimal::ZERO));
                        timeout(wait, async {
                            while gate.status().current_equity != Some(100_000.into()) {
                                tick().await;
                            }
                        })
                        .await?;
                        state.charge_taker.store(true, Ordering::Release);
                        state.ioc_time_ms.store(stamp + delay_ms, Ordering::Release);
                        ctx.dispatch_strategy_trade_fire_and_forget(
                            sid,
                            &buy("50001", StrategyTimeInForce::Ioc),
                            &inst,
                        )
                        .unwrap();
                        // 0.001 adverse execution plus 0.02500050 taker fee.
                        Decimal::new(9_999_997_399_950, 8)
                    }
                };
                timeout(wait, async {
                    while !gate.is_paused() {
                        tick().await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("missing halt for {loss:?}: {:?}", gate.status()));
                assert_eq!(gate.status().current_equity, Some(expected), "{loss:?}");
                if first_fill {
                    assert!(!gate.on_quote(&ctx.cached_quote(&inst).unwrap()));
                    assert_eq!(gate.status().current_equity, Some(expected));
                }
                assert!(!handle.gates.opening.state().ready);
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(
                        sid,
                        &buy("49888", StrategyTimeInForce::Gtc),
                        &inst,
                    )
                    .unwrap_err();
                assert_eq!(err.code, "risk_breach_halted");
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn manual_rest_quote_trips_daily_loss_before_the_first_submission() {
    use velo_command::command::{Amount, Command, Side};
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_host(
            Some("0.001"),
            false,
            None,
            None,
            false,
            BookFeedMode::Compact,
        )
        .await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let inst = ctx.resolve_instrument("BTC").unwrap();
            let gate = ctx.risk_gate();
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while !handle.gates.recovery.state().ready {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            assert!(ctx.cached_quote(&inst).is_err());
            // The HTTP fixture quotes 49999 / 50000 against a 50000 mark.
            gate.configure(
                RiskLimitUpdate {
                    max_daily_loss: Some(Decimal::new(4, 4)),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            let before = state.next_oid.load(Ordering::SeqCst);
            let buy = Command::Limit {
                side: Side::Buy,
                amount: Amount::Base(Decimal::new(1, 3)),
                price: 49_888.into(),
                tif: None,
                post_only: false,
                reduce_only: false,
                sl: None,
                tp: None,
                symbol: Some("BTC".into()),
                ttl_ms: None,
            };
            let err = ctx.execute_manual_command(&buy, None).await.err().unwrap();
            assert_eq!(err.code, "risk_breach_halted");
            assert_eq!(
                gate.status().current_equity,
                Some(Decimal::new(999_999_995, 4))
            );
            assert!(!handle.gates.opening.state().ready);
            assert_eq!(state.next_oid.load(Ordering::SeqCst), before);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
