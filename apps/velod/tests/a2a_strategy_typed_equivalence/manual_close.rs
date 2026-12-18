//! Manual account closes against native Paper and the loopback live adapter.
use super::*;
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::{LiquiditySide, OmsType, TradingState},
    events::OrderFilled,
    identifiers::{ClientOrderId, PositionId, TradeId, VenueOrderId},
    position::Position,
};
use std::collections::HashMap;
use velo_command::{
    command::{Amount, Command},
    protocol::{CloseBatchOutcome, ExchangeResult},
};
use velod::{
    bridge::MarketMailbox, live_host::LiveNodeContext, manual_desk::MANUAL_DESK_STRATEGY_ID,
};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Case {
    Manual,
    Strategy,
    Short,
    VenueMismatch,
    Mixed,
    Opposing,
    External,
    Conflicting,
    Partial,
    Committed(Commitment),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Commitment {
    Twap,
    PartialFill,
    CaughtUp,
    LargerOpening,
    CancelAck,
    Terminal,
    VenueOnly,
    VenueTwap,
    SameOwner,
    OrdinarySell,
    MultipleOwners,
    InFlight,
}

async fn commit(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    inst: &InstrumentAny,
    kind: Commitment,
) {
    let sid = StrategyId::from("VELO-FIRST");
    match kind {
        Commitment::VenueTwap => {
            state.native_twap.lock().unwrap().start =
                Some(get_atomic_clock_realtime().get_time_ms());
        }
        Commitment::VenueOnly => {
            state.native_twap.lock().unwrap().orders.push(json!({
                "coin":"BTC","side":"A","limitPx":"60000","sz":"0.006","origSz":"0.006",
                "timestamp":1700000002000u64,"oid":333,"orderType":"Limit","tif":"Gtc","reduceOnly":true
            }));
        }
        Commitment::SameOwner | Commitment::OrdinarySell => {
            ctx.dispatch_strategy_trade_fire_and_forget(
                sid,
                &StrategyTrade::Limit {
                    instrument_id: inst.id(),
                    side: OrderSide::Sell,
                    amount: "0.006".into(),
                    price: "60000".into(),
                    tif: None,
                    sl: None,
                    tp: None,
                    reduce_only: kind == Commitment::SameOwner,
                    ttl_ms: None,
                    client_order_id: None,
                },
                inst,
            )
            .unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().orders_open_count(
                    None,
                    Some(&inst.id()),
                    Some(&sid),
                    None,
                    None,
                ) != 1
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        }
        Commitment::InFlight => {
            ctx.risk_gate()
                .admit(&[velo_engine_core::risk_guard::ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("PENDING-EXIT"),
                    instrument_id: inst.id(),
                    strategy_id: Some(sid),
                    side: OrderSide::Sell,
                    price: Price::from("50000"),
                    quantity: Decimal::new(6, 3),
                    reduce_only: true,
                    notional: None,
                    is_resting_limit: false,
                }])
                .unwrap();
        }
        _ => {
            let command = |text| Command::parse_repl(text).unwrap();
            let placed = ctx
                .execute_manual_command(
                    &command("twap sell 0.006 --minutes 5 --reduce-only -s BTC"),
                    None,
                )
                .await
                .unwrap();
            assert!(
                matches!(placed.exchange,Some(ExchangeResult::TwapPlaced(r)) if r.twap_id==42 && r.reduce_only)
            );
            if matches!(kind, Commitment::Twap | Commitment::MultipleOwners) {
                return;
            }
            if matches!(
                kind,
                Commitment::PartialFill | Commitment::CaughtUp | Commitment::LargerOpening
            ) {
                let opening = if kind == Commitment::LargerOpening {
                    10
                } else {
                    8
                };
                {
                    let cache = ctx.node.cache.borrow();
                    let orders = cache.orders(None, Some(&inst.id()), Some(&sid), None, None);
                    assert_eq!(orders.len(), 1);
                    assert_eq!(orders[0].order_side(), OrderSide::Buy);
                    assert_eq!(
                        orders[0].filled_qty().as_decimal(),
                        Decimal::new(opening, 3)
                    );
                }
                state.native_twap.lock().unwrap().executed = Some("0.002");
                if kind == Commitment::CaughtUp {
                    ctx.reconcile_account_recovery().await.unwrap();
                    *state.current_qty.lock().unwrap() = Some("0.006");
                } else if kind == Commitment::LargerOpening {
                    *state.current_qty.lock().unwrap() = Some("0.008");
                }
            } else {
                ctx.execute_manual_command(&command("twap cancel 42 -s BTC"), None)
                    .await
                    .unwrap();
                if kind == Commitment::Terminal {
                    state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
                }
            }
            ctx.reconcile_account_recovery().await.unwrap();
        }
    }
}

fn seed_unverified(ctx: &LiveNodeContext, inst: &InstrumentAny, external: bool) {
    let ts = get_atomic_clock_realtime().get_time_ns();
    let fill = OrderFilled::new(
        ctx.trader_id,
        StrategyId::from(if external {
            "EXTERNAL"
        } else {
            MANUAL_DESK_STRATEGY_ID
        }),
        inst.id(),
        ClientOrderId::from("UNVERIFIED"),
        VenueOrderId::from("123"),
        ctx.account_id,
        TradeId::from("123"),
        OrderSide::Buy,
        OrderType::Limit,
        Quantity::from("0.04000"),
        Price::from("50000.0"),
        inst.quote_currency(),
        LiquiditySide::Maker,
        UUID4::new(),
        ts,
        ts,
        true,
        Some(PositionId::from("P-UNKNOWN")),
        None,
        None,
    );
    ctx.node
        .cache
        .borrow_mut()
        .add_position_without_order(&Position::new(inst, fill), OmsType::Netting)
        .unwrap();
}

pub(super) fn open_strategy(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    owner: &str,
    amount: &str,
    side: OrderSide,
) {
    let id = inst.id();
    let sid = StrategyId::from(owner);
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
        MailboxDriver::new(MarketMailbox::new(vec![id])),
        ctx.risk_gate(),
        BridgeTelemetry::default(),
    ))
    .unwrap();
    ctx.dispatch_strategy_trade_fire_and_forget(
        sid,
        &StrategyTrade::Market {
            instrument_id: id,
            side,
            amount: amount.into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        },
        inst,
    )
    .unwrap();
}

async fn exercise(
    ctx: LiveNodeContext,
    case: Case,
    state: Option<Arc<MockLiveState>>,
    paused: bool,
    all: bool,
) -> anyhow::Result<()> {
    ctx.wait_until_running(Duration::from_secs(5)).await?;
    let inst = ctx.resolve_instrument("BTC").unwrap();
    let id = inst.id();
    let _sub = ctx.subscribe_manual_market(id).unwrap();
    if let Some(state) = &state {
        timeout(Duration::from_secs(5), async {
            while ctx.require_current_account().is_err() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        if matches!(case, Case::Committed(_)) {
            let mut plans = state.native_twap.lock().unwrap();
            plans.echo_orders = true;
            plans.reduction = true;
            plans.ack = true;
        }
        state
            .ioc_time_ms
            .store(get_atomic_clock_realtime().get_time_ms(), Ordering::Release);
        state.btc_tick(50001, true);
        let ts = get_atomic_clock_realtime().get_time_ns();
        ctx.node
            .cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                id,
                Price::from("50000.0"),
                Price::from("50001.0"),
                Quantity::from("1.00000"),
                Quantity::from("1.00000"),
                ts,
                ts,
            ))
            .unwrap();
    }
    timeout(Duration::from_secs(3), async {
        while ctx.node.cache.borrow().quote(&id).is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    let manual = |s| Command::parse_repl(s).unwrap();
    ctx.execute_manual_command(&manual("limit buy 0.01 40000"), Some("BTC"))
        .await
        .unwrap();
    let mut count = 0;
    if matches!(
        case,
        Case::Manual | Case::Mixed | Case::Partial | Case::Committed(Commitment::MultipleOwners)
    ) {
        ctx.execute_manual_command(&manual("buy 0.01"), Some("BTC"))
            .await
            .unwrap();
        count += 1;
    }
    let mut open = |owner: &str, amount: &str, side| {
        count += 1;
        open_strategy(&ctx, &inst, owner, amount, side);
    };
    if case != Case::Manual {
        open(
            "VELO-FIRST",
            match case {
                Case::Committed(Commitment::PartialFill | Commitment::CaughtUp) => "0.008",
                Case::Committed(_) => "0.010",
                _ => "0.02",
            },
            if case == Case::Short {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            },
        );
    }
    if matches!(case, Case::Mixed | Case::Opposing | Case::Partial) {
        open(
            "VELO-SECOND",
            "0.03",
            if case == Case::Opposing {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            },
        );
    }
    timeout(Duration::from_secs(3), async {
        while ctx.node.cache.borrow().positions_open_count(
            None,
            Some(&id),
            None,
            Some(&ctx.account_id),
            None,
        ) != count
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    if matches!(case, Case::External | Case::Conflicting) {
        seed_unverified(&ctx, &inst, case == Case::External);
    }
    if let Some(state) = &state {
        *state.current_qty.lock().unwrap() = Some(match case {
            Case::Committed(Commitment::PartialFill | Commitment::CaughtUp) => "0.008",
            Case::Committed(Commitment::MultipleOwners) => "0.020",
            Case::Committed(_) => "0.010",
            Case::Manual => "0.01",
            Case::Strategy => "0.02",
            Case::Short => "-0.02",
            Case::VenueMismatch => "0.005",
            Case::Opposing => "-0.01",
            Case::Mixed | Case::Partial | Case::External | Case::Conflicting => "0.06",
        });
        state
            .ioc_time_ms
            .store(get_atomic_clock_realtime().get_time_ms(), Ordering::Release);
    }
    if let Case::Committed(kind) = case {
        commit(&ctx, state.as_ref().unwrap(), &inst, kind).await;
    }
    let gate = ctx.risk_gate();
    gate.set_paused_in_memory(paused, Some(&ctx.node.risk_engine));
    let expected_state = if paused {
        TradingState::Reducing
    } else {
        TradingState::Active
    };
    assert_eq!(
        ctx.node.risk_engine.borrow().trading_state(),
        expected_state
    );
    let before: HashMap<_, _> = ctx
        .node
        .cache
        .borrow()
        .positions_open_refs(None, Some(&id), None, Some(&ctx.account_id), None)
        .iter()
        .map(|p| (p.id, (p.strategy_id, p.quantity)))
        .collect();
    let cmd = Command::Close {
        all,
        symbol: (!all).then(|| "BTC".into()),
        amount: (case == Case::Partial).then_some(Amount::Percent(Decimal::from(50))),
        ttl_ms: None,
    };
    let partial = matches!(
        case,
        Case::Committed(Commitment::PartialFill | Commitment::CaughtUp | Commitment::LargerOpening)
    );
    if partial {
        eprintln!("CLOSE_BEFORE {case:?} paused={paused} all={all} positions={before:?}");
        if matches!(
            case,
            Case::Committed(Commitment::CaughtUp | Commitment::LargerOpening)
        ) {
            use nautilus_execution::reconciliation::{
                RECONCILIATION_ORDER_TAG, inferred_reconciliation_trade_ids,
            };
            let cache = ctx.node.cache.borrow();
            let repair = cache
                .positions_open_refs(None, Some(&id), None, Some(&ctx.account_id), None)
                .into_iter()
                .find(|p| p.strategy_id.as_str() == MANUAL_DESK_STRATEGY_ID)
                .expect("native position repair");
            let [fill] = repair.events.as_slice() else {
                panic!("expected a single position repair")
            };
            let o = cache.order(&fill.client_order_id).unwrap();
            let inferred = inferred_reconciliation_trade_ids(&o).unwrap();
            eprintln!(
                "REPAIR pid={} cid={} oid={} tags={:?} type={:?} tif={:?} qty={} init={} fill={} tid={} inferred={inferred:?}",
                repair.id,
                fill.client_order_id,
                fill.venue_order_id,
                o.tags(),
                o.order_type(),
                o.time_in_force(),
                fill.last_qty,
                o.init_event().reconciliation,
                fill.reconciliation,
                fill.trade_id
            );
            assert_eq!(o.client_order_id().as_str(), fill.venue_order_id.as_str());
            assert_eq!(o.position_id(), Some(repair.id));
            assert_eq!(o.order_type(), OrderType::Market);
            assert_eq!(o.time_in_force(), TimeInForce::Gtc);
            assert!(o.init_event().reconciliation && fill.reconciliation);
            assert_eq!(o.tags().unwrap()[0].as_str(), RECONCILIATION_ORDER_TAG);
            assert_eq!(inferred, [fill.trade_id]);
            assert_eq!(fill.last_qty.as_decimal(), Decimal::new(2, 3));
        }
        let observed = if case == Case::Committed(Commitment::CaughtUp) {
            6
        } else {
            8
        };
        let net: Decimal = ctx
            .node
            .cache
            .borrow()
            .positions_open_refs(None, Some(&id), None, Some(&ctx.account_id), None)
            .iter()
            .map(|p| p.signed_decimal_qty())
            .sum();
        assert_eq!(net, Decimal::new(observed, 3));
    }
    let result = ctx.execute_manual_command(&cmd, None).await;
    if partial {
        eprintln!("CLOSE_RESULT {case:?} error={:?}", result.as_ref().err());
    }
    let unsafe_group = matches!(
        case,
        Case::External
            | Case::Conflicting
            | Case::Opposing
            | Case::VenueMismatch
            | Case::Committed(
                Commitment::VenueOnly | Commitment::VenueTwap | Commitment::MultipleOwners
            )
    );
    if unsafe_group {
        let e = if all {
            let Some(ExchangeResult::CloseBatch(mut batch)) = result.unwrap().exchange else {
                panic!("missing batch")
            };
            assert_eq!(batch.items.len(), 1);
            let CloseBatchOutcome::Failed(e) = batch.items.pop().unwrap().outcome else {
                panic!("unsafe close accepted")
            };
            e
        } else {
            result.unwrap_err()
        };
        assert_eq!(e.code, "invalid_close_target");
        let (reason, residual) = match case {
            Case::Committed(Commitment::VenueOnly | Commitment::VenueTwap) => {
                ("unverified", "0.01")
            }
            Case::Committed(Commitment::MultipleOwners) => ("unverified TWAP", "0.02"),
            Case::Opposing => ("opposing", "-0.01"),
            Case::VenueMismatch => ("disagree", "0.005"),
            _ => ("unverified", "0.06"),
        };
        assert!(e.message.contains(reason), "{e}");
        assert!(
            e.message.contains(&format!("residual net={residual}")),
            "{e}"
        );
    } else {
        match result.unwrap().exchange {
            Some(ExchangeResult::Order(r)) if !all => assert!(r.reduce_only),
            Some(ExchangeResult::CloseBatch(batch)) => {
                assert_eq!(
                    batch.items.len(),
                    if case == Case::Partial {
                        2
                    } else if partial {
                        1
                    } else {
                        before.len()
                    }
                );
                for item in batch.items {
                    assert!(
                        matches!(item.outcome, CloseBatchOutcome::Submitted(_)),
                        "{item:?}"
                    );
                }
            }
            other => panic!("missing close receipts: {other:?}"),
        }
    }
    if partial {
        // Include the close just sent in the next account image. Even when
        // the native fill still lags, the same free quantity cannot be reused.
        let state = state.as_ref().unwrap();
        let residual = if case == Case::Committed(Commitment::PartialFill) {
            "0.006"
        } else {
            "0.004"
        };
        if state.native_twap.lock().unwrap().exits.len() == 1 {
            *state.current_qty.lock().unwrap() = Some(residual);
            let retry = ctx.execute_manual_command(&cmd, None).await;
            let err = if all {
                let Some(ExchangeResult::CloseBatch(mut batch)) = retry.unwrap().exchange else {
                    panic!("missing retry")
                };
                let CloseBatchOutcome::Failed(e) = batch.items.pop().unwrap().outcome else {
                    panic!("spent twice")
                };
                e
            } else {
                retry.unwrap_err()
            };
            assert!(
                err.message.contains(&format!("residual net={residual}")),
                "{err}"
            );
        }
    }
    let cache = ctx.node.cache.borrow();
    let orders = cache.orders(None, Some(&id), None, None, None);
    let closes: Vec<_> = orders
        .iter()
        .filter(|o| o.is_reduce_only() && !o.is_open())
        .collect();
    if unsafe_group {
        assert!(closes.is_empty());
        assert_eq!(
            cache.positions_open_count(None, Some(&id), None, None, None),
            before.len()
        );
    } else {
        let mut total = Decimal::ZERO;
        for order in &closes {
            let (owner, qty) = before[&order.position_id().expect("original PID")];
            assert_eq!(order.strategy_id(), owner);
            assert_eq!(
                order.order_side(),
                if case == Case::Short {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                }
            );
            assert_eq!(order.filled_qty(), order.quantity());
            assert!(order.quantity() <= qty);
            if case != Case::Partial && !matches!(case, Case::Committed(_)) {
                assert_eq!(order.quantity(), qty);
            }
            total += order.quantity().as_decimal();
        }
        let gross: Decimal = before.values().map(|(_, qty)| qty.as_decimal()).sum();
        let expected = match case {
            Case::Partial => gross / Decimal::TWO,
            Case::Committed(Commitment::Terminal) => gross,
            Case::Committed(Commitment::PartialFill | Commitment::CaughtUp) => Decimal::new(2, 3),
            Case::Committed(_) => Decimal::new(4, 3),
            _ => gross,
        };
        eprintln!(
            "{case:?} paused={paused} all={all} gross={gross} submitted={total} expected={expected}"
        );
        if partial {
            assert_eq!(closes.len(), 1);
            assert_eq!(closes[0].strategy_id(), StrategyId::from("VELO-FIRST"));
            let plans = state.as_ref().unwrap().native_twap.lock().unwrap();
            assert_eq!((plans.submits, plans.cancels), (1, 0));
            assert_eq!(plans.exits, vec![total]);
        }
        assert_eq!(total, expected);
        if expected == gross {
            assert_eq!(
                cache.positions_open_count(None, Some(&id), None, None, None),
                0
            );
        }
    }
    assert_eq!(
        cache.orders_open_count(None, Some(&id), None, None, None),
        1 + usize::from(matches!(
            case,
            Case::Committed(Commitment::SameOwner | Commitment::OrdinarySell)
        )),
        "unrelated limit order must remain open"
    );
    assert_eq!(gate.is_paused(), paused);
    assert_eq!(
        ctx.node.risk_engine.borrow().trading_state(),
        expected_state
    );
    assert!(!ctx.is_nuke_in_progress() && ctx.latest_nuke_report().is_none());
    Ok(())
}

#[test]
fn account_close_routes_each_owner_or_reports_residuals() {
    for live in [false, true] {
        for paused in [false, true] {
            for all in [false, true] {
                for case in [
                    Case::Manual,
                    Case::Strategy,
                    Case::Short,
                    Case::VenueMismatch,
                    Case::Mixed,
                    Case::Opposing,
                    Case::External,
                    Case::Conflicting,
                    Case::Partial,
                ] {
                    if (all && case == Case::Partial) || (!live && case == Case::VenueMismatch) {
                        continue;
                    }
                    run_isolated_local_test(move || async move {
                        eprintln!("{case:?}, live={live}, paused={paused}, all={all}");
                        if live {
                            let (host, _dir, http, ws, state) =
                                mock_live_host(None, false, None, None).await;
                            host.run_hosted(move |ctx| {
                                exercise(ctx, case, Some(state), paused, all)
                            })
                            .await
                            .unwrap();
                            http.abort();
                            ws.abort();
                        } else {
                            let host = LiveNodeHost::build_paper(
                                TraderId::from("TRADER-CLOSE"),
                                Venue::from("HYPERLIQUID"),
                                Money::from("100000 USDC"),
                                true,
                                None,
                                None,
                                None,
                            )
                            .unwrap();
                            host.run_hosted(move |ctx| exercise(ctx, case, None, paused, all))
                                .await
                                .unwrap();
                        }
                    });
                }
            }
        }
    }
}

#[test]
fn competing_close_reservations_limit_both_commands_in_active_and_reducing() {
    for paused in [false, true] {
        for all in [false, true] {
            for kind in [
                Commitment::Twap,
                Commitment::CancelAck,
                Commitment::Terminal,
                Commitment::VenueOnly,
                Commitment::VenueTwap,
                Commitment::SameOwner,
                Commitment::OrdinarySell,
                Commitment::MultipleOwners,
                Commitment::InFlight,
            ] {
                run_isolated_local_test(move || async move {
                    eprintln!("{kind:?} paused={paused} all={all}");
                    let (host, _dir, http, ws, state) =
                        mock_live_host(None, false, None, None).await;
                    host.run_hosted(move |ctx| {
                        exercise(ctx, Case::Committed(kind), Some(state), paused, all)
                    })
                    .await
                    .unwrap();
                    http.abort();
                    ws.abort();
                });
            }
        }
    }
}

fn partial_matrix(kind: Commitment) {
    for paused in [false, true] {
        for all in [false, true] {
            run_isolated_local_test(move || async move {
                let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
                host.run_hosted(move |ctx| {
                    exercise(ctx, Case::Committed(kind), Some(state), paused, all)
                })
                .await
                .unwrap();
                http.abort();
                ws.abort();
            });
        }
    }
}

#[test]
fn partial_exit_still_owes_unreflected_fill() {
    partial_matrix(Commitment::PartialFill);
}

#[test]
fn partial_exit_releases_only_after_catchup() {
    partial_matrix(Commitment::CaughtUp);
}

#[test]
fn partial_exit_from_larger_opening_uses_synced_position() {
    partial_matrix(Commitment::LargerOpening);
}

fn paper_exit_pair(oco: bool) {
    run_isolated_local_test(move || async move {
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-CLOSE"),
            Venue::from("HYPERLIQUID"),
            Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _sub = ctx.subscribe_manual_market(id).unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().quote(&id).is_none() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            let cmd = |s| Command::parse_repl(s).unwrap();
            let commands: &[&str] = if oco {
                &["buy 0.01 --sl 40000 --tp 60000", "buy 0.01"]
            } else {
                &[
                    "buy 0.02",
                    "limit sell 0.01 60000 --reduce-only",
                    "limit sell 0.01 61000 --reduce-only",
                ]
            };
            for &text in commands {
                ctx.execute_manual_command(&cmd(text), Some("BTC"))
                    .await
                    .unwrap();
            }
            let pid = {
                let cache = ctx.node.cache.borrow();
                let positions =
                    cache.positions_open_refs(None, Some(&id), None, Some(&ctx.account_id), None);
                assert_eq!(positions.len(), 1);
                let pos = &positions[0];
                assert_eq!(pos.quantity.as_decimal(), Decimal::new(2, 2));
                let orders =
                    cache.orders_open_refs(None, Some(&id), None, Some(&ctx.account_id), None);
                for o in &orders {
                    eprintln!(
                        "OCO cid={} pid={:?} parent={:?} qty={} link={:?} status={:?}",
                        o.client_order_id(),
                        o.position_id(),
                        o.parent_order_id(),
                        o.leaves_qty(),
                        o.linked_order_ids(),
                        o.status()
                    );
                }
                assert_eq!(orders.len(), 2);
                for o in &orders {
                    if !oco {
                        assert!(o.parent_order_id().is_none() && o.is_reduce_only());
                        assert_eq!(o.leaves_qty().as_decimal(), Decimal::new(1, 2));
                        continue;
                    }
                    assert_eq!(
                        o.contingency_type(),
                        Some(nautilus_model::enums::ContingencyType::Oco)
                    );
                    assert_eq!(o.position_id(), Some(pos.id));
                    let sibling = orders
                        .iter()
                        .find(|s| s.client_order_id() != o.client_order_id())
                        .unwrap();
                    assert_eq!(o.linked_order_ids().unwrap(), &[sibling.client_order_id()]);
                    assert_eq!(o.parent_order_id(), Some(pos.opening_order_id));
                    assert_eq!(o.leaves_qty().as_decimal(), Decimal::new(1, 2));
                }
                pos.id
            };
            let result = ctx.execute_manual_command(&cmd("close -s BTC"), None).await;
            eprintln!("OCO close error={:?}", result.as_ref().err());
            if !oco {
                let err = result.unwrap_err();
                assert!(err.message.contains("no uncommitted position"), "{err}");
                let cache = ctx.node.cache.borrow();
                assert_eq!(
                    cache.position(&pid).unwrap().quantity.as_decimal(),
                    Decimal::new(2, 2)
                );
                assert_eq!(
                    cache.orders_open_count(None, Some(&id), None, Some(&ctx.account_id), None),
                    2
                );
                return Ok(());
            }
            let Some(ExchangeResult::Order(order)) = result.unwrap().exchange else {
                panic!("missing close order")
            };
            assert_eq!(order.quantity.as_decimal(), Decimal::new(1, 2));
            assert!(order.reduce_only);
            let cache = ctx.node.cache.borrow();
            assert_eq!(
                cache.position(&pid).unwrap().quantity.as_decimal(),
                Decimal::new(1, 2)
            );
            assert_eq!(
                cache.orders_open_count(None, Some(&id), None, Some(&ctx.account_id), None),
                2
            );
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn paper_close_counts_mutually_linked_oco_children_once() {
    paper_exit_pair(true);
}
#[test]
fn paper_close_keeps_independent_exit_reservations_separate() {
    paper_exit_pair(false);
}
