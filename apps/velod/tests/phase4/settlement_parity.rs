//! Same crossing limit orders against an unchanged one-level BTC book.
//! The mock venue returns explicit execution prices and 5 bps taker commissions.
use super::*;
use velod::live_host::LiveNodeContext;

#[derive(Debug, PartialEq, Eq)]
struct Fill {
    instrument: InstrumentId,
    side: OrderSide,
    quantity: Decimal,
    price: Decimal,
    fee: Decimal,
}

async fn round_trip(ctx: &LiveNodeContext) -> Vec<Fill> {
    ctx.wait_until_running(Duration::from_secs(5))
        .await
        .unwrap();
    let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    timeout(WAIT, async {
        while ctx
            .recovery_gate
            .as_ref()
            .is_some_and(|gate| !gate.state().ready)
            || (!ctx.live_execution_enabled && ctx.cache.borrow().quote(&instrument).is_none())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let btc = ctx.resolve_instrument("BTC").unwrap();
    if ctx.live_execution_enabled {
        let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        ctx.cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                instrument,
                Price::from("50000.0"),
                Price::from("50001.0"),
                Quantity::from("2.00000"),
                Quantity::from("2.00000"),
                now,
                now,
            ))
            .unwrap();
    }
    let quote = ctx.cache.borrow().quote(&instrument).copied().unwrap();
    assert_eq!(
        (quote.bid_price, quote.ask_price),
        (Price::from("50000.0"), Price::from("50001.0"))
    );
    let sid = StrategyId::from("VELO-PARITY-01");
    let (tx, mut rx) = mpsc::unbounded_channel();
    ctx.attach_strategy(VeloStrategyBridge::new_live(
        sid,
        BridgeSubscriptions {
            instrument_id: instrument,
            extra_instruments: vec![],
            quotes: false,
            trades: false,
            book_deltas: false,
            bar_types: vec![],
            mark_funding: false,
            timer_ms: None,
            role_gate: None,
        },
        velod::bridge::MarketMailbox::new(vec![instrument]),
        tx,
        BridgeLiveWaiters::new(),
        ctx.risk_gate(),
        BridgeTelemetry::default(),
    ))
    .unwrap();
    let mut fills = Vec::new();
    for (side, px) in [(OrderSide::Buy, "50001.0"), (OrderSide::Sell, "50000.0")] {
        ctx.dispatch_strategy_trade_fire_and_forget(
            sid,
            &StrategyTrade::Limit {
                instrument_id: instrument,
                side,
                amount: "0.01000".into(),
                price: px.into(),
                tif: Some(StrategyTimeInForce::Ioc),
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            &btc,
        )
        .unwrap();
        let fill = timeout(Duration::from_secs(5), async {
            loop {
                match rx.recv().await.unwrap() {
                    StrategyExecutionEvent::OrderFilled(f) => break f,
                    StrategyExecutionEvent::OrderDenied(e) => panic!("denied {e:?}"),
                    StrategyExecutionEvent::OrderRejected(e) => panic!("rejected {e:?}"),
                    _ => {}
                }
            }
        })
        .await
        .expect("no IOC fill");
        assert_eq!(fill.strategy_id, sid);
        assert_eq!(fill.account_id, ctx.account_id);
        fills.push(Fill {
            instrument: fill.instrument_id,
            side: fill.order_side,
            quantity: fill.last_qty.as_decimal(),
            price: fill.last_px.as_decimal(),
            fee: fill.commission.expect("missing commission").as_decimal(),
        });
    }
    assert!(
        ctx.cache
            .borrow()
            .positions_open(None, Some(&instrument), Some(&sid), None, None)
            .is_empty()
    );
    assert!(
        ctx.cache
            .borrow()
            .orders_open(None, Some(&instrument), Some(&sid), None, None)
            .is_empty()
    );
    fills
}

fn node_fills(live: bool) -> Vec<Fill> {
    let res = Arc::new(Mutex::new(vec![]));
    let output = res.clone();
    run_isolated_local_test(move || async move {
        let host = if live {
            let (host, dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            state.charge_taker.store(true, Ordering::Release);
            let result = host
                .run_hosted(move |ctx| async move {
                    let fills = round_trip(&ctx).await;
                    *output.lock().unwrap() = fills;
                    Ok(())
                })
                .await;
            http.abort();
            ws.abort();
            drop(dir);
            result.unwrap();
            return;
        } else {
            LiveNodeHost::build_paper(
                TraderId::from("TRADER-PARITY-PAPER"),
                Venue::from("HYPERLIQUID"),
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap()
        };
        host.run_hosted(move |ctx| async move {
            let fills = round_trip(&ctx).await;
            *output.lock().unwrap() = fills;
            Ok(())
        })
        .await
        .unwrap();
    });
    Arc::try_unwrap(res).unwrap().into_inner().unwrap()
}

fn amount(v: &Value) -> Decimal {
    v.as_str()
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn same_ioc_fills_fees_and_flat_equity_across_three_modes() {
    // Set the paper clock fixture in an isolated process without mutating other tests.
    if std::env::var_os("VELO_PAPER_SIM_STATIC_QUOTES").as_deref()
        != Some(std::ffi::OsStr::new("1"))
    {
        let out = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "settlement_parity::same_ioc_fills_fees_and_flat_equity_across_three_modes",
                "--nocapture",
            ])
            .env("VELO_PAPER_SIM_STATIC_QUOTES", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let paper = node_fills(false);
    let live = node_fills(true);
    let temp = TempDir::new().unwrap();
    let pq = temp.path().join("flat.parquet");
    let strategy = temp.path().join("cross.ts");
    let csv = temp.path().join("fills.csv");
    write_l2_parquet(
        &pq,
        &[
            (1000, "50000.0", "50001.0"),
            (2000, "50000.0", "50001.0"),
            (3000, "50000.0", "50001.0"),
            (4000, "50000.0", "50001.0"),
        ],
    );
    fs::write(
        &strategy,
        r#"import { VeloStrategy } from "@velo/strategy-sdk";
let i=0;
export default VeloStrategy({on_quote(ctx){
    if (++i===1) ctx.trade.limit({side:"BUY",price:"50001.0",amount:"0.01000",tif:"ioc"});
    if (i===2) ctx.trade.limit({side:"SELL",price:"50000.0",amount:"0.01000",tif:"ioc"});
}});"#,
    )
    .unwrap();
    let report = run_headless_backtest_json(&[
        "--parquet",
        pq.to_str().unwrap(),
        "--strategy",
        strategy.to_str().unwrap(),
        "--from",
        "1000",
        "--to",
        "5000",
        "--balance",
        "100000",
        "--export-trades",
        csv.to_str().unwrap(),
    ]);
    let history = fs::read_to_string(csv)
        .unwrap()
        .lines()
        .skip(1)
        .map(|row| {
            let cols: Vec<_> = row.split(',').collect();
            Fill {
                instrument: InstrumentId::from(cols[2]),
                side: match cols[3] {
                    "BUY" => OrderSide::Buy,
                    "SELL" => OrderSide::Sell,
                    s => panic!("{s}"),
                },
                quantity: cols[5].parse().unwrap(),
                price: cols[6].parse().unwrap(),
                fee: cols[7].parse().unwrap(),
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(paper, live, "Paper vs local Hyperliquid WS");
    assert_eq!(history, paper, "Backtest vs Paper");
    assert_eq!(history.len(), 2);
    let mut balance = Decimal::from(100000);
    for (i, f) in history.iter().enumerate() {
        assert_eq!(
            f.side,
            if i == 0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            }
        );
        assert_eq!(f.quantity, Decimal::new(1, 2));
        assert_eq!(f.price, Decimal::from(50001 - i as i32));
        assert_eq!(f.fee, f.quantity * f.price * Decimal::new(5, 4));
        balance += if i == 0 {
            -f.quantity * f.price
        } else {
            f.quantity * f.price
        };
        balance -= f.fee;
    }
    assert_eq!(
        amount(&report["summary"]["total_fees"]),
        Decimal::new(500005, 6)
    );
    assert_eq!(amount(&report["summary"]["final_equity"]), balance);
}
