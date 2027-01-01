//! The same position spans one settlement on an unchanged BTC book. Live
//! consumes private account reports from a loopback exchange. Only the two
//! simulators calculate a debit from a rate and settlement oracle.
use super::*;
use nautilus_common::msgbus::{publish_quote, switchboard::get_quotes_topic};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use sha2::{Digest, Sha256};
use velo_venues_core::funding::{FundingPlan, FundingWindow, HOUR_MS, Settlement};
use velod::live_host::LiveNodeContext;

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";

#[derive(Debug, PartialEq, Eq)]
struct Fill {
    instrument: InstrumentId,
    side: OrderSide,
    quantity: Decimal,
    price: Decimal,
    fee: Decimal,
}

#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    fills: Vec<Fill>,
    funding: Decimal,
    flat_equity: Decimal,
}

// One resting order is enough for this venue fixture. A modify cancels the
// old venue ID and opens its replacement, preserving the client order ID.
pub(super) fn order_action(
    state: &MockLiveState,
    action: &Value,
    resting: &mut Option<Value>,
    updates: &mut Vec<Value>,
) -> Value {
    let old = resting.take().expect("mock has no working order");
    let modify = action["type"] == "modify";
    let target = match action["type"].as_str().unwrap() {
        "modify" => &action["oid"],
        "cancel" => &action["cancels"][0]["o"],
        "cancelByCloid" => &action["cancels"][0]["cloid"],
        _ => unreachable!(),
    };
    assert!(
        !target.is_null() && (target == &old["oid"] || target == &old["cloid"]),
        "{action}"
    );
    updates.push(json!({"order":old,"status":"canceled","statusTimestamp":1700000000001_u64}));
    if !modify {
        return json!({"type":"cancel","data":{"statuses":["success"]}});
    }
    let order = &action["order"];
    let oid = state.next_oid.fetch_add(1, Ordering::Relaxed);
    let new = json!({
        "coin":"BTC","side":if order["b"] == true {"B"} else {"A"},
        "limitPx":order["p"],"sz":order["s"],"origSz":order["s"],
        "oid":oid,"cloid":order["c"],"timestamp":1700000000002_u64
    });
    updates.push(json!({"order":new,"status":"open","statusTimestamp":1700000000002_u64}));
    *resting = Some(new);
    json!({"type":"order","data":{"statuses":[{"resting":{"oid":oid}}]}})
}

async fn amend_and_cancel(
    ctx: &LiveNodeContext,
    sid: StrategyId,
    btc: &InstrumentAny,
    rx: &mut mpsc::Receiver<StrategyExecutionEvent>,
) {
    let instrument_id = btc.id();
    let dispatch = |trade| {
        ctx.dispatch_strategy_trade_fire_and_forget(sid, &trade, btc)
            .unwrap()
    };
    dispatch(StrategyTrade::Limit {
        instrument_id,
        side: OrderSide::Buy,
        amount: "0.01000".into(),
        price: "49000.0".into(),
        tif: Some(StrategyTimeInForce::Gtc),
        sl: None,
        tp: None,
        reduce_only: false,
        ttl_ms: None,
        client_order_id: None,
    });
    let event = timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let StrategyExecutionEvent::OrderAccepted(accepted) = event else {
        panic!("missing GTC acceptance {event:?}");
    };
    let id = accepted.client_order_id;
    dispatch(StrategyTrade::Amend {
        instrument_id,
        order_id: id.to_string(),
        price: Some("49100.0".into()),
        amount: None,
        ttl_ms: None,
    });
    let event = timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let StrategyExecutionEvent::OrderUpdated(updated) = event else {
        panic!("missing amendment {event:?}");
    };
    assert_eq!(updated.client_order_id, id);
    assert_eq!(updated.price.unwrap().as_decimal(), Decimal::from(49100));
    dispatch(StrategyTrade::Cancel {
        instrument_id,
        order_id: id.to_string(),
    });
    let event = timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let StrategyExecutionEvent::OrderCanceled(canceled) = event else {
        panic!("missing cancellation {event:?}");
    };
    assert_eq!(canceled.client_order_id, id);
    assert!(ctx.node.cache.borrow().order(&id).unwrap().is_closed());
}

fn balance(ctx: &LiveNodeContext) -> Decimal {
    ctx.node
        .cache
        .borrow()
        .account(&ctx.account_id)
        .unwrap()
        .balance(Some(Currency::USDC()))
        .unwrap()
        .total
        .as_decimal()
}

async fn changed_balance(ctx: &LiveNodeContext, previous: Decimal) -> Decimal {
    timeout(Duration::from_secs(5), async {
        loop {
            let current = balance(ctx);
            if current != previous {
                return current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("balance remained {previous}"))
}

// Exchange snapshots have different raw collateral and equity while long.
// Wait for both the adapter and the portfolio to process each WS report.
async fn exchange_report(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    value: &str,
    position_funding: Option<&str>,
) -> Decimal {
    let equity: Decimal = value.parse().unwrap();
    let long = position_funding.is_some();
    let notional = if long {
        Decimal::new(50001, 2)
    } else {
        Decimal::ZERO
    };
    let raw = equity - notional;
    let positions = if let Some(paid) = position_funding {
        json!([{"type":"oneWay","position":{
            "coin":"BTC","szi":"0.01","entryPx":"50001","positionValue":"500.01",
            "unrealizedPnl":"0","returnOnEquity":"0","marginUsed":"100.002",
            "leverage":{"type":"cross","value":5},
            "cumFunding":{"allTime":paid,"sinceOpen":paid,"sinceChange":paid}
        }}])
    } else {
        json!([])
    };
    *state.current_qty.lock().unwrap() = long.then_some("0.01");
    state.settlement.send_replace(json!({
        "assetPositions":positions, "withdrawable":raw.to_string(),
        "crossMarginSummary":{"accountValue":value,"totalRawUsd":raw.to_string(),
            "totalNtlPos":notional.to_string(),"totalMarginUsed": if long {"100.002"} else {"0"}}
    }));
    let adapter = ctx.venue.adapter.as_ref().unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(reported) = adapter.latest_equity_usdc()
                && reported == equity
                && balance(ctx) == raw
            {
                return reported;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "unapplied clearinghouseState for {value}, equity {:?}, balance {}",
            adapter.latest_equity_usdc(),
            balance(ctx)
        )
    })
}

async fn round_trip(ctx: &LiveNodeContext, live: Option<&MockLiveState>, event_ms: u64) -> Outcome {
    ctx.wait_until_running(Duration::from_secs(5))
        .await
        .unwrap();
    let instrument = InstrumentId::from(BTC);
    timeout(WAIT, async {
        while ctx
            .venue
            .recovery_gate
            .as_ref()
            .is_some_and(|gate| !gate.state().ready)
            || (!ctx.venue.live_execution_enabled
                && ctx.node.cache.borrow().quote(&instrument).is_none())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let btc = ctx.resolve_instrument("BTC").unwrap();
    if ctx.venue.live_execution_enabled {
        let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        ctx.node
            .cache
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
    let quote = ctx.node.cache.borrow().quote(&instrument).copied().unwrap();
    assert_eq!(
        (quote.bid_price, quote.ask_price),
        (Price::from("50000.0"), Price::from("50001.0"))
    );
    let sid = StrategyId::from("VELO-PARITY-01");
    let (driver, mut rx) =
        execution_probe::observe(MailboxDriver::new(velod::bridge::MarketMailbox::new(vec![
            instrument,
        ])));
    ctx.attach_strategy(VeloStrategyBridge::new(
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
        }
        .with_quote_depth(),
        driver,
        ctx.risk_gate().into_guard(),
        BridgeTelemetry::default(),
    ))
    .unwrap();
    let mut fills = Vec::new();
    let mut funding = Decimal::ZERO;
    let mut current = balance(ctx);
    assert_eq!(current, Decimal::from(100_000));
    amend_and_cancel(ctx, sid, &btc, &mut rx).await;
    assert_eq!(balance(ctx), current);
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
        if side == OrderSide::Buy {
            let before;
            if let Some(state) = live {
                before = exchange_report(ctx, state, "99999.749995", Some("0")).await;
                current = exchange_report(ctx, state, "99999.239995", Some("0.51")).await;
            } else {
                before = changed_balance(ctx, current).await;
                // Advance the real Paper simulator's clock without waiting for
                // the next UTC hour. Replaying the tick must not debit twice.
                let ts = UnixNanos::from(event_ms * 1_000_000);
                let advance = QuoteTick::new(
                    instrument,
                    quote.bid_price,
                    quote.ask_price,
                    quote.bid_size,
                    quote.ask_size,
                    ts,
                    ts,
                );
                for _ in 0..2 {
                    publish_quote(get_quotes_topic(instrument), &advance);
                }
                current = changed_balance(ctx, before).await;
            }
            assert_eq!(before, Decimal::from(100_000) - fills[0].fee);
            funding = current - before;
        } else if let Some(state) = live {
            current = exchange_report(ctx, state, "99998.979995", None).await;
        } else {
            current = changed_balance(ctx, current).await;
        }
    }
    assert!(
        ctx.node
            .cache
            .borrow()
            .positions_open(None, Some(&instrument), Some(&sid), None, None)
            .is_empty()
    );
    assert!(
        ctx.node
            .cache
            .borrow()
            .orders_open(None, Some(&instrument), Some(&sid), None, None)
            .is_empty()
    );
    assert_eq!(balance(ctx), current);
    Outcome {
        fills,
        funding,
        flat_equity: current,
    }
}

fn node_outcome(live: bool) -> Outcome {
    let res = Arc::new(Mutex::new(None));
    let output = res.clone();
    run_isolated_local_test(move || async move {
        if live {
            let (host, dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            state.charge_taker.store(true, Ordering::Release);
            let result = host
                .run_hosted(move |ctx| async move {
                    let result = round_trip(&ctx, Some(&state), 0).await;
                    *output.lock().unwrap() = Some(result);
                    Ok(())
                })
                .await;
            http.abort();
            ws.abort();
            drop(dir);
            result.unwrap();
            return;
        }
        let from_ms = get_atomic_clock_realtime().get_time_ms();
        let period = from_ms / HOUR_MS * HOUR_MS;
        let event_ms = period + HOUR_MS + 60_000;
        let venue = Venue::from("HYPERLIQUID");
        let mut plan = FundingPlan::default();
        plan.record_time(venue, period).unwrap();
        plan.insert(
            InstrumentId::from(BTC),
            Settlement {
                event_ms,
                hourly_rate: Some(Decimal::new(1, 3)),
                oracle_price: Some(Decimal::from(51000)),
                evidence: json!({"source":"synthetic"}),
            },
        )
        .unwrap();
        let host = LiveNodeHost::build_paper_with_settlement(
            TraderId::from("TRADER-PARITY-PAPER"),
            venue,
            Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
            None,
            None,
            Some(FundingWindow {
                from_ms,
                to_ms: event_ms + 60_000,
                plan,
            }),
        )
        .unwrap();
        host.run_hosted(move |ctx| async move {
            let result = round_trip(&ctx, None, event_ms).await;
            *output.lock().unwrap() = Some(result);
            Ok(())
        })
        .await
        .unwrap();
    });
    Arc::try_unwrap(res).unwrap().into_inner().unwrap().unwrap()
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

fn fixture(root: &Path) {
    fn write_json(path: &Path, value: Value) -> String {
        let bytes = serde_json::to_vec(&value).unwrap();
        fs::write(path, &bytes).unwrap();
        format!("{:x}", Sha256::digest(bytes))
    }
    let mut instruments = vec![];
    for (coin, bid, ask, precision) in [
        ("BTC", "50000.0", "50001.0", 5),
        ("ETH", "2999.0", "3000.0", 4),
    ] {
        let book = format!("{coin}.parquet");
        let rows = [3598000, 3599000, 3600100, 3601000, 3601500].map(|t| (t, bid, ask));
        write_l2_parquet(&root.join(&book), &rows);
        let mut shards = vec![
            json!({"source":"l2_book","time_unit":"ms","from":3598000,"to":3603000,
            "path":book,"sha256":format!("{:x}",Sha256::digest(fs::read(root.join(&book)).unwrap()))}),
        ];
        if coin == "BTC" {
            let hash = write_json(
                &root.join("receipt.json"),
                json!({
                    "instrument":BTC,"event_ns":3600000000000_u64,"block":100,
                    "settlement_oracle_price":"51000.0","currency":"USD"
                }),
            );
            for (source, records) in [
                (
                    "funding",
                    json!([{"coin":"BTC","time":3600000,"fundingRate":"0.001","premium":"0"}]),
                ),
                (
                    "settlement_oracle",
                    json!([{"period_ms":3600000,"event_ms":3600000,
                    "visible_ms":3600000,"rate_visible_ms":3600000,"basis":"settlement_event",
                    "source":"https://synthetic.invalid/receipt.json","path":"receipt.json","sha256":hash}]),
                ),
            ] {
                let path = format!("{source}.json");
                let hash = write_json(&root.join(&path), records);
                shards.push(
                    json!({"source":source,"time_unit":"ms","from":3598000,"to":3603000,
                    "path":path,"sha256":hash}),
                );
            }
        }
        instruments.push(
            json!({"instrument_id":format!("{coin}-USD-PERP.HYPERLIQUID"),"aliases":[coin],
            "specs":[{"version":1,"from":3598000,"to":3603000,"szDecimals":precision}],
            "shards":shards}),
        );
    }
    write_json(
        &root.join("catalog.json"),
        json!({"version":1,"instruments":instruments}),
    );
}

#[test]
fn same_ioc_fills_fees_and_flat_equity_across_three_modes() {
    // Set the paper clock fixture in an isolated process without mutating other tests.
    if std::env::var_os("VELO_SETTLEMENT_PARITY_CHILD").is_none() {
        let workdir = TempDir::new().unwrap();
        let namespace = format!("parity-{}", std::process::id());
        let log = workdir.path().join("test.log");
        let output = fs::File::create(&log).unwrap();
        // A detached daemon can inherit the child's pipes on Windows. Wait
        // for the test process itself and stop its own daemon before reading.
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "settlement_parity::same_ioc_fills_fees_and_flat_equity_across_three_modes",
                "--nocapture",
            ])
            .env("VELO_SETTLEMENT_PARITY_CHILD", "1")
            .env("VELO_PAPER_SIM_STATIC_QUOTES", "1")
            .env("VELO_IPC_NAMESPACE", &namespace)
            .env("VELO_DATA_DIR", workdir.path())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .status()
            .unwrap();
        let stop = Command::new(velo_cli_bin())
            .env("VELO_IPC_NAMESPACE", &namespace)
            .env("VELO_DATA_DIR", workdir.path())
            .args(["stop", "--environment", "backtest"])
            .output()
            .unwrap();
        let stdout = fs::read_to_string(&log).unwrap();
        assert!(
            status.success() && stdout.contains("1 passed") && stop.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&stop.stderr)
        );
        return;
    }
    let paper = node_outcome(false);
    let live = node_outcome(true);
    assert_eq!(paper, live, "Paper vs local Hyperliquid WS");
    assert_eq!(paper.funding, Decimal::new(-51, 2));
    let temp = TempDir::new().unwrap();
    fixture(temp.path());
    for form_b in [false, true] {
        compare_backtest(temp.path(), form_b, &paper);
    }
}

fn compare_backtest(root: &Path, form_b: bool, paper: &Outcome) {
    let strategy = root.join("cross");
    let csv = root.join(if form_b { "bound.csv" } else { "fills.csv" });
    let roles = if form_b {
        r#"roles: [
        {name:"feed",permission:"observe",inputs:["quote"]},
        {name:"leg",permission:"trade",inputs:["quote"]}],"#
    } else {
        ""
    };
    let target = if form_b { r#"instrument:"leg","# } else { "" };
    velo_command::test_project::write_test_strategy_project(
        &strategy,
        r#"import { VeloStrategy } from "@velo/strategy-sdk";
let i=0, resting;
export default VeloStrategy({__ROLES__ on_quote(ctx,q){
    if (!q.instrument_id.startsWith("BTC")) return;
    if (++i===1) {
        resting = ctx.trade.limit({__TARGET__ side:"BUY",price:"49000.0",amount:"0.01000",tif:"gtc"});
        ctx.trade.limit({__TARGET__ side:"BUY",price:"50001.0",amount:"0.01000",tif:"ioc"});
    }
    if (i===3) ctx.trade.limit({__TARGET__ side:"SELL",price:"50000.0",amount:"0.01000",tif:"ioc"});
}, on_order_event(ctx,ev) {
    if (ev.client_order_id !== resting) return;
    if (ev.type==="OrderAccepted") ctx.trade.amend({__TARGET__ order_id:resting,price:"49100.0"});
    if (ev.type==="OrderUpdated" && Number(ev.price)===49100) ctx.trade.cancel({__TARGET__ order_id:resting});
}});"#.replace("__ROLES__",roles).replace("__TARGET__",target),
    )
    .unwrap();
    let report = run_headless_backtest_json(&[
        "--data-dir",
        root.to_str().unwrap(),
        if form_b { "--bind" } else { "--symbols" },
        if form_b { "leg=BTC,feed=ETH" } else { "BTC" },
        "--strategy",
        strategy.to_str().unwrap(),
        "--from",
        "3598000",
        "--to",
        "3603000",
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
    assert_eq!(history, paper.fills, "Backtest vs Paper, form_b={form_b}");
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
    let ledger = report["ledger"].as_array().unwrap();
    let actions: Vec<_> = ledger
        .iter()
        .filter(|row| row["order"] == 1)
        .filter_map(|row| row["event"].as_str())
        .filter(|event| matches!(*event, "Accepted" | "Updated" | "Canceled"))
        .collect();
    assert_eq!(actions, ["Accepted", "Updated", "Canceled"], "{ledger:?}");
    let flows: Vec<_> = report["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["event"] == "Funding")
        .collect();
    assert_eq!(flows.len(), 1);
    assert_eq!(flows[0]["instrument"], BTC);
    assert_eq!(flows[0]["time_ns"], 3600000000000_u64);
    assert_eq!(amount(&flows[0]["cashflow"]), paper.funding);
    assert_eq!(
        amount(&report["summary"]["funding_cashflow"]),
        paper.funding
    );
    assert_eq!(
        amount(&report["summary"]["final_balance"]),
        balance + paper.funding
    );
    assert_eq!(
        amount(&report["summary"]["final_equity"]),
        paper.flat_equity
    );
    assert_eq!(paper.flat_equity, balance + paper.funding);
}
