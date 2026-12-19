use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};

const START: i64 = 59000;

fn replay(actions: &str, latency: u64) -> Value {
    let dir = tempfile::tempdir().unwrap();
    // Both limits can cross at every eligible tick. Identify the actual
    // submission by client ID, since the execution price can be identical.
    write_l2_parquet(
        &dir.path().join("book.parquet"),
        &[0, 1, 10, 11, 20].map(|ms| (START + ms, "96.5", "97.0")),
    );
    // A catalog anchors on_start to the opening of the trading window.
    let hash = Sha256::digest(fs::read(dir.path().join("book.parquet")).unwrap());
    fs::write(
        dir.path().join("catalog.json"),
        json!({
            "version":1,"instruments":[{
                "instrument_id":"BTC-USD-PERP.HYPERLIQUID","aliases":["BTC"],
                "specs":[{"version":1,"from":0,"to":60000,"szDecimals":5}],
                "shards":[{"source":"l2_book","from":1,"to":60000,"time_unit":"ms",
                    "path":"book.parquet","sha256":format!("{hash:x}")}]
            }]
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        dir.path().join("startup.ts"),
        r#"
        const prices = new Map();
        export default {
            on_start(ctx) {
                const buy = price => prices.set(ctx.trade.limit({
                    side:"BUY", amount:"0.01000", price:String(price)
                }), price);
                buy(98);
                ACTIONS
            },
            on_quote() {},
            on_order_event(ctx,e) {
                if (e.type === "OrderFilled") ctx.log("filled " + prices.get(e.client_order_id));
                if (e.type === "OrderDenied") ctx.log(e.reason);
            }
        }"#
        .replace("ACTIONS", actions),
    )
    .unwrap();
    let args = [
        "run",
        "--data-dir",
        ".",
        "--symbols",
        "BTC",
        "--strategy",
        "startup.ts",
        "--from",
        &START.to_string(),
        "--to",
        &(START + 30).to_string(),
        "--chunk-frames",
        "1",
        "--latency-ms",
        &latency.to_string(),
        "--json",
    ]
    .map(String::from);
    let mut out = Vec::new();
    let code = velo_backtest::execute(
        args.into(),
        dir.path(),
        Arc::default(),
        &mut out,
        &mut std::io::sink(),
        &velo_backtest::WorkerBudget::for_host(1),
        &mut Default::default(),
    )
    .unwrap();
    let report: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["strategies"][0]["quotes_processed"], 5, "{report}");
    assert_eq!(
        report["summary"]["pending_unsubmitted_commands"], 0,
        "{report}"
    );
    report
}

#[test]
fn both_scopes_withdraw_the_cold_order() {
    let control = replay("", 0);
    assert_eq!(
        control["strategies"][0]["recent_logs"],
        json!(["filled 98"]),
        "{control}"
    );
    for actions in [
        "ctx.trade.cancelAll({});",
        "ctx.trade.cancelAll({all_owned:true});",
        "ctx.trade.cancelAll({all_owned:true}); ctx.trade.cancelAll({all_owned:true});",
    ] {
        let run = replay(actions, 0);
        assert_eq!(run["summary"]["order_count"], 0, "{actions} {run}");
        assert_eq!(run["summary"]["fill_count"], 0, "{actions} {run}");
        assert_eq!(run["strategies"][0]["recent_logs"], json!([]), "{run}");
    }
}

#[test]
fn only_the_replacement_fills_at_its_original_deadline() {
    for latency in [0, 10, 11] {
        let run = replay("ctx.trade.cancelAll({all_owned:true}); buy(100);", latency);
        assert_eq!(run["summary"]["order_count"], 1, "{latency} {run}");
        assert_eq!(run["summary"]["fill_count"], 1, "{latency} {run}");
        assert_eq!(
            run["strategies"][0]["recent_logs"],
            json!(["filled 100"]),
            "{run}"
        );
        let fill = run["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e.get("fill").is_some())
            .unwrap();
        assert_eq!(
            fill["time_ns"],
            (START as u64 + latency.max(1)) * 1_000_000,
            "{run}"
        );
    }
}

#[test]
fn startup_cancellation_respects_risk_budget_owner_and_denial_order() {
    check_risk(false);
    check_risk(true);
}

fn check_risk(warm: bool) {
    use nautilus_model::{enums::OrderStatus, orders::Order};
    let dir = tempfile::tempdir().unwrap();
    let btc = HyperliquidL2ParquetDecoder::default_btc_perp()
        .unwrap()
        .instrument()
        .clone();
    let mut engine = l2_engine(&btc);
    let quote = |ts: u64| {
        QuoteTick::new(
            btc.id(),
            Price::from("100.0"),
            Price::from("100.5"),
            Quantity::from("2.00000"),
            Quantity::from("2.00000"),
            ts.into(),
            ts.into(),
        )
    };
    if warm {
        engine
            .kernel()
            .cache
            .borrow_mut()
            .add_quote(quote(0))
            .unwrap();
    }
    // On a warm start the three withdrawn legs were already charged.
    // Cold starts only charge the two surviving submissions.
    let tokens = if warm { 5 } else { 2 };
    let risk = VeloRiskGuard::in_memory_with_config(velo_storage::PersistedRiskConfig {
        max_order_notional: Some(10.into()),
        max_order_submit_rate: Some(format!("{tokens}/00:00:10")),
        max_cancel_rate: Some("2/00:00:10".into()),
        ..Default::default()
    })
    .unwrap();
    risk.begin_simulation(10000.into(), 0);
    let peer = StrategyId::from("VELO-PEER-102");
    let caller = StrategyId::from("VELO-CALLER-101");
    let mut statuses = Vec::new();
    let mut pending = Vec::new();
    for sid in [peer, caller] {
        let path = dir.path().join(format!("{sid}.ts"));
        let src = r#"
            const ids = new Map();
            let probed = false;
            export default {
                on_start(ctx) {
                    const leg = (price,amount="0.01") => ({side:"BUY",price,amount});
                    if (PEER) {ctx.trade.limit(leg("101")); return;}
                    ctx.trade.batch({orders:["101","102"].map(p => ({kind:"limit",...leg(p)}))});
                    ctx.trade.cancelAll({});
                    ctx.trade.limit(leg("101"));
                    ctx.trade.cancelAll({all_owned:true});
                    ids.set(ctx.trade.limit(leg("101","1")), "before");
                    ctx.trade.limit(leg("102"));
                    ids.set(ctx.trade.cancelAll({all_owned:true}), "cancel");
                    ids.set(ctx.trade.limit(leg("102","1")), "after");
                },
                on_quote(ctx) {
                    if (PEER || probed) return;
                    probed = true;
                    ids.set(ctx.trade.limit({side:"BUY",price:"101",amount:"0.01"}), "exhausted");
                },
                on_order_event(ctx,e) {
                    if(e.type==="OrderDenied") {
                        const label = ids.get(e.client_order_id);
                        ctx.log(label + " " + e.reason.split(":")[0]);
                        if (label === "before") ids.set(ctx.trade.cancel({order_id:"bogus"}), "child");
                    }
                }
            }"#
        .replace("PEER", if sid == peer { "true" } else { "false" });
        fs::write(&path, src).unwrap();
        let (staged, hash) = stage_strategy_file(&path, None).unwrap();
        let (tx, rx) = initial_status(sid.as_str(), sid.as_str(), btc.id(), hash);
        statuses.push(rx);
        let (handler, subs) = Box::new(SyncDirectDriverFactory::new(
            staged,
            sid,
            btc.clone(),
            None,
            BTreeMap::new(),
            RuntimeGuardConfig::default(),
            tx,
        ))
        .build_on_engine_thread(engine.kernel().cache.clone())
        .unwrap();
        let telemetry = BridgeTelemetry::default();
        pending.push(telemetry.pending_unsubmitted_commands.clone());
        engine
            .add_strategy(VeloStrategyBridge::new(
                sid,
                subs.with_l2_frames(),
                ReplayDriver::new(handler, DispatchDelays::new(10, 0)),
                risk.clone(),
                telemetry,
            ))
            .unwrap();
    }
    for ms in [1, 10, 11] {
        let ts = ms * 1_000_000;
        let data = vec![book_frame(btc.id(), ts, ms * 10), Data::Quote(quote(ts))];
        engine.add_data(data, None, false, true).unwrap();
        engine.run(None, None, None, true).unwrap();
        engine.clear_data();
        for rx in &statuses {
            assert_eq!(
                rx.borrow().state,
                StrategyState::Running,
                "{:?}",
                rx.borrow()
            );
        }
        assert!(statuses[0].borrow().recent_logs.is_empty());
        assert_eq!(
            statuses[1].borrow().recent_logs,
            [
                "before risk_order_limit",
                "cancel cancel_rate_limited",
                "after risk_order_limit",
                "child order_not_owned",
                "exhausted order_denied",
            ]
        );
        let gate = risk.status();
        assert_eq!(gate.open_orders_count, if ms == 1 { 2 } else { 0 });
        assert!(
            pending
                .iter()
                .all(|p| p.load(Ordering::Relaxed) == u64::from(ms == 1))
        );
        if ms == 1 {
            assert_eq!(gate.total_open_notional, rust_decimal::Decimal::new(203, 2));
            assert_eq!(
                risk.admit_cancel(1).unwrap_err().code,
                "cancel_rate_limited"
            );
        } else {
            assert!(gate.total_open_notional.is_zero());
            let cache = engine.kernel().cache.borrow();
            let mut accounts = Vec::new();
            for (owner, limit) in [(caller, 102.0), (peer, 101.0)] {
                let orders = cache.orders(None, Some(&btc.id()), Some(&owner), None, None);
                assert_eq!(orders.len(), 1);
                assert_eq!(orders[0].status(), OrderStatus::Filled);
                assert_eq!(orders[0].price().unwrap().as_f64(), limit);
                accounts.push(orders[0].account_id().unwrap());
            }
            assert_eq!(accounts[0], accounts[1]);
        }
    }
    engine.end().unwrap();
    engine.dispose();
}
