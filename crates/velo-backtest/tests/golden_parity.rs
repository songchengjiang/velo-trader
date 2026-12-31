// SPDX-License-Identifier: LGPL-3.0-or-later
//! Deterministic, offline SDK and replay contracts.
#![cfg(feature = "ts")]

#[path = "fixtures/golden/book.rs"]
mod book;
use book::write_l2_snapshots;
use nautilus_model::{
    data::{Bar, BarType, BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::Path,
    sync::{Arc, atomic::AtomicBool},
};
use velo_backtest::{JobDiagnostics, WorkerBudget, execute};
use velo_command::{jobs::StreamKind, test_project::write_test_strategy_project};
use velo_engine_core::params::derive_market_order_limit_price;
use velo_ts_runtime::{MarketEvent, TsStrategyCore};

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const HOUR: i64 = 3_600_000;

fn normalize(value: &mut Value, indicator: bool) {
    match value {
        Value::Array(a) => a.iter_mut().for_each(|item| normalize(item, indicator)),
        Value::Object(o) => o
            .iter_mut()
            .for_each(|(field, item)| normalize(item, indicator && field != "count")),
        Value::Number(n) if n.is_f64() || indicator => {
            let fixed = format!("{:.10}", n.as_f64().unwrap());
            *value = Value::String(if fixed == "-0.0000000000" {
                "0.0000000000".into()
            } else {
                fixed
            });
        }
        _ => {}
    }
}

// Canonical JSON uses sorted keys, LF and a final newline. Hash the replay,
// so updating the fixture alone cannot bless a change in engine behavior.
fn golden(name: &str, mut actual: Value) {
    let (fixture, digest) = match name {
        "G1" => (
            include_str!("fixtures/golden/G1.json"),
            "17c91666f25244a0c3afe79680b65307e877b4e9d878ffb4d246c1537e92a441",
        ),
        "G2" => (
            include_str!("fixtures/golden/G2.json"),
            "ab298e761b62c1bb2381bba5d09e6389f55bcc19e715b8be0d960ac98a918556",
        ),
        "G3" => (
            include_str!("fixtures/golden/G3.json"),
            "942f9646092488384449fc96f83d64be37ff0930aa1bba873c4ff3c16e0f7b08",
        ),
        "G4" => (
            include_str!("fixtures/golden/G4.json"),
            "766a6219205661d7d37e43580490608a890b5629951757ed550cf43858858c7a",
        ),
        "G5" => (
            include_str!("fixtures/golden/G5.json"),
            "8ddd82699535875ebd9ba35aeec048baf7eaba158ed9e0851900c97e35c8402a",
        ),
        _ => panic!("unknown snapshot {name}"),
    };
    // JSON.stringify also emits whole-valued indicator floats as integers.
    normalize(&mut actual, name == "G5");
    actual.sort_all_objects();
    let canonical = serde_json::to_string_pretty(&actual).unwrap() + "\n";
    assert_eq!(canonical, fixture.replace("\r\n", "\n"), "{name} snapshot");
    assert_eq!(
        format!("{:x}", Sha256::digest(canonical.as_bytes())),
        digest,
        "{name} digest"
    );
}

fn replay(root: &Path, from: i64, to: i64, strategy: &str, funding: bool) -> (Value, Value) {
    write_test_strategy_project(root.join("golden"), strategy).unwrap();
    let mut diagnostics = JobDiagnostics::default();
    let mut output = Vec::new();
    let mut args = vec![
        "run",
        "--parquet",
        "book.parquet",
        "--strategy",
        "golden",
        "--return-bucket-ms",
        "3600000",
        "--export-json",
        "summary.json",
        "--json",
    ];
    if funding {
        args.extend(["--funding-catalog", "."]);
    } else {
        args.extend(["--funding", "disabled"]);
    }
    let mut args: Vec<String> = args.into_iter().map(String::from).collect();
    args.extend([
        "--from".into(),
        from.to_string(),
        "--to".into(),
        to.to_string(),
    ]);
    let code = execute(
        args,
        root,
        Arc::new(AtomicBool::new(false)),
        &mut output,
        &mut std::io::sink(),
        &WorkerBudget::for_host(1),
        &mut diagnostics,
    )
    .unwrap();
    assert_eq!(
        code,
        0,
        "{:?} {}",
        diagnostics.error,
        String::from_utf8_lossy(&output)
    );
    let report: Value = serde_json::from_slice(&output).unwrap();
    let (_, file) = diagnostics
        .exports
        .into_iter()
        .find(|(k, _)| *k == StreamKind::AnalyticsJson)
        .unwrap();
    let package: Value = serde_json::from_reader(file).unwrap();
    assert_eq!(package["analytics_version"], 1);
    assert_eq!(package["summary"]["currency"], "USDC");
    assert!(!package.to_string().contains(" USDC"));
    (report, package)
}

// Every frame replaces both sides of a two-level book.
fn orders(prices: &[(i64, i64)], actions: &str) -> (Value, Value) {
    let dir = tempfile::tempdir().unwrap();
    let levels: Vec<_> = prices
        .iter()
        .map(|&(bid, ask)| {
            [
                bid.to_string(),
                (bid - 5).to_string(),
                ask.to_string(),
                (ask + 5).to_string(),
            ]
        })
        .collect();
    let frames = levels.iter().enumerate().map(|(i, p)| {
        (
            1000 + i as i64 * 1000,
            [
                [(p[0].as_str(), "0.01000"), (p[1].as_str(), "1.00000")],
                [(p[2].as_str(), "0.01000"), (p[3].as_str(), "1.00000")],
            ],
        )
    });
    write_l2_snapshots(&dir.path().join("book.parquet"), frames);
    let strategy = include_str!("fixtures/golden/orders.ts").replace("// ACTIONS", actions);
    let (report, package) = replay(
        dir.path(),
        1000,
        1000 + prices.len() as i64 * 1000,
        &strategy,
        false,
    );
    (events(&report), package)
}

fn events(report: &Value) -> Value {
    Value::Array(
        report["strategies"][0]["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|line| serde_json::from_str(line.as_str().unwrap()).unwrap())
            .collect(),
    )
}

#[test]
fn g1_post_only_maker_and_reject() {
    let (events, package) = orders(
        &[
            (50000, 50001),
            (50001, 50002),
            (49997, 49998),
            (49996, 49997),
        ],
        r#"
      if (n === 1) {
        parent = ctx.trade.limit({side:"BUY",amount:"0.01",price:50000,tif:"alo"});
        ctx.trade.limit({side:"BUY",amount:"0.01",price:50002,tif:"alo"});
      }"#,
    );
    golden(
        "G1",
        json!({"events":events, "costs":package["analytics"]["costs"]}),
    );
}

#[test]
fn g2_market_multilevel_slippage_5sigfigs() {
    let (events, package) = orders(
        &[(50000, 50001), (50001, 50002), (50002, 50003)],
        r#"
      if (n === 1) parent = ctx.trade.market({side:"BUY", amount:"0.025", slippage_bps:17});"#,
    );
    // At 1 bp the 50006 IOC cap admits the touch but excludes the
    // second ask at 50007. The remainder must not rest or fill later.
    let (protected, bounded) = orders(
        &[(50000, 50001), (50001, 50002), (49998, 49999)],
        r#"if (n === 1) parent = ctx.trade.market({side:"BUY", amount:"0.025", slippage_bps:1});"#,
    );
    assert_eq!(bounded["summary"]["fill_count"], 1, "{protected}");
    assert!(
        protected
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["type"] == "OrderFilled"
                && event["last_qty"] == "0.01000"
                && event["last_px"] == "50002.0"),
        "{protected}"
    );
    assert!(
        protected
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["type"] == "OrderCanceled"),
        "{protected}"
    );
    let limits: Vec<_> = [("50001", 5), ("123.45", 5), ("0.12345", 2)]
        .into_iter()
        .map(|(px, sz)| {
            let price: Decimal = px.parse().unwrap();
            [true, false].map(|buy| derive_market_order_limit_price(price, buy, 6 - sz, 17))
        })
        .collect();
    golden(
        "G2",
        json!({"events":events, "limits":limits, "costs":package["analytics"]["costs"]}),
    );
}

#[test]
fn g3_stop_take_reduce_only_tpsl() {
    let (bracket, _) = orders(
        &[
            (50000, 50001),
            (50001, 50002),
            (50002, 50003),
            (50020, 50021),
            (50021, 50022),
            (50022, 50023),
        ],
        r#"
      if (n === 1) parent = ctx.trade.market({side:"BUY",amount:"0.01",sl:49990,tp:50010});"#,
    );
    let (independent, _) = orders(
        &[
            (50000, 50001),
            (50001, 50002),
            (50002, 50003),
            (50020, 50021),
            (50021, 50022),
            (50000, 50001),
            (49999, 50000),
            (49980, 49981),
            (49979, 49980),
            (49978, 49979),
        ],
        r#"
      if (n === 1) parent = ctx.trade.market({side:"BUY",amount:"0.01"});
      if (n === 2) take = ctx.trade.take({side:"SELL",amount:"0.004",trigger:50010,reduce_only:true});
      if (n === 5) stop = ctx.trade.stop({side:"SELL",amount:"0.01",trigger:49990,reduce_only:true});
      if (n === 6) stop = ctx.trade.stop({side:"SELL",amount:"0.006",trigger:49990,reduce_only:true});"#,
    );
    golden("G3", json!({"bracket":bracket,"independent":independent}));
}

fn write_json(root: &Path, name: &str, value: Value) -> String {
    let data = serde_json::to_vec(&value).unwrap();
    fs::write(root.join(name), &data).unwrap();
    format!("{:x}", Sha256::digest(data))
}

#[test]
fn g4_hourly_funding_and_365d_sharpe_calmar() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let from = HOUR - 2000;
    let to = 49 * HOUR + 2000;
    let mut prices = Vec::new();
    let mut rates = Vec::new();
    let mut receipts = Vec::new();
    for hour in 1..=49 {
        let t = hour * HOUR;
        let px = 50000 + hour * 4 + [0, 100, -50, 25][hour as usize % 4];
        prices.push((px.to_string(), (px + 1).to_string()));
        let rate = if hour % 3 == 0 { "-0.0001" } else { "0.0002" };
        rates.push(json!({"coin":"BTC","time":t,"fundingRate":rate,"premium":"0"}));
        let path = format!("receipt-{hour}.json");
        let hash = write_json(
            root,
            &path,
            json!({"instrument":BTC,"block":t+1000,"event_ns":t*1_000_000+505249,
            "settlement_oracle_price":px.to_string(),"currency":"USD"}),
        );
        receipts.push(json!({"period_ms":t,"event_ms":t,"visible_ms":t+100,"rate_visible_ms":t+200,
            "basis":"settlement_event","source":format!("https://synthetic.invalid/{path}"),"path":path,"sha256":hash}));
    }
    let mut shards = Vec::new();
    for (source, rows) in [("funding", rates), ("settlement_oracle", receipts)] {
        let path = format!("{source}.json");
        let hash = write_json(root, &path, json!(rows));
        shards.push(
            json!({"source":source,"time_unit":"ms","from":from,"to":to,"path":path,"sha256":hash}),
        );
    }
    write_json(
        root,
        "catalog.json",
        json!({"version":1,"instruments":[{"instrument_id":BTC,
        "aliases":["BTC"],"shards":shards,"specs":[{"version":1,"from":from,"to":to,"szDecimals":5}]}]}),
    );
    let mut frames = vec![(from, "49999", "50001"), (from + 1000, "50000", "50002")];
    frames.extend(
        prices
            .iter()
            .enumerate()
            .map(|(i, (bid, ask))| ((i as i64 + 1) * HOUR + 300, bid.as_str(), ask.as_str())),
    );
    write_l2_snapshots(
        &root.join("book.parquet"),
        frames
            .into_iter()
            .map(|(t, b, a)| (t, [[(b, "1.00000")], [(a, "1.00000")]])),
    );
    let (report, package) = replay(
        root,
        from,
        to,
        include_str!("fixtures/golden/funding.ts"),
        true,
    );
    let ledger: Vec<_> = report["summary"]["funding_catalog"]["ledger"].as_array().unwrap().iter()
        .filter(|row| row["event"] == "Funding")
        .map(|row| json!({"period_ms":row["period_ms"],"cashflow":row["cashflow"],"currency":row["currency"]}))
        .collect();
    assert_eq!(ledger.len(), 49);
    let total: Decimal = ledger
        .iter()
        .map(|row| {
            row["cashflow"]
                .as_str()
                .unwrap()
                .parse::<Decimal>()
                .unwrap()
        })
        .sum();
    for key in ["funding_cashflow", "total_funding"] {
        assert_eq!(
            package["summary"][key]
                .as_str()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            total
        );
    }
    assert_eq!(
        package["analytics"]["performance"]["annualization_periods_per_year"],
        365.0 * 24.0
    );
    golden(
        "G4",
        json!({"events":events(&report),"ledger":ledger,"summary":package["summary"],"analytics":package["analytics"]}),
    );
}

#[tokio::test]
async fn g5_standard_indicators_frame_by_frame() {
    // Bypass the SDK factories to exercise native registry validation too.
    for kind in ["amat", "pressure", "swings", "fuzzy", "kp"] {
        let source = format!(
            r#"export default {{ indicators: {{ probe: {{ kind: "{kind}", input: "bar" }} }} }};"#
        );
        let result = TsStrategyCore::new(Path::new("probe.ts"), &source, None, None).await;
        assert!(
            matches!(result, Err(ref detail) if detail.contains(&format!("Unknown native indicator {kind}"))),
            "{kind}"
        );
    }
    let (mut rt, _, _) = TsStrategyCore::new(
        Path::new("indicators.ts"),
        include_str!("fixtures/golden/indicators.ts"),
        None,
        None,
    )
    .await
    .unwrap();
    let id = InstrumentId::from(BTC);
    let minute: BarType = format!("{id}-1-MINUTE-LAST-EXTERNAL").parse().unwrap();
    let parse = |lines: Vec<String>| serde_json::from_str::<Value>(&lines.join("")).unwrap();
    let start = parse(
        rt.start(id, Some(minute), Default::default())
            .await
            .unwrap(),
    );
    assert_eq!(start.as_object().unwrap().len(), 35);
    assert!(start.as_object().unwrap().values().all(Value::is_null));
    let mut frames = vec![start];
    for i in 1..=12_u64 {
        let ts = (i * 60_000_000_000).into();
        let mid = 100.0 + [0.0, 3.0, 4.0, 2.0, 1.0][i as usize % 5];
        let price = |offset: f64| Price::new(mid + offset, 0);
        let qty = Quantity::from("2");
        let delta = |side, offset, size, seq| {
            OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(side, price(offset), Quantity::new(size, 0), seq),
                RecordFlag::F_LAST as u8,
                i,
                ts,
                ts,
            )
        };
        let book = OrderBookDeltas::new(
            id,
            vec![
                OrderBookDelta::clear(id, i, ts, ts),
                delta(OrderSide::Buy, -1., i as f64, 1),
                delta(OrderSide::Sell, 1., 8., 2),
            ],
        );
        let quote = QuoteTick::new(id, price(-1.), price(1. + (i % 2) as f64), qty, qty, ts, ts);
        let trade = TradeTick::new(
            id,
            price(0.),
            qty,
            if i % 2 == 0 {
                AggressorSide::Buy
            } else {
                AggressorSide::Sell
            },
            TradeId::new(i.to_string()),
            ts,
            ts,
        );
        let bar = Bar::new(
            minute,
            price(-1.),
            price(2.),
            price(-2.),
            price(0.),
            Quantity::new(50. + (i % 4) as f64, 0),
            ts,
            ts,
        );
        let mut frame = serde_json::Map::new();
        for event in [
            MarketEvent::BookDeltas(&book),
            MarketEvent::Quote(&quote),
            MarketEvent::Trade(&trade),
            MarketEvent::Bar(&bar),
        ] {
            let update = parse(rt.invoke_market(event).await.unwrap());
            frame.extend(update.as_object().unwrap().clone());
        }
        assert_eq!(frame.len(), 35);
        frames.push(Value::Object(frame));
    }
    for (name, value) in frames.last().unwrap().as_object().unwrap() {
        assert_eq!(value["initialized"], true, "{name} never warmed up");
    }
    golden("G5", Value::Array(frames));
}
