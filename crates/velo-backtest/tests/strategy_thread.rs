// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::BTreeMap;
use velo_strategy_step::{Session, StepReply, StepRequest};
use velo_ts_runtime::driver::spawn_strategy;

#[tokio::test]
async fn worker_market_queries_never_send_host_requests_or_read_future_ticks() {
    use nautilus_model::{
        data::QuoteTick,
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use velo_command::protocol::{InstrumentInfo, MarketProduct};
    use velo_strategy_step::{InputGap, StepBatch, StrategyMarketSnapshot};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("local");
    velo_command::test_project::write_test_strategy_project(
        &path,
        r#"
export default {
  roles: [
    { name: "leader", permission: "trade", inputs: ["quote"] },
    { name: "BTC", permission: "trade", inputs: ["quote"] },
  ],
  on_start(ctx) {
    ctx.log(ctx.query.instrument("BTC").symbol); // role takes precedence
    ctx.log(ctx.query.instrument("btc-usd-perp").symbol);
    for (const fn of [
      () => ctx.query.quote("BTC"), () => ctx.query.quote("leader"),
      () => ctx.query.instrument("UNBOUND"), () => ctx.query.book("btc")
    ]) {
      try { fn(); } catch (e) { ctx.log(e.code); }
    }
  },
  on_quote(ctx, q) {
    const quote = ctx.query.quote("btc");
    const book = ctx.query.book("leader", 1);
    if (!Number.isSafeInteger(quote.ts_event_ms) || "ts_init" in quote || "ts_event" in quote || typeof quote.bid_price !== "string") throw Error("unsafe quote timestamp");
    ctx.log([q.bid_price, quote.bid_price, book.bids[0][0], ctx.book("btc").bids[0][0]].join("/"));
  },
  on_stop(ctx) {
    if (ctx.book("btc") !== null) throw Error("book survived a gap");
    try { ctx.query.quote("leader"); } catch (e) { ctx.log(e.code); }
  },
};
"#,
    )
    .unwrap();
    let ready = spawn_strategy(&velo_command::test_project::bundle(&path).path, None, 8)
        .await
        .unwrap();
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let session = velo_strategy_step::RolePlan::compile(
        &ready.indicators,
        &BTreeMap::from([("leader".into(), btc), ("BTC".into(), eth)]),
    )
    .unwrap()
    .unwrap()
    .session;
    let quote = |bid: &str, ts: u64| {
        QuoteTick::new(
            btc,
            Price::from(bid),
            Price::from("105.0"),
            Quantity::from("1.0"),
            Quantity::from("2.0"),
            ts.into(),
            ts.into(),
        )
    };
    let market = StrategyMarketSnapshot {
        instruments: [(btc, "BTC"), (eth, "ETH")]
            .into_iter()
            .map(|(instrument, symbol)| InstrumentInfo {
                instrument: instrument.to_string(),
                symbol: symbol.into(),
                product: MarketProduct::Perpetual,
                price_increment: Price::from("0.1").as_decimal(),
                size_increment: Quantity::from("0.001").as_decimal(),
            })
            .collect(),
        quotes: vec![quote("100.0", 1)],
        freshness: Some(Duration::from_secs(60)),
        ..Default::default()
    };
    let start = StepRequest::Start {
        market: Box::new(market),
        session,
        bar_type: None,
        indicator_bars: BTreeMap::new(),
        bar_type_table: vec![],
        initial_params: BTreeMap::new(),
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let batch = StepRequest::StepBatch(Box::new(StepBatch {
        quotes: vec![quote("101.0", now), quote("102.0", now + 1)],
        ..Default::default()
    }));
    let gap = StepRequest::StepBatch(Box::new(StepBatch {
        gaps: vec![(btc, InputGap::Quote)],
        ..Default::default()
    }));
    let mut driver = ready.driver;
    for (request, expected) in [
        (
            start,
            vec![
                "ETH",
                "BTC",
                "quote_unavailable",
                "quote_stale",
                "unknown_instrument",
                "market_data_unavailable",
            ],
        ),
        (batch, vec!["101/101.0/101/101", "102/102.0/102/102"]),
        (gap, vec![]),
        (StepRequest::Stop, vec!["quote_unavailable"]),
        (StepRequest::FinishStop, vec![]),
    ] {
        driver.send(request, 1, 1).unwrap();
        // There is deliberately no host capable of answering a Query frame.
        let reply = driver.receive().await.unwrap();
        assert!(
            matches!(&reply, StepReply::StepDone { logs, .. } if logs == &expected),
            "{reply:?}"
        );
    }
    driver.exit.await.unwrap().unwrap();
}

#[tokio::test]
async fn timer_only_worker_reads_current_prices_without_a_quote_hook() {
    use nautilus_model::{
        data::QuoteTick,
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };
    use velo_strategy_step::StepBatch;

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("timer");
    velo_command::test_project::write_test_strategy_project(
        &path,
        r#"
export default {
  timer_ms: 250,
  conflate_quotes: true,
  on_timer(ctx) {
    ctx.log(ctx.query.quote().bid_price + "/" + ctx.book().bids[0][0]);
  }
};
"#,
    )
    .unwrap();
    let ready = spawn_strategy(&velo_command::test_project::bundle(&path).path, None, 8)
        .await
        .unwrap();
    assert!(ready.indicators.conflate_quotes);
    assert!(!ready.callbacks.quote && !ready.indicators.inputs.quote);
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let mut subscription = ready.callbacks;
    subscription.quote = true; // Form A keeps a quote stream for cache updates.
    let start = StepRequest::Start {
        market: Box::default(),
        session: Session::single(btc, subscription),
        bar_type: None,
        indicator_bars: BTreeMap::new(),
        bar_type_table: vec![],
        initial_params: BTreeMap::new(),
    };
    let batch = |price: &str, now_ms: u64| {
        let ts = (now_ms * 1_000_000).into();
        StepRequest::StepBatch(Box::new(StepBatch {
            quotes: vec![QuoteTick::new(
                btc,
                Price::from(price),
                Price::from("105.0"),
                Quantity::from("1.0"),
                Quantity::from("2.0"),
                ts,
                ts,
            )],
            timer_now_ms: Some(now_ms),
            ..Default::default()
        }))
    };
    let mut driver = ready.driver;
    for (request, expected) in [
        (start, vec![]),
        (batch("101.0", 250), vec!["101.0/101"]),
        (batch("102.0", 500), vec!["102.0/102"]),
        (StepRequest::Stop, vec![]),
        (StepRequest::FinishStop, vec![]),
    ] {
        driver.send(request, 1, 1).unwrap();
        let reply = driver.receive().await.unwrap();
        assert!(
            matches!(&reply, StepReply::StepDone { logs, .. } if logs == &expected),
            "{reply:?}"
        );
    }
    driver.exit.await.unwrap().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn wedged_and_heap_exhausted_workers_do_not_block_a_healthy_strategy() {
    use std::time::Duration;
    use tokio::time::timeout;
    let tmp = tempfile::tempdir().unwrap();
    let mut workers = Vec::new();
    for (name, body) in [
        ("healthy", "ctx.log('alive')"),
        (
            "wedged",
            "ctx.trade.market({side:'BUY',amount:'0.01'}); while(true) {}",
        ),
        (
            "heap",
            "const sink=[]; while(true){sink.push(new Array(262144).fill('retained'));}",
        ),
    ] {
        let path = tmp.path().join(name);
        velo_command::test_project::write_test_strategy_project(
            &path,
            format!("export default {{ on_start(ctx) {{ {body} }} }};"),
        )
        .unwrap();
        workers.push(
            spawn_strategy(&velo_command::test_project::bundle(&path).path, None, 8)
                .await
                .unwrap()
                .driver,
        );
    }
    for worker in workers.iter_mut().rev() {
        worker
            .send(
                StepRequest::Start {
                    market: Box::default(),
                    session: Session::all("BTC-USD-PERP.HYPERLIQUID".into()),
                    bar_type: None,
                    indicator_bars: BTreeMap::new(),
                    bar_type_table: vec![],
                    initial_params: BTreeMap::new(),
                },
                5,
                1,
            )
            .unwrap();
    }
    let mut healthy = workers.remove(0);
    let reply = timeout(Duration::from_secs(2), healthy.receive())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(reply,StepReply::StepDone{ref trades,ref logs} if trades.is_empty() && logs==&["alive"])
    );
    assert!(matches!(
        workers[0].exit.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    for (mut worker, reason) in workers.into_iter().zip(["time limit", "heap limit"]) {
        let reply = timeout(Duration::from_secs(8), worker.receive())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(reply,StepReply::Failed{ref message} if message.contains(reason)),
            "{reply:?}"
        );
        timeout(Duration::from_secs(2), &mut worker.exit)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    for request in [StepRequest::Stop, StepRequest::FinishStop] {
        healthy.send(request, 5, 2).unwrap();
        assert!(matches!(
            healthy.receive().await.unwrap(),
            StepReply::StepDone { .. }
        ));
    }
    timeout(Duration::from_secs(2), healthy.exit)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
#[tokio::test]
async fn indicator_aliases_are_validated_before_ready() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("aliases");
    let duplicate =
        r#"{ avg:{kind:"ema",input:"quote",period:2}, avg:{kind:"ema",input:"trade",period:3} }"#;
    let good = r#"{ avg:{kind:"ema",input:"quote",period:2} }"#;
    let cases = [
        (
            format!("const indicators={duplicate}; export default {{ indicators }};"),
            false,
        ),
        (
            format!("const defs={duplicate}; export default {{ indicators:defs }};"),
            false,
        ),
        (format!("export default {{indicators:{duplicate}}};"), false),
        (
            format!("const indicators={good}; export default {{ indicators }};"),
            true,
        ),
        (
            format!("const indicators={duplicate}; export default {{ indicators:{good} }};"),
            true,
        ),
        (
            format!(
                "const defs={duplicate} as const; const indicators=defs; export default {{ indicators }};"
            ),
            false,
        ),
        (
            format!("const defs={good}; export default {{ indicators: defs }};"),
            true,
        ),
        (
            format!(
                "const defs={duplicate}; function make() {{ const defs={good}; return {{indicators:defs}}; }} export default make();"
            ),
            true,
        ),
        (
            format!(r#"const names={{"":"fallback",trend:"up"}};const ui={{indicators:names}};
                export default {{indicators:{good},on_start(ctx){{ctx.log(ui.indicators[""]);}}}};"#),
            true,
        ),
        (
            format!(r#"const indicators={good};
                function label(){{ const indicators={{"":"none",x:"x"}};return {{indicators}}; }}
                export default {{indicators,on_start(ctx){{ctx.log(label().indicators[""]);}}}};"#),
            true,
        ),
        (
            format!("const indicators={good};function run(){{const indicators={duplicate};return {{indicators}};}} export default run();"),
            false,
        ),
        (
            format!("const defs={good};function run(){{const defs={duplicate};return {{indicators:defs}};}} export default run();"),
            false,
        ),
        (
            format!("const defs={duplicate};const build=()=>({{indicators:defs}});export default build();"),
            false,
        ),
        (
            format!("const strategy={{indicators:{duplicate}}};export {{strategy as default}};"),
            false,
        ),
        (
            format!(r#"import {{VeloStrategy as make}} from "@velo/strategy-sdk";
                const strategy = make({{indicators:{duplicate}}}); export default strategy;"#),
            false,
        ),
        (
            format!(r#"import * as sdk from "@velo/strategy-sdk";
                export default sdk.VeloStrategy({{indicators:{duplicate}}});"#),
            false,
        ),
        (
            r#"const indicators={"":{kind:"ema",input:"quote",period:2}};export default {indicators};"#.into(),
            false,
        ),
    ];
    for (i, (source, valid)) in cases.into_iter().enumerate() {
        velo_command::test_project::write_test_strategy_project(&path, source).unwrap();

        let ready =
            match velo_command::strategy_project::ProjectContext::resolve(tmp.path(), Some(&path))
                .unwrap()
                .prepare(false)
            {
                Ok(reference) => spawn_strategy(&reference.path, None, 8).await,
                Err(e) => Err(e),
            };
        if valid {
            let mut ready = ready.unwrap();
            assert!(
                ready.indicators.inputs.quote && !ready.indicators.inputs.trade,
                "{i}"
            );
            ready
                .driver
                .send(
                    StepRequest::Start {
                        market: Box::default(),
                        session: Session::all("BTC-USD-PERP.HYPERLIQUID".into()),
                        bar_type: None,
                        indicator_bars: BTreeMap::new(),
                        bar_type_table: vec![],
                        initial_params: BTreeMap::new(),
                    },
                    1,
                    0,
                )
                .unwrap();
            assert!(matches!(
                ready.driver.receive().await.unwrap(),
                StepReply::StepDone { .. }
            ));
        } else {
            assert!(
                ready
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("Duplicate or empty indicator alias"),
                "{i}"
            );
        }
    }
}
