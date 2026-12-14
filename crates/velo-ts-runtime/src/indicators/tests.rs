use nautilus_model::{
    data::{BookOrder, OrderBookDelta},
    enums::{AggressorSide, OrderSide},
    identifiers::TradeId,
    types::{Price, Quantity},
};

use super::*;

fn btc() -> InstrumentId {
    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
}

fn bars(period: u32) -> BarType {
    format!("{}-{period}-MINUTE-LAST-EXTERNAL", btc())
        .parse()
        .unwrap()
}

fn bar(bar_type: BarType, mid: f64, timestamp: u64) -> Bar {
    Bar::new(
        bar_type,
        Price::new(mid - 1.0, 0),
        Price::new(mid + 2.0, 0),
        Price::new(mid - 2.0, 0),
        Price::new(mid, 0),
        Quantity::new(50.0 + (timestamp % 4) as f64, 0),
        timestamp.into(),
        timestamp.into(),
    )
}

fn quote(mid: f64) -> QuoteTick {
    QuoteTick::new(
        btc(),
        Price::new(mid - 1.0, 0),
        Price::new(mid + 1.0, 0),
        Quantity::from("1"),
        Quantity::from("1"),
        1.into(),
        1.into(),
    )
}

fn order_delta(side: OrderSide, change: BookAction, size: &str) -> OrderBookDelta {
    let (price, id) = if side == OrderSide::Buy {
        ("99", 1)
    } else {
        ("101", 2)
    };
    OrderBookDelta::new(
        btc(),
        change,
        BookOrder::new(side, Price::from(price), Quantity::from(size), id),
        RecordFlag::F_LAST as u8,
        1,
        1.into(),
        1.into(),
    )
}

fn initial_book() -> OrderBookDeltas {
    OrderBookDeltas::new(
        btc(),
        vec![
            OrderBookDelta::clear(btc(), 1, 1.into(), 1.into()),
            order_delta(OrderSide::Buy, BookAction::Add, "2"),
            order_delta(OrderSide::Sell, BookAction::Add, "8"),
        ],
    )
}

#[test]
fn all_native_catalogue_entries_produce_outputs_after_warmup() {
    let cases = [
        (
            json!({"kind":"ama","periodEfficiencyRatio":3,"periodFast":2,"periodSlow":5}),
            "value",
        ),
        (json!({"kind":"dema","period":3}), "value"),
        (json!({"kind":"ema","period":3}), "value"),
        (json!({"kind":"hma","period":3}), "value"),
        (json!({"kind":"lr","period":3}), "slope"),
        (json!({"kind":"rma","period":3}), "value"),
        (json!({"kind":"sma","period":3}), "value"),
        (json!({"kind":"vidya","period":3,"cmoPeriod":2}), "cmo_pct"),
        (json!({"kind":"vwap"}), "value"),
        (json!({"kind":"wma","period":3,"weights":[1,2,3]}), "value"),
        (json!({"kind":"zscore","period":3}), "std"),
        (json!({"kind":"imbalance","input":"book_deltas"}), "value"),
        (
            json!({"kind":"amat","fastPeriod":2,"slowPeriod":4,"signalPeriod":2}),
            "short_run",
        ),
        (json!({"kind":"aroon","period":3}), "aroon_down"),
        (json!({"kind":"bb","period":3,"k":2}), "upper"),
        (json!({"kind":"bias","period":3}), "value"),
        (json!({"kind":"cci","period":3,"scalar":0.015}), "value"),
        (json!({"kind":"cmo","period":3}), "value"),
        (json!({"kind":"dm","period":3}), "pos"),
        (
            json!({"kind":"ichimoku","tenkanPeriod":2,"kijunPeriod":3,"senkouPeriod":5,"displacement":2}),
            "tenkan_sen",
        ),
        (json!({"kind":"kvo","fastPeriod":2,"slowPeriod":4}), "value"),
        (
            json!({"kind":"macd","fastPeriod":2,"slowPeriod":4,"signalPeriod":2}),
            "histogram",
        ),
        (json!({"kind":"obv"}), "value"),
        (json!({"kind":"pressure","period":3}), "value_cumulative"),
        (json!({"kind":"psl","period":3}), "value"),
        (json!({"kind":"roc","period":3,"mode":"RATIO"}), "value"),
        (json!({"kind":"rsi","period":3}), "value"),
        (
            json!({"kind":"stochastics","periodK":3,"periodD":2,"dMethod":"MOVING_AVERAGE"}),
            "value_k",
        ),
        (json!({"kind":"swings","period":3}), "direction"),
        (json!({"kind":"vhf","period":3}), "value"),
        (json!({"kind":"efficiency_ratio","period":3}), "value"),
        (
            json!({"kind":"spread_analyzer","input":"quote","capacity":3}),
            "average",
        ),
        (json!({"kind":"atr","period":3}), "value"),
        (json!({"kind":"dc","period":3}), "middle"),
        (
            json!({"kind":"fuzzy","period":3,"threshold1":0.5,"threshold2":1,"threshold3":2,"threshold4":3}),
            "vector",
        ),
        (json!({"kind":"kc","period":3,"kMultiplier":2}), "upper"),
        (json!({"kind":"kp","period":3,"kMultiplier":2}), "value"),
        (json!({"kind":"rvi","period":3}), "value"),
        (
            json!({"kind":"vpin","input":"trade","bucketVolume":2,"window":2}),
            "value",
        ),
        (json!({"kind":"vr","period":3}), "value"),
    ];
    let mut indicators = IndicatorRegistry::default();
    let minute = bars(1);
    let expected: Vec<_> = cases
        .into_iter()
        .map(|(mut config, field)| {
            let bar_type = if config.get("input").is_some() {
                None
            } else {
                config["input"] = json!("bar");
                Some(minute)
            };
            let kind = config["kind"].as_str().unwrap().to_owned();
            let id = indicators
                .add(config, btc(), bar_type)
                .unwrap_or_else(|error| {
                    panic!("{kind}: {error}");
                });
            assert!(indicators.get(id).unwrap().is_none(), "{kind}");
            (kind, id, field)
        })
        .collect();
    assert_eq!(expected.len(), 40);

    indicators
        .update(Input::BookDeltas(&initial_book()))
        .unwrap();
    for timestamp in 1_u64..=64 {
        let mid = 100.0 + [0.0, 3.0, 4.0, 2.0, 1.0][timestamp as usize % 5];
        indicators.update(Input::Quote(&quote(mid))).unwrap();
        indicators
            .update(Input::Trade(&TradeTick::new(
                btc(),
                Price::new(mid, 0),
                Quantity::from("2"),
                if timestamp % 2 == 0 {
                    AggressorSide::Buy
                } else {
                    AggressorSide::Sell
                },
                TradeId::new(timestamp.to_string()),
                timestamp.into(),
                timestamp.into(),
            )))
            .unwrap();
        indicators
            .update(Input::Bar(&bar(minute, mid, timestamp * 60_000_000_000)))
            .unwrap();
    }
    for (kind, id, field) in expected {
        let output = indicators
            .get(id)
            .unwrap_or_else(|error| {
                panic!("{kind}: {error}");
            })
            .unwrap_or_else(|| panic!("{kind} did not initialize"));
        assert_eq!(output["has_inputs"], true, "{kind}");
        assert_eq!(output["initialized"], true, "{kind}");
        assert!(output.get(field).is_some(), "{kind}: {output}");
    }
}

#[test]
fn indicator_inputs_are_explicit_and_isolated_by_bar_type() {
    let mut indicators = IndicatorRegistry::default();
    let minute = bars(1);
    let five_minute = bars(5);
    let bar_id = indicators
        .add(
            json!({"kind":"ema","input":"bar","period":2}),
            btc(),
            Some(minute),
        )
        .unwrap();
    let quote_id = indicators
        .add(
            json!({"kind":"ema","input":"quote","period":2}),
            btc(),
            None,
        )
        .unwrap();
    let book_id = indicators
        .add(
            json!({"kind":"imbalance","input":"book_deltas"}),
            btc(),
            None,
        )
        .unwrap();

    indicators
        .update(Input::Bar(&bar(minute, 100.0, 1)))
        .unwrap();
    indicators
        .update(Input::Bar(&bar(five_minute, 900.0, 2)))
        .unwrap();
    assert!(indicators.get(bar_id).unwrap().is_none());
    indicators
        .update(Input::Bar(&bar(minute, 102.0, 60_000_000_001)))
        .unwrap();
    assert_eq!(indicators.get(bar_id).unwrap().unwrap()["value"], 101.0);
    assert!(indicators.get(quote_id).unwrap().is_none());
    indicators.update(Input::Quote(&quote(98.0))).unwrap();
    indicators.update(Input::Quote(&quote(102.0))).unwrap();
    assert_eq!(indicators.get(quote_id).unwrap().unwrap()["value"], 100.0);

    let updates = OrderBookDeltas::new(
        btc(),
        vec![order_delta(OrderSide::Buy, BookAction::Update, "4")],
    );
    indicators.update(Input::BookDeltas(&updates)).unwrap();
    assert!(indicators.get(book_id).unwrap().is_none());
    indicators
        .update(Input::BookDeltas(&initial_book()))
        .unwrap();
    assert_eq!(indicators.get(book_id).unwrap().unwrap()["value"], 0.25);
    indicators.update(Input::BookDeltas(&updates)).unwrap();
    assert_eq!(indicators.get(book_id).unwrap().unwrap()["value"], 0.5);
    indicators.invalidate(btc(), InputGap::BookDeltas);
    indicators.update(Input::BookDeltas(&updates)).unwrap();
    assert!(indicators.get(book_id).unwrap().is_none());
    assert_eq!(indicators.get(quote_id).unwrap().unwrap()["value"], 100.0);
    indicators
        .update(Input::BookDeltas(&initial_book()))
        .unwrap();
    assert_eq!(indicators.get(book_id).unwrap().unwrap()["value"], 0.25);
    indicators.invalidate(btc(), InputGap::Quote);
    assert!(indicators.get(quote_id).unwrap().is_none());
    assert_eq!(indicators.get(bar_id).unwrap().unwrap()["value"], 101.0);
}

#[test]
fn invalid_declarations_do_not_use_slots_or_panic() {
    let mut indicators = IndicatorRegistry::default();
    let minute = bars(1);
    for (config, bar_type) in [
        (json!({"kind":"atr","input":"quote","period":3}), None),
        (json!({"kind":"ema","input":"bar","period":3}), None),
        (
            json!({"kind":"ema","input":"quote","period":3,"priceType":"LAST"}),
            None,
        ),
        (
            json!({"kind":"ema","input":"quote","period":MAX_WINDOW+1}),
            None,
        ),
        (
            json!({"kind":"ema","input":"bar","period":3.5}),
            Some(minute),
        ),
        (
            json!({"kind":"ema","input":"bar","period":3,"unknown":true}),
            Some(minute),
        ),
        (json!({"kind":"lr","input":"bar","period":1}), Some(minute)),
    ] {
        assert!(indicators.add(config, btc(), bar_type).is_err());
    }
    for index in 0..MAX_INDICATORS as u32 {
        let config = json!({"kind":"ema","input":"quote","period":1});
        assert_eq!(indicators.add(config, btc(), None).unwrap(), index);
    }
    assert!(
        indicators
            .add(json!({"kind":"vwap","input":"bar"}), btc(), Some(minute))
            .is_err()
    );
    assert!(indicators.get(MAX_INDICATORS as u32).is_err());
}

#[test]
fn book_holes_inside_and_between_batches_block_only_that_book_until_snapshot() {
    let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let mut indicators = IndicatorRegistry::default();
    let [left, right] = [btc(), eth].map(|id| {
        indicators
            .add(json!({"kind":"imbalance","input":"book_deltas"}), id, None)
            .unwrap()
    });
    let snapshot = |id, seq| {
        let mut levels = initial_book().deltas;
        for delta in &mut levels {
            delta.instrument_id = id;
            delta.sequence = seq;
        }
        OrderBookDeltas::new(id, levels)
    };
    let updates = |sequences: &[u64]| {
        OrderBookDeltas::new(
            btc(),
            sequences
                .iter()
                .map(|seq| {
                    let mut d = order_delta(OrderSide::Buy, BookAction::Update, "4");
                    d.sequence = *seq;
                    d
                })
                .collect(),
        )
    };
    let check = |registry: &IndicatorRegistry, index, count| {
        let output = registry.get(index).unwrap().unwrap();
        assert_eq!(output["count"], count);
        assert_eq!(output["initialized"], true);
    };
    let first_increment = updates(&[9]);
    let input = Input::BookDeltas(&first_increment);
    assert!(indicators.waiting_for_snapshot(input));
    indicators.update(input).unwrap();
    assert!(indicators.get(left).unwrap().is_none());
    for id in [btc(), eth] {
        indicators
            .update(Input::BookDeltas(&snapshot(id, 10)))
            .unwrap();
    }
    check(&indicators, left, 1);
    let hole = updates(&[11, 13]);
    assert_eq!(
        indicators.discontinuity(Input::BookDeltas(&hole)),
        Some((btc(), InputGap::BookDeltas))
    );
    for bad in [hole, updates(&[15])] {
        let input = Input::BookDeltas(&bad);
        indicators.update(input).unwrap();
        assert!(indicators.waiting_for_snapshot(input));
        assert!(indicators.get(left).unwrap().is_none());
        assert!(
            !indicators.slots[left as usize]
                .indicator
                .native()
                .initialized()
        );
        check(&indicators, right, 1);
    }
    indicators
        .update(Input::BookDeltas(&snapshot(btc(), 20)))
        .unwrap();
    check(&indicators, left, 1);
    indicators
        .update(Input::BookDeltas(&updates(&[21, 21, 22])))
        .unwrap();
    check(&indicators, left, 2);
    indicators
        .update(Input::BookDeltas(&updates(&[24])))
        .unwrap();
    assert!(indicators.get(left).unwrap().is_none());
    check(&indicators, right, 1);
}
