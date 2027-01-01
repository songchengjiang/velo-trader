// SPDX-License-Identifier: LGPL-3.0-or-later
use std::{fs::File, path::Path, sync::Arc};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;
type FixtureLevel = (&'static str, &'static str, i32);
type FixtureRow<'a> = (i64, &'a [FixtureLevel], &'a [FixtureLevel]);
fn write_fixture(path: &Path, rows: &[FixtureRow<'_>]) {
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        16,
    )));
    let mut times = Vec::new();
    for &(time, bids, asks) in rows {
        times.push(time);
        for side in [bids, asks] {
            let sides = levels.values();
            let entries = sides.values();
            for &(px, sz, n) in side {
                entries
                    .field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(px);
                entries
                    .field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value(sz);
                entries
                    .field_builder::<Int32Builder>(2)
                    .unwrap()
                    .append_value(n);
                entries.append(true);
            }
            sides.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(times)) as _),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

use arrow_array::{BooleanArray, StringArray};
use nautilus_model::{
    data::{BarType, Data},
    enums::AggressorSide,
    identifiers::InstrumentId,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use velo_backtest::{
    data::{Catalog, Payload, RequiredSource, Source},
    replay::BacktestDataSource,
    replay::Dataset,
};
use velo_command::manifest::RunFile;
use velo_engine_core::bridge::BridgeSubscriptions;

fn write(path: &Path, b: RecordBatch) {
    let mut w = ArrowWriter::try_new(File::create(path).unwrap(), b.schema(), None).unwrap();
    w.write(&b).unwrap();
    w.close().unwrap();
}
fn trades(path: &Path, t: Vec<i64>, ids: Vec<&str>, sides: Vec<&str>) {
    let n = t.len();
    write(
        path,
        RecordBatch::try_from_iter([
            ("time", Arc::new(Int64Array::from(t)) as _),
            ("tid", Arc::new(StringArray::from(ids)) as _),
            ("px", Arc::new(StringArray::from(vec!["3000.1"; n])) as _),
            ("sz", Arc::new(StringArray::from(vec!["1"; n])) as _),
            ("side", Arc::new(StringArray::from(sides)) as _),
        ])
        .unwrap(),
    );
}
fn bar(path: &Path, closed: bool, end: i64, visible: i64) {
    let mut cols: Vec<(&str, arrow_array::ArrayRef)> = vec![
        ("t", Arc::new(Int64Array::from(vec![0]))),
        ("T", Arc::new(Int64Array::from(vec![end]))),
        ("ts_visible", Arc::new(Int64Array::from(vec![visible]))),
        ("closed", Arc::new(BooleanArray::from(vec![closed]))),
    ];
    for k in ["o", "h", "l", "c", "v"] {
        cols.push((k, Arc::new(StringArray::from(vec!["1"]))))
    }
    write(path, RecordBatch::try_from_iter(cols).unwrap())
}
fn hash(p: &Path) -> String {
    format!("{:x}", Sha256::digest(std::fs::read(p).unwrap()))
}
fn fixture(root: &Path) -> Value {
    let mut entries = vec![];
    for asset in ["BTC", "ETH"] {
        let mut shards = vec![];
        for (i, (from, to)) in [(1, 60000), (60000, 120000)].into_iter().enumerate() {
            for source in ["l2_book", "trades", "bars"] {
                let path = format!("{}.pq", entries.len() * 10 + shards.len());
                let p = root.join(&path);
                let mut s =
                    json!({"source":source,"time_unit":"ms","path":path,"from":from,"to":to});
                match source {
                    "l2_book" => {
                        write_fixture(&p, &[(60000, &[("3000", "1", 1)], &[("3001", "2", 2)])])
                    }
                    "trades" if i == 0 => {
                        trades(&p, vec![59999, 60000], vec!["001", "002"], vec!["B", "A"])
                    }
                    "trades" => trades(&p, vec![60000, 60001], vec!["002", "003"], vec!["A", "B"]),
                    _ => {
                        if i == 0 {
                            continue;
                        }
                        s["from"] = json!(1);
                        s["interval_ms"] = json!(60000);
                        bar(&p, true, 59999, 60001)
                    }
                }
                s["sha256"] = json!(hash(&p));
                shards.push(s);
            }
        }
        shards.reverse();
        entries.push(json!({"instrument_id":format!("{asset}-USD-PERP.HYPERLIQUID"),"aliases":[asset],"specs":[{"version":1,"from":0,"to":120000,"szDecimals":if asset=="BTC"{5}else{4}}],"shards":shards}))
    }
    json!({"version":1,"instruments":entries})
}
fn req(asset: &str, source: Source) -> RequiredSource {
    RequiredSource {
        instrument: asset.into(),
        source,
        interval_ms: (source == Source::Bars).then_some(60000),
        points_ms: vec![],
    }
}
fn load(root: &Path, v: &Value) -> Result<Catalog, velo_backtest::data::ReplayError> {
    let p = root.join("catalog.json");
    std::fs::write(&p, v.to_string()).unwrap();
    Catalog::load(&p)
}

fn run_for(symbols: &[&str], market_data: &[&str]) -> RunFile {
    serde_json::from_value(json!({
        "version": 1, "strategy": "signals", "data_dir": ".", "funding": "disabled",
        "symbols": symbols, "market_data": market_data
    }))
    .unwrap()
}

#[test]
fn bar_only_dataset_uses_exact_intervals_without_creating_quotes() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut doc = fixture(root);
    doc["instruments"].as_array_mut().unwrap().truncate(1);
    let btc = &mut doc["instruments"][0];
    btc["specs"][0]["to"] = json!(600_000);
    let shards = btc["shards"].as_array_mut().unwrap();
    shards.retain(|s| s["source"] == "bars");
    let path = root.join("five-minute.pq");
    bar(&path, true, 299_999, 300_004);
    shards.push(json!({
        "source":"bars", "interval_ms":300000, "time_unit":"ms", "from":1, "to":600000,
        "path":"five-minute.pq", "sha256":hash(&path)
    }));
    let cat = load(root, &doc).unwrap();
    let five = RequiredSource {
        interval_ms: Some(300_000),
        ..req("BTC", Source::Bars)
    };
    let selected = std::slice::from_ref(&five);
    let (from, to) = cat.common_bounds(selected).unwrap();
    assert_eq!((from, to), (1, 600_000));
    cat.validate_coverage(from, to, selected, true).unwrap();
    let mut stream = cat.open(from, to, selected).unwrap();
    let event = stream.next_event().unwrap().unwrap();
    assert_eq!((event.time_ms, event.visible_ms), (300_000, 300_004));
    let Payload::Bar(b) = event.payload else {
        panic!("expected only a bar")
    };
    assert_eq!(b.ts_init.as_u64(), 300_004_000_000);
    assert!(stream.next_event().unwrap().is_none());
    assert_eq!(
        cat.common_bounds(&[req("BTC", Source::Bars), five])
            .unwrap(),
        (1, 120_000)
    );
    let missing = RequiredSource {
        interval_ms: Some(900_000),
        ..req("BTC", Source::Bars)
    };
    let error = cat.common_bounds(&[missing]).unwrap_err().to_string();
    assert!(error.contains("BTC") && error.contains("900000"));
    assert!(cat.common_bounds(&[req("BTC", Source::L2Book)]).is_err());
    let btc = cat.resolve("BTC").unwrap();
    let auto = Dataset::load(root, None).unwrap();
    assert_eq!((auto.from, auto.to), (1, 120_000));
    assert_eq!(auto.market_data()[&btc], ["bar:1m", "bar:5m"]);
    let run = run_for(&["BTC"], &["bar:5m"]);
    let ds = Dataset::load_with_options(root, Some(&run), true).unwrap();
    assert_eq!((ds.from, ds.to, ds.source_count()), (1, 600_000, 1));
    assert_eq!(ds.market_data()[&btc], ["bar:5m"]);
    let bars = ds.bars(btc).unwrap();
    assert_eq!(bars.len(), 1);
    assert_eq!(bars["5m"], b.bar_type);
    let streams = ds.market_streams().unwrap().unwrap();
    let inputs = &streams[&btc];
    assert!(!inputs.l2 && !inputs.trades);
    assert_eq!(inputs.bars, [b.bar_type]);
    // A strategy can implement all callbacks even if only one input exists.
    let minute = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
    ds.check_inputs(&BridgeSubscriptions::single(
        btc,
        true,
        true,
        true,
        vec![b.bar_type, minute],
    ))
    .unwrap();
    let (warm, active) = ds.decode_all_batches(1).unwrap();
    assert!(warm.is_empty());
    assert_eq!(active.len(), 1);
    assert_eq!(
        (active[0].first_time_ms, active[0].last_time_ms),
        (300_004, 300_004)
    );
    assert!(active[0].quote_frames.is_empty());
    assert!(matches!(active[0].data.as_slice(), [Data::Bar(bar)] if *bar == b));
}

#[test]
fn selected_trades_skip_unselected_files_and_keep_visible_groups() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut doc = fixture(root);
    doc["instruments"][0]["shards"][4]["path"] = json!("missing-depth.pq");
    doc["instruments"][1]["shards"][0]["sha256"] = json!("0".repeat(64));
    let cat = load(root, &doc).unwrap();
    let mut run = run_for(&["BTC", "ETH"], &["trades"]);
    run.warmup_ms = 59_999;
    let ds = Dataset::load_with_options(root, Some(&run), true).unwrap();
    assert_eq!((ds.from, ds.to, ds.source_count()), (60_000, 120_000, 2));
    for id in [cat.resolve("BTC").unwrap(), cat.resolve("ETH").unwrap()] {
        assert!(ds.has_trades(id) && !ds.has_l2(id));
        assert!(ds.bars(id).unwrap().is_empty());
        assert_eq!(ds.market_data()[&id], ["trades"]);
    }
    let (warm, active) = ds.decode_all_batches(1).unwrap();
    assert_eq!(warm.len(), 1);
    assert_eq!(active.len(), 2);
    for (batch, time) in warm
        .iter()
        .chain(active.iter())
        .zip([59_999, 60_000, 60_001])
    {
        assert_eq!(
            (batch.first_time_ms, batch.last_time_ms, batch.frames),
            (time, time, 2)
        );
        assert!(batch.quote_frames.is_empty());
        assert!(matches!(
            batch.data.as_slice(),
            [Data::Trade(_), Data::Trade(_)]
        ));
    }

    run.queue_position = true;
    assert!(
        Dataset::load(root, Some(&run))
            .unwrap_err()
            .to_string()
            .contains("queue_position")
    );
    for selector in ["", "bar:5m", "bar:60s", "unknown"] {
        let bad = run_for(&["BTC"], &[selector]);
        let error = Dataset::load(root, Some(&bad)).unwrap_err().to_string();
        assert!(
            error.contains("selector") && error.contains(selector),
            "{error}"
        );
    }
    let duplicate = run_for(&["BTC"], &["trades", "trades"]);
    assert!(
        Dataset::load(root, Some(&duplicate))
            .unwrap_err()
            .to_string()
            .contains("duplicate")
    );
}

#[test]
fn automatic_selection_tracks_inputs_per_instrument_and_checks_dependencies() {
    use velo_command::strategy::StrategyIndicatorSubscriptions;
    use velo_engine_core::role_gate::RoleGate;
    use velo_strategy_step::RolePlan;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut doc = fixture(root);
    for (index, source) in ["trades", "bars"].into_iter().enumerate() {
        doc["instruments"][index]["shards"]
            .as_array_mut()
            .unwrap()
            .retain(|s| s["source"] == source);
    }
    let cat = load(root, &doc).unwrap();
    let btc = cat.resolve("BTC").unwrap();
    let eth = cat.resolve("ETH").unwrap();
    let ds = Dataset::load(root, None).unwrap();
    assert_eq!(ds.market_data()[&btc], ["trades"]);
    assert_eq!(ds.market_data()[&eth], ["bar:1m"]);
    let (_, active) = ds.decode_all_batches(1).unwrap();
    assert_eq!(active.len(), 3);
    assert!(active.iter().all(|b| b.quote_frames.is_empty()));
    assert!(
        matches!(active[2].data.as_slice(), [Data::Trade(t), Data::Bar(b)] if t.instrument_id == btc && b.bar_type.instrument_id() == eth)
    );

    let bindings = [("leader".to_owned(), btc), ("target".to_owned(), eth)].into();
    let mut decl = StrategyIndicatorSubscriptions {
        roles: serde_json::from_value(json!([
            {"name":"leader","permission":"observe","inputs":["quote","trade","bar:5m"]},
            {"name":"target","permission":"trade","inputs":["bar:1m","book_deltas"]}
        ]))
        .unwrap(),
        ..Default::default()
    };
    let check = |decl: &StrategyIndicatorSubscriptions| {
        let plan = RolePlan::compile(decl, &bindings).unwrap().unwrap();
        ds.check_inputs(
            &RoleGate::new(plan, ds.instruments.clone()).bridge_subscriptions(false, None),
        )
    };
    check(&decl).unwrap();
    decl.roles[1].depends_on = vec!["leader/trade".into()];
    check(&decl).unwrap();
    decl.roles[1].depends_on = vec!["leader/quote".into()];
    assert!(check(&decl).unwrap_err().to_string().contains("dependency"));
    decl.roles[1].depends_on.clear();
    decl.indicator_inputs =
        serde_json::from_value(json!({"ema":[{"role":"leader","input":"bar:5m"}]})).unwrap();
    assert!(check(&decl).unwrap_err().to_string().contains("indicator"));
}

#[test]
fn mixed_stream_bounds_are_canonical_and_explicit_coverage_stays_strict() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut doc = fixture(root);
    let btc = &mut doc["instruments"][0];
    btc["shards"][3]["from"] = json!(59_995); // first BTC trades shard
    doc["instruments"][1]["shards"][0]["to"] = json!(61_000); // ETH minute bars
    let cat = load(root, &doc).unwrap();
    let mut inputs = [
        req("BTC", Source::L2Book),
        req("BTC", Source::Trades),
        req("ETH", Source::Bars),
    ];
    assert_eq!(cat.common_bounds(&inputs[..1]).unwrap(), (1, 120_000));
    assert_eq!(cat.common_bounds(&inputs).unwrap(), (59_995, 61_000));
    inputs.reverse();
    assert_eq!(cat.common_bounds(&inputs).unwrap(), (59_995, 61_000));
    cat.validate_coverage(59_995, 61_000, &inputs, true)
        .unwrap();
    let error = cat
        .validate_coverage(1, 120_000, &inputs, false)
        .unwrap_err()
        .to_string();
    assert!(error.contains("ETH-USD-PERP.HYPERLIQUID Bars (60000 ms)"));
    assert!(error.contains("[61000, 120000)"));
    let error = cat
        .validate_coverage(1, 120_000, &inputs[1..], false)
        .unwrap_err()
        .to_string();
    assert!(error.contains("BTC-USD-PERP.HYPERLIQUID Trades"));
    assert!(error.contains("[1, 59995)"));
    let all = Dataset::load(root, None).unwrap();
    assert_eq!((all.from, all.to, all.source_count()), (59_995, 61_000, 6));
    let mut run = run_for(&["BTC", "ETH"], &["bar:1m", "trades"]);
    let ds = Dataset::load(root, Some(&run)).unwrap();
    assert_eq!((ds.from, ds.to, ds.source_count()), (59_995, 61_000, 4));
    assert!(
        ds.market_data()
            .values()
            .all(|v| v == &["trades", "bar:1m"])
    );
    run.from = Some(1);
    assert!(Dataset::load(root, Some(&run)).is_err());
    run.market_data = vec!["l2".into()];
    let only_depth = Dataset::load(root, Some(&run)).unwrap();
    assert_eq!((only_depth.from, only_depth.to), (1, 120_000));
    assert!(
        only_depth
            .bars(cat.resolve("BTC").unwrap())
            .unwrap()
            .is_empty()
    );
    assert!(cat.common_bounds(&[]).is_err());
    assert!(cat.common_bounds(&[req("ETH", Source::Funding)]).is_err());
    assert!(
        cat.common_bounds(&[
            req("BTC", Source::Trades),
            req("BTC-USD-PERP.HYPERLIQUID", Source::Trades),
        ])
        .is_err()
    );
    doc["instruments"][1]["shards"][0]["to"] = json!(59_995);
    let cat = load(root, &doc).unwrap();
    assert!(cat.common_bounds(&inputs).is_err());
}

#[test]
fn single_file_cancel_interrupts_an_open_arrow_batch_and_snapshot_hashing() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use velo_backtest::data::{DecodeControl, ReplayReader, ReplaySnapshot};

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("book.parquet");
    let levels = &[("3000", "1", 1)];
    let asks = &[("3001", "2", 2)];
    write_fixture(&path, &[(1, levels, asks), (2, levels, asks)]);
    let stop = Arc::new(AtomicBool::new(false));
    let control = DecodeControl::new(stop.clone(), 1024 * 1024);
    let snapshot = ReplaySnapshot::read_with_control(&path, &control)
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot.digest_with_control(&control).unwrap(),
        snapshot.digest()
    );
    let mut reader = ReplayReader::open(&path, 0, 3)
        .unwrap()
        .with_control(control.clone());
    assert!(reader.next_frame().unwrap().is_some());
    stop.store(true, Ordering::Release);
    assert!(matches!(reader.next_frame(), Err(error) if error.to_string().contains("cancelled")));
    assert!(snapshot.digest_with_control(&control).is_err());
    assert!(ReplaySnapshot::read_with_control(&path, &control).is_err());
}

#[test]
fn directory_decode_limits_preserve_timestamp_groups_and_cancel_pre_roll() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use velo_backtest::data::DecodeControl;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    load(root, &fixture(root)).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let denied = DecodeControl::new(stop.clone(), 1024 * 1024)
        .with_metadata_budget(|_| Err(std::io::Error::other("no space for metadata")));
    assert!(matches!(
        Dataset::load_controlled(root, None, true, denied),
        Err(error) if error.to_string().contains("no space for metadata")
    ));
    let load_data = |limit| {
        Dataset::load_controlled(root, None, true, DecodeControl::new(stop.clone(), limit)).unwrap()
    };
    let mut ds = load_data(1024 * 1024);
    // The fixture is valid from 1ms. Move just the trading boundary so 59,999ms
    // is pre-roll and all events at 60,000ms stay together despite chunk=1.
    ds.from = 60_000;
    let (warm, active) = ds.decode_all_batches(1).unwrap();
    assert_eq!(warm.len(), 1);
    assert_eq!(warm[0].frames, 2);
    assert_eq!(active.len(), 2);
    assert_eq!(active[0].frames, 6);
    assert_eq!(active[1].frames, 4);
    // Only paired book quotes are staged. Keep their source sequence across
    // shard boundaries, even when multiple instruments share a timestamp.
    let btc = ds.catalog().resolve("BTC").unwrap();
    let eth = ds.catalog().resolve("ETH").unwrap();
    assert!(warm[0].quote_frames.is_empty());
    assert_eq!(
        active[0].quote_frames,
        [(btc, 1), (btc, 2), (eth, 1), (eth, 2)]
    );
    assert!(active[1].quote_frames.is_empty());
    let tiny = load_data(1);
    assert!(
        tiny.decode_all_batches(1)
            .unwrap_err()
            .to_string()
            .contains("memory budget")
    );
    for cancel_after in [1, 2] {
        stop.store(false, Ordering::Release);
        let mut batches = 0;
        let result = ds.decode_with(1, |_| {
            batches += 1;
            stop.store(batches >= cancel_after, Ordering::Release);
            Ok(())
        });
        assert!(result.unwrap_err().to_string().contains("cancelled"));
        assert_eq!(batches, cancel_after);
    }
}

#[test]
fn alias_only_id_cannot_rebind_a_subscription_or_index_a_missing_market() {
    use nautilus_model::instruments::Instrument;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut doc = fixture(root);
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    doc["instruments"][0]["aliases"] = json!(["BTC", "XBT", eth]);
    assert!(load(root, &doc).is_err());
    doc["instruments"].as_array_mut().unwrap().pop();
    let catalog = load(root, &doc).unwrap();
    assert_eq!(catalog.resolve("XBT").unwrap(), btc);
    assert!(catalog.resolve(&eth.to_string()).is_err());
    let ds = Dataset::load(root, None).unwrap();
    assert_eq!(ds.resolve("XBT").unwrap().id(), btc);
    let mut sub = BridgeSubscriptions {
        instrument_id: eth,
        extra_instruments: vec![],
        quotes: true,
        trades: false,
        book_deltas: true,
        bar_types: vec![],
        mark_funding: false,
        timer_ms: None,
        role_gate: None,
    };
    assert!(ds.check_inputs(&sub).is_err());
    sub.trades = true;
    assert!(ds.check_inputs(&sub).is_err());
    assert!(ds.bars(eth).is_err());
    sub.instrument_id = btc;
    ds.check_inputs(&sub).unwrap();
}

#[test]
fn stable_merge_at_shard_boundary() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut v = fixture(root);
    let mut required: Vec<_> = ["ETH", "BTC"]
        .into_iter()
        .flat_map(|a| [Source::Bars, Source::Trades, Source::L2Book].map(|s| req(a, s)))
        .collect();
    let read = |v: &Value, r: &[RequiredSource]| {
        let cat = load(root, v).unwrap();
        let mut m = cat.open(1, 120000, r).unwrap();
        let mut out = vec![];
        while let Some(event) = m.next_event().unwrap() {
            let name = event.instrument_id.to_string();
            let asset = &name[..3];
            let label = match event.payload {
                Payload::L2(f) => {
                    assert_eq!(f.sequence, event.source_frame_seq);
                    assert_eq!(f.deltas.sequence, f.sequence);
                    assert_eq!(
                        f.quote.bid_price.precision,
                        if asset == "BTC" { 1 } else { 2 }
                    );
                    format!("L{}", f.sequence)
                }
                Payload::Quote(_) => panic!("no independent quote shard selected"),
                Payload::Trade(t) => {
                    assert_eq!(
                        t.aggressor_side,
                        if t.trade_id.as_str() == "002" {
                            AggressorSide::Sell
                        } else {
                            AggressorSide::Buy
                        }
                    );
                    t.trade_id.to_string()
                }
                Payload::Bar(b) => {
                    assert_eq!(b.ts_event.as_u64(), 60_000_000_000);
                    assert_eq!(event.visible_ms, 60001);
                    "bar".into()
                }
            };
            out.push(format!("{asset}-{label}"))
        }
        out
    };
    let expected = [
        "BTC-001", "ETH-001", "BTC-L1", "BTC-L2", "ETH-L1", "ETH-L2", "BTC-002", "ETH-002",
        "BTC-003", "ETH-003", "BTC-bar", "ETH-bar",
    ];
    assert_eq!(read(&v, &required), expected);
    required.reverse();
    v["instruments"].as_array_mut().unwrap().reverse();
    assert_eq!(read(&v, &required), expected);
}
#[test]
fn fail_closed_required_only() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let v = fixture(root);
    let check_with = |v: &Value, s, verify_hash: bool| {
        load(root, v)
            .and_then(|c| c.open_with_options(1, 120000, &[req("BTC", s)], verify_hash))
            .and_then(|mut stream| {
                while stream.next_event()?.is_some() {}
                Ok(())
            })
            .is_ok()
    };
    let check = |v: &Value, s| check_with(v, s, false);
    for (k, val) in [
        ("from", json!(2)),
        ("to", json!(59999)),
        ("to", json!(60001)),
        ("path", json!("missing")),
        ("path", json!("../a")),
        ("time_unit", json!("us")),
    ] {
        let mut x = v.clone();
        x["instruments"][0]["shards"][4][k] = val;
        assert!(!check(&x, Source::L2Book), "{k}");
    }
    // SHA-256 verification is opt-in (default fast path skips disk hashing, --verify-hash enforces it).
    {
        let mut x = v.clone();
        x["instruments"][0]["shards"][4]["sha256"] = json!("0".repeat(64));
        assert!(
            check_with(&x, Source::L2Book, false),
            "default skips sha256"
        );
        assert!(
            !check_with(&x, Source::L2Book, true),
            "--verify-hash rejects bad sha256"
        );
    }
    let mut x = v.clone();
    x["instruments"][0]["aliases"] = json!(["ETH"]);
    assert!(load(root, &x).is_err());
    let mut x = v.clone();
    x["instruments"][0]["specs"][0]["to"] = json!(59999);
    assert!(!check(&x, Source::L2Book));
    let mut x = v.clone();
    x["instruments"][0]["shards"][0]["interval_ms"] = json!(2592000000_i64);
    assert!(load(root, &x).is_err());
    let mut x = v.clone();
    for (closed, end, visible) in [
        (false, 59999, 60000),
        (true, 60000, 60001),
        (true, 59999, 59999),
    ] {
        let s = &mut x["instruments"][0]["shards"][0];
        let p = root.join(s["path"].as_str().unwrap());
        bar(&p, closed, end, visible);
        s["sha256"] = json!(hash(&p));
        assert!(!check(&x, Source::Bars));
    }
    let s = &mut x["instruments"][0]["shards"][1];
    let p = root.join(s["path"].as_str().unwrap());
    trades(&p, vec![60000], vec!["002"], vec!["B"]);
    s["sha256"] = json!(hash(&p));
    assert!(!check(&x, Source::Trades));
    trades(&p, vec![], vec![], vec![]);
    x["instruments"][0]["shards"][1]["sha256"] = json!(hash(&p));
    std::fs::remove_file(root.join("0.pq")).unwrap();
    assert!(check(&x, Source::Trades));
    assert!(!check(&x, Source::L2Book));
    let mut r = req("BTC", Source::Trades);
    r.points_ms.push(70000);
    assert!(
        load(root, &x)
            .unwrap()
            .open(1, 120000, &[r])
            .and_then(|mut s| {
                while s.next_event()?.is_some() {}
                Ok(())
            })
            .is_err()
    );
}

#[test]
fn boundary_uses_new_spec_and_checks_tail_times() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut v = fixture(root);
    let required = [req("BTC", Source::L2Book)];
    v["instruments"][0]["specs"] = json!([
        {"version":2,"from":60000,"to":120000,"szDecimals":4},
        {"version":1,"from":0,"to":60000,"szDecimals":5}
    ]);
    let p = root.join("0.pq");
    write_fixture(
        &p,
        &[
            (59999, &[("3000", "0.00001", 1)], &[("3001", "1", 1)]),
            (60000, &[("300.01", "0.0001", 1)], &[("300.02", "1", 1)]),
        ],
    );
    v["instruments"][0]["shards"][4]["sha256"] = json!(hash(&p));
    let mut stream = load(root, &v)
        .unwrap()
        .open(59999, 60001, &required)
        .unwrap();
    for (seq, sz) in [(1, 5), (2, 4), (3, 4)] {
        let event = stream.next_event().unwrap().unwrap();
        let Payload::L2(pair) = event.payload else {
            panic!()
        };
        assert_eq!(pair.quote.bid_size.precision, sz);
        assert_eq!(pair.deltas.sequence, seq);
    }
    assert!(stream.next_event().unwrap().is_none());
    let mut stream = load(root, &v)
        .unwrap()
        .open(60000, 60001, &required)
        .unwrap();
    assert_eq!(stream.next_event().unwrap().unwrap().source_frame_seq, 1);
    assert_eq!(stream.next_event().unwrap().unwrap().source_frame_seq, 2);
    assert!(stream.next_event().unwrap().is_none());
    v["instruments"][0]["specs"][0]["szDecimals"] = json!(5);
    assert!(
        load(root, &v)
            .unwrap()
            .open(59999, 60001, &required)
            .and_then(|mut s| {
                while s.next_event()?.is_some() {}
                Ok(())
            })
            .is_err()
    );

    let p = root.join("1.pq");
    for times in [vec![2, 4, 3], vec![2, 4, 60001]] {
        trades(&p, times, vec!["x", "y", "z"], vec!["A", "A", "B"]);
        v["instruments"][0]["shards"][3]["sha256"] = json!(hash(&p));
        assert!(
            load(root, &v)
                .unwrap()
                .open(1, 3, &[req("BTC", Source::Trades)])
                .and_then(|mut s| {
                    while s.next_event()?.is_some() {}
                    Ok(())
                })
                .is_err()
        );
    }
}

#[test]
fn bar_requires_every_close_and_is_never_emitted_early() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut v = fixture(root);
    let mut bars = req("BTC", Source::Bars);
    let cat = load(root, &v).unwrap();
    assert!(
        cat.open(1, 60001, &[bars.clone()])
            .unwrap()
            .next_event()
            .unwrap()
            .is_none()
    );
    bars.points_ms.push(60000);
    assert!(
        cat.open(1, 60001, &[bars.clone()])
            .and_then(|mut s| {
                while s.next_event()?.is_some() {}
                Ok(())
            })
            .is_err()
    );
    assert!(
        cat.open(1, 60002, &[bars.clone()])
            .and_then(|mut s| {
                while s.next_event()?.is_some() {}
                Ok(())
            })
            .is_ok()
    );
    v["instruments"][0]["shards"][0]["to"] = json!(120001);
    v["instruments"][0]["specs"][0]["to"] = json!(120001);
    assert!(
        load(root, &v)
            .unwrap()
            .open(1, 120001, &[bars])
            .and_then(|mut s| {
                while s.next_event()?.is_some() {}
                Ok(())
            })
            .is_err()
    );
}

#[test]
fn direct_and_catalog_l2_apply_the_same_perpetual_rules() {
    use velo_backtest::data::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder, ReplayReader};
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut v = fixture(root);
    let path = root.join("0.pq");
    let decoder =
        HyperliquidL2ParquetDecoder::perpetual("BTC-USD-PERP.HYPERLIQUID".into(), 5).unwrap();
    for (bid, ok) in [("10000.1", false), ("9999.9", true), ("123456", true)] {
        write_fixture(&path, &[(59999, &[(bid, "1", 1)], &[("123457", "1", 1)])]);
        let frame = ReplayReader::open(&path, 1, 120000)
            .unwrap()
            .next_frame()
            .unwrap()
            .unwrap();
        assert_eq!(decoder.decode_frame(&frame).is_ok(), ok);
        v["instruments"][0]["shards"][4]["sha256"] = json!(hash(&path));
        assert_eq!(
            load(root, &v)
                .unwrap()
                .open(1, 120000, &[req("BTC", Source::L2Book)])
                .and_then(|mut s| {
                    while s.next_event()?.is_some() {}
                    Ok(())
                })
                .is_ok(),
            ok
        );
    }
}

#[test]
fn adjacent_visibility_windows_retain_delayed_bar_from_a_previous_close_shard() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut v = fixture(root);
    for split in [false, true] {
        if split {
            let old = &mut v["instruments"][0]["shards"][0];
            old["to"] = json!(60001);
            let path = root.join("second.pq");
            // A future close in the next shard proves the previous row is
            // still published when reading only the second visibility window.
            let mut cols: Vec<(&str, arrow_array::ArrayRef)> = vec![
                ("t", Arc::new(Int64Array::from(vec![60000]))),
                ("T", Arc::new(Int64Array::from(vec![119999]))),
                ("ts_visible", Arc::new(Int64Array::from(vec![120000]))),
                ("closed", Arc::new(BooleanArray::from(vec![true]))),
            ];
            for k in ["o", "h", "l", "c", "v"] {
                cols.push((k, Arc::new(StringArray::from(vec!["2"]))));
            }
            write(&path, RecordBatch::try_from_iter(cols).unwrap());
            v["instruments"][0]["shards"]
                .as_array_mut()
                .unwrap()
                .push(json!({
                    "source":"bars","interval_ms":60000,"time_unit":"ms","from":60001,"to":120001,
                    "path":"second.pq","sha256":hash(&path)
                }));
            v["instruments"][0]["specs"][0]["to"] = json!(120001);
        }
        let catalog = load(root, &v).unwrap();
        let read = |from, to| {
            let mut stream = catalog.open(from, to, &[req("BTC", Source::Bars)]).unwrap();
            let mut result = Vec::new();
            while let Some(e) = stream.next_event().unwrap() {
                result.push((e.time_ms, e.visible_ms));
            }
            result
        };
        let whole = read(1, 120000);
        assert_eq!(whole, [(60000, 60001)]);
        let mut windows = read(1, 60001);
        assert!(windows.is_empty());
        windows.extend(read(60001, 120000));
        assert_eq!(windows, whole);
        if split {
            assert_eq!(read(60001, 120001), [(60000, 60001), (120000, 120000)]);
        }
    }
}
