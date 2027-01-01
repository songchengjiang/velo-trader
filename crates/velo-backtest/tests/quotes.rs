// SPDX-License-Identifier: LGPL-3.0-or-later
use std::{fs, path::Path, sync::Arc};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use velo_backtest::data::{Catalog, Payload, RequiredSource, Source};

fn quotes(times: &[i64], bids: &[&str]) -> Vec<(&'static str, ArrayRef)> {
    let n = times.len();
    // Deliberately keep physical order different from the decoder's field order.
    vec![
        ("ask_sz", Arc::new(StringArray::from(vec!["2"; n]))),
        ("bid_sz", Arc::new(StringArray::from(vec!["0.00001"; n]))),
        ("ask_px", Arc::new(StringArray::from(vec!["3001.1"; n]))),
        ("bid_px", Arc::new(StringArray::from(bids.to_vec()))),
        ("time", Arc::new(Int64Array::from(times.to_vec()))),
    ]
}

fn shard(dir: &Path, source: &str, from: i64, to: i64, columns: Vec<(&str, ArrayRef)>) -> Value {
    let name = format!("{source}-{from}.parquet");
    let path = dir.join(&name);
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let mut out =
        ArrowWriter::try_new(fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    out.write(&batch).unwrap();
    out.close().unwrap();
    let hash = format!("{:x}", Sha256::digest(fs::read(path).unwrap()));
    json!({"source":source,"from":from,"to":to,"time_unit":"ms","path":name,"sha256":hash})
}

fn catalog(dir: &Path, shards: &[Value]) -> Catalog {
    let path = dir.join("catalog.json");
    let doc = json!({"version":1,"instruments":[{
        "instrument_id":"BTC-USD-PERP.HYPERLIQUID","aliases":["BTC"],
        "specs":[{"version":1,"from":0,"to":100,"szDecimals":5}],
        "shards":shards
    }]});
    fs::write(&path, doc.to_string()).unwrap();
    Catalog::load(&path).unwrap()
}

fn req(source: Source) -> RequiredSource {
    RequiredSource {
        instrument: "BTC".into(),
        source,
        interval_ms: None,
        points_ms: vec![],
    }
}

#[test]
fn standalone_quotes_keep_both_sides_and_half_open_window() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let file = shard(
        root,
        "quotes",
        1,
        10,
        quotes(&[1, 2, 3], &["2999", "3000.4", "3001"]),
    );
    let cat = catalog(root, &[file]);
    let required = [req(Source::Quotes)];
    assert_eq!(cat.common_bounds(&required).unwrap(), (1, 10));
    let mut stream = cat.open_with_options(2, 3, &required, true).unwrap();
    let event = stream.next_event().unwrap().unwrap();
    assert_eq!(
        (event.time_ms, event.visible_ms, event.source_frame_seq),
        (2, 2, 1)
    );
    let Payload::Quote(q) = event.payload else {
        panic!("expected standalone quote")
    };
    assert_eq!(q.instrument_id, cat.resolve("BTC").unwrap());
    assert_eq!(q.ts_event.as_u64(), 2_000_000);
    assert_eq!(q.ts_init, q.ts_event);
    assert_eq!(q.bid_price.to_string(), "3000.4");
    assert_eq!(q.ask_price.to_string(), "3001.1");
    assert_eq!(q.bid_size.to_string(), "0.00001");
    assert_eq!(q.ask_size.as_decimal(), Decimal::from(2));
    assert!(stream.next_event().unwrap().is_none());
}

#[test]
fn equal_time_quotes_keep_shard_order_before_trades() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let first = shard(root, "quotes", 1, 5, quotes(&[5], &["2999"]));
    let second = shard(root, "quotes", 5, 10, quotes(&[5, 5], &["3000", "3001"]));
    let trades = shard(
        root,
        "trades",
        1,
        10,
        vec![
            ("time", Arc::new(Int64Array::from(vec![5]))),
            ("tid", Arc::new(StringArray::from(vec!["1"]))),
            ("px", Arc::new(StringArray::from(vec!["3001"]))),
            ("sz", Arc::new(StringArray::from(vec!["1"]))),
            ("side", Arc::new(StringArray::from(vec!["B"]))),
        ],
    );
    let cat = catalog(root, &[second, trades, first]);
    let mut required = [req(Source::Trades), req(Source::Quotes)];
    for _ in 0..2 {
        let mut stream = cat.open(5, 6, &required).unwrap();
        for n in 0..3_u64 {
            let event = stream.next_event().unwrap().unwrap();
            let Payload::Quote(q) = event.payload else {
                panic!("expected standalone quote")
            };
            assert_eq!(event.source_frame_seq, n + 1);
            assert_eq!(q.bid_price.as_decimal(), Decimal::from(2999 + n));
        }
        assert!(matches!(
            stream.next_event().unwrap().unwrap().payload,
            Payload::Trade(_)
        ));
        assert!(stream.next_event().unwrap().is_none());
        required.reverse();
    }
}

#[test]
fn malformed_quotes_are_rejected_before_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let check = |cols| {
        let cat = catalog(root, &[shard(root, "quotes", 1, 10, cols)]);
        assert!(cat.open(1, 10, &[req(Source::Quotes)]).is_err());
    };
    for (column, value) in [
        ("bid_px", Some("3002")),    // crossed
        ("ask_px", Some("3001.11")), // off grid
        ("ask_sz", Some("0")),
        ("bid_sz", Some("0.000001")),
        ("bid_px", Some("1e-5")),
        ("ask_sz", None),
    ] {
        let mut cols = quotes(&[2], &["3000"]);
        cols.iter_mut().find(|c| c.0 == column).unwrap().1 =
            Arc::new(StringArray::from(vec![value]));
        check(cols);
    }
    let mut missing = quotes(&[2], &["3000"]);
    missing.remove(0);
    check(missing);
    let mut bad_type = quotes(&[2], &["3000"]);
    bad_type[1].1 = Arc::new(Int64Array::from(vec![1]));
    check(bad_type);
}
