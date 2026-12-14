use std::{fs::File, path::Path, sync::Arc};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;
type FixtureLevel = (&'static str, &'static str, i32);
type FixtureRow = (i64, &'static [FixtureLevel], &'static [FixtureLevel]);
fn write_fixture(path: &Path, rows: &[FixtureRow]) {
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
use nautilus_model::enums::AggressorSide;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use velo_replay::{Catalog, Payload, RequiredSource, Source};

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
fn load(root: &Path, v: &Value) -> Result<Catalog, velo_replay::ReplayError> {
    let p = root.join("catalog.json");
    std::fs::write(&p, v.to_string()).unwrap();
    Catalog::load(&p)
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
    let check = |v: &Value, s| {
        load(root, v)
            .and_then(|c| c.open(1, 120000, &[req("BTC", s)]))
            .is_ok()
    };
    for (k, val) in [
        ("from", json!(2)),
        ("to", json!(59999)),
        ("to", json!(60001)),
        ("sha256", json!("0".repeat(64))),
        ("path", json!("missing")),
        ("path", json!("../a")),
        ("time_unit", json!("us")),
    ] {
        let mut x = v.clone();
        x["instruments"][0]["shards"][4][k] = val;
        assert!(!check(&x, Source::L2Book), "{k}");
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
    assert!(load(root, &x).unwrap().open(1, 120000, &[r]).is_err());
}
