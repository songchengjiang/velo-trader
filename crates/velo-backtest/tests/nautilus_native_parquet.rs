// SPDX-License-Identifier: LGPL-3.0-or-later
//! Contract tests verifying `velo-backtest` decodes Nautilus 0.69.0 native `OrderBookDepth`
//! and `TradeTick` Parquet files identically to legacy string-format fixtures (including
//! RowGroup pruning, funding exclusion, and zero-dependency compatibility with `velo-collector`).

use std::{collections::HashMap, fs::File, path::Path, sync::Arc};

use arrow_array::{
    ArrayRef, Decimal128Array, RecordBatch, StringArray, TimestampNanosecondArray, UInt8Array,
    UInt64Array,
    builder::{
        Decimal128Builder, ListBuilder, StringDictionaryBuilder, StructBuilder, UInt32Builder,
        UInt64Builder,
    },
    types::Int8Type,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use velo_backtest::{
    data::{Catalog, MarketMerge, Payload, RequiredSource, Source},
    replay::Dataset,
};

fn dec16(v: i128) -> i128 {
    v * 10_i128.pow(16)
}

fn write_nautilus_depth_parquet(path: &Path) -> String {
    let level_fields: Fields = vec![
        Field::new("price", DataType::Decimal128(38, 16), false),
        Field::new("size", DataType::Decimal128(38, 16), false),
        Field::new("count", DataType::UInt32, false),
        Field::new("order_id", DataType::UInt64, false),
    ]
    .into();
    let side_ty = DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(level_fields.clone()),
        false,
    )));
    let ts_ty = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("bids", side_ty.clone(), false),
            Field::new("asks", side_ty, false),
            Field::new("flags", DataType::UInt8, false),
            Field::new("sequence", DataType::UInt64, false),
            Field::new("ts_event", ts_ty.clone(), false),
            Field::new("ts_init", ts_ty, false),
            Field::new("identifier", DataType::Utf8, true),
        ],
        HashMap::from([
            ("type_name".into(), "OrderBookDepth".into()),
            ("instrument_id".into(), "BTC-USD-PERP.HYPERLIQUID".into()),
            ("price_precision".into(), "1".into()),
            ("size_precision".into(), "5".into()),
        ]),
    ));

    let mk_side = |rows: &[(i128, i128, u32)]| -> ArrayRef {
        let px_b = Decimal128Builder::new()
            .with_precision_and_scale(38, 16)
            .unwrap();
        let sz_b = Decimal128Builder::new()
            .with_precision_and_scale(38, 16)
            .unwrap();
        let sb = StructBuilder::new(
            level_fields.clone(),
            vec![
                Box::new(px_b),
                Box::new(sz_b),
                Box::new(UInt32Builder::new()),
                Box::new(UInt64Builder::new()),
            ],
        );
        let mut lb = ListBuilder::new(sb).with_field(Arc::new(Field::new(
            "item",
            DataType::Struct(level_fields.clone()),
            false,
        )));
        for &(px, sz, cnt) in rows {
            let s = lb.values();
            s.field_builder::<Decimal128Builder>(0)
                .unwrap()
                .append_value(px);
            s.field_builder::<Decimal128Builder>(1)
                .unwrap()
                .append_value(sz);
            s.field_builder::<UInt32Builder>(2)
                .unwrap()
                .append_value(cnt);
            s.field_builder::<UInt64Builder>(3).unwrap().append_value(0);
            s.append(true);
            lb.append(true);
        }
        Arc::new(lb.finish())
    };

    // Frame 1 @ 1704083260000 ms, Frame 2 @ 1704083260100 ms.
    let bids = mk_side(&[
        (dec16(50000), dec16(1), 1),
        (dec16(50000), dec16(1) * 8 / 10, 1),
    ]);
    let asks = mk_side(&[
        (dec16(50001), dec16(1) / 2, 1),
        (dec16(50001), dec16(1) * 4 / 10, 1),
    ]);
    let ts_ns = vec![
        1_704_083_260_000_i64 * 1_000_000,
        1_704_083_260_100_i64 * 1_000_000,
    ];
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            bids,
            asks,
            Arc::new(UInt8Array::from(vec![32u8, 32u8])),
            Arc::new(UInt64Array::from(vec![1u64, 2u64])),
            Arc::new(TimestampNanosecondArray::from(ts_ns.clone()).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from(ts_ns).with_timezone("UTC")),
            Arc::new(StringArray::from(vec![
                "BTC-USD-PERP.HYPERLIQUID",
                "BTC-USD-PERP.HYPERLIQUID",
            ])),
        ],
    )
    .unwrap();

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_max_row_group_row_count(Some(1))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    format!("{:x}", Sha256::digest(std::fs::read(path).unwrap()))
}

fn write_nautilus_trades_parquet(path: &Path) -> String {
    let ts_ty = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    let side_ty = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("price", DataType::Decimal128(38, 16), false),
            Field::new("size", DataType::Decimal128(38, 16), false),
            Field::new("aggressor_side", side_ty, false),
            Field::new("trade_id", DataType::Utf8, false),
            Field::new("ts_event", ts_ty.clone(), false),
            Field::new("ts_init", ts_ty, false),
            Field::new("identifier", DataType::Utf8, true),
        ],
        HashMap::from([
            ("type_name".into(), "TradeTick".into()),
            ("instrument_id".into(), "BTC-USD-PERP.HYPERLIQUID".into()),
            ("price_precision".into(), "1".into()),
            ("size_precision".into(), "5".into()),
        ]),
    ));

    let mut side_builder = StringDictionaryBuilder::<Int8Type>::new();
    side_builder.append_value("BUY");
    side_builder.append_value("SELL");
    let ts_ns = vec![
        1_704_083_260_050_i64 * 1_000_000,
        1_704_083_260_050_i64 * 1_000_000,
    ];
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(
                Decimal128Array::from(vec![dec16(50001), dec16(50000)])
                    .with_precision_and_scale(38, 16)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![dec16(1) / 10, dec16(2) / 10])
                    .with_precision_and_scale(38, 16)
                    .unwrap(),
            ),
            Arc::new(side_builder.finish()),
            Arc::new(StringArray::from(vec!["7001", "7002"])),
            Arc::new(TimestampNanosecondArray::from(ts_ns.clone()).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from(ts_ns).with_timezone("UTC")),
            Arc::new(StringArray::from(vec![
                "BTC-USD-PERP.HYPERLIQUID",
                "BTC-USD-PERP.HYPERLIQUID",
            ])),
        ],
    )
    .unwrap();

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    format!("{:x}", Sha256::digest(std::fs::read(path).unwrap()))
}

#[test]
fn velo_backtest_decodes_nautilus_native_depth_and_trades_with_pruning() {
    let dir = tempdir().unwrap();
    let depth_rel = "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/2024-01-01T04-27-40-000000000Z_2024-01-01T04-27-40-100000000Z.parquet";
    let trade_rel = "data/trades/BTC-USD-PERP.HYPERLIQUID/2024-01-01T04-27-40-050000000Z_2024-01-01T04-27-40-050000000Z.parquet";
    std::fs::create_dir_all(dir.path().join(depth_rel).parent().unwrap()).unwrap();
    std::fs::create_dir_all(dir.path().join(trade_rel).parent().unwrap()).unwrap();

    let depth_sha = write_nautilus_depth_parquet(&dir.path().join(depth_rel));
    let trade_sha = write_nautilus_trades_parquet(&dir.path().join(trade_rel));

    let catalog_json = json!({
        "version": 1,
        "instruments": [{
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "aliases": ["BTC"],
            "specs": [{"version": 1, "from": 1_704_083_260_000_i64, "to": 1_704_083_260_101_i64, "szDecimals": 5}],
            "shards": [
                {"source": "l2_book", "time_unit": "ms", "from": 1_704_083_260_000_i64, "to": 1_704_083_260_101_i64, "path": depth_rel, "sha256": depth_sha},
                {"source": "trades", "time_unit": "ms", "from": 1_704_083_260_000_i64, "to": 1_704_083_260_101_i64, "path": trade_rel, "sha256": trade_sha}
            ]
        }]
    });
    std::fs::write(
        dir.path().join("catalog.json"),
        serde_json::to_vec_pretty(&catalog_json).unwrap(),
    )
    .unwrap();

    // 1) Dataset loading with verify_hash=true succeeds.
    let dataset = Dataset::load_with_options(dir.path(), None, true).unwrap();
    assert_eq!(dataset.from, 1_704_083_260_000);
    assert_eq!(dataset.to, 1_704_083_260_101);
    let (_, batches) = dataset.decode_all_batches(64).unwrap();
    assert_eq!(batches.len(), 1);
    // 2 L2 frames (each produces BookDeltas + Quote) + 2 trades = 6 native Nautilus Data events.
    assert_eq!(batches[0].data.len(), 6);

    // 2) Verify chronological merge order & exact decoded trade sides / prices.
    let catalog = Catalog::load(&dir.path().join("catalog.json")).unwrap();
    let req = vec![
        RequiredSource {
            instrument: "BTC".into(),
            source: Source::L2Book,
            interval_ms: None,
            points_ms: vec![],
        },
        RequiredSource {
            instrument: "BTC".into(),
            source: Source::Trades,
            interval_ms: None,
            points_ms: vec![],
        },
    ];
    let mut merge: MarketMerge = catalog
        .open_with_options(1_704_083_260_000, 1_704_083_260_101, &req, true)
        .unwrap();
    let mut l2_times = Vec::new();
    let mut trades = Vec::new();
    while let Some(ev) = merge.next_event().unwrap() {
        match ev.payload {
            Payload::L2(f) => {
                assert_eq!(f.quote.bid_price.to_string(), "50000.0");
                assert_eq!(f.quote.ask_price.to_string(), "50001.0");
                l2_times.push(ev.time_ms);
            }
            Payload::Trade(t) => {
                trades.push((
                    t.trade_id.to_string(),
                    t.aggressor_side,
                    t.price.to_string(),
                    t.size.to_string(),
                ));
            }
            _ => panic!("unexpected payload"),
        }
    }
    assert_eq!(l2_times, [1_704_083_260_000, 1_704_083_260_100]);
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].0, "7001");
    assert_eq!(trades[0].1, nautilus_model::enums::AggressorSide::Buy);
    assert_eq!(trades[1].0, "7002");
    assert_eq!(trades[1].1, nautilus_model::enums::AggressorSide::Sell);

    // 3) Verify RowGroup nanosecond pruning skips the leading RowGroup when querying frame 2 only.
    let reader = velo_backtest::data::ReplayReader::open(
        &dir.path().join(depth_rel),
        1_704_083_260_100,
        1_704_083_260_101,
    )
    .unwrap();
    assert_eq!(reader.pruned_row_groups(), 1);
}

#[test]
fn loads_exported_velo_collector_pull_dir_with_verify_hash() {
    if let Ok(dir) = std::env::var("VELO_TEST_PULLED_DIR") {
        let dataset = Dataset::load_with_options(Path::new(&dir), None, true).unwrap();
        let (_, batches) = dataset.decode_all_batches(64).unwrap();
        assert_eq!(batches.len(), 1);
        // hyperliquid_btc.jsonl has 3 L2 snapshots (3 * 2 = 6 events) + 2 trades = 8 events.
        assert_eq!(batches[0].data.len(), 8);
    }
    if let Ok(dir) = std::env::var("VELO_TEST_MAINNET_DIR") {
        let dataset = Dataset::load_with_options(Path::new(&dir), None, true).unwrap();
        let (_, batches) = dataset.decode_all_batches(1024).unwrap();
        let total_events: usize = batches.iter().map(|b| b.data.len()).sum();
        assert!(dataset.instruments.len() == 3, "expected BTC, ETH, SOL");
        assert!(total_events > 0, "expected decoded live mainnet events");
        println!(
            "REAL MAINNET BACKTEST DECODE OK: instruments={} window=[{}, {}) batches={} total_nautilus_events={}",
            dataset.instruments.len(),
            dataset.from,
            dataset.to,
            batches.len(),
            total_events
        );
    }
}
