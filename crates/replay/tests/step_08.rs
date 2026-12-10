use std::{fs::File, sync::Arc};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use velo_replay::{Level, ReplayReader};

#[test]
fn replay_window_keeps_equal_time_rows_in_file_order_across_batches() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("l2.parquet");
    let times: Vec<i64> = std::iter::repeat_n(999, 1023)
        .chain([1_000, 1_000, 1_001, 1_002])
        .collect();
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        times.len() * 2,
    )));
    for row in 0..times.len() {
        let bid = if row == 1024 { "42303.0" } else { "42307.0" };
        for price in [bid, "42310.0"] {
            let sides = levels.values();
            let level = sides.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(price);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("0.00001");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(2);
            level.append(true);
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
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let mut reader = ReplayReader::open(&path, 1_000, 1_002).unwrap();
    for (sequence, time_ms, bid) in [
        (1024, 1000, 42307),
        (1025, 1000, 42303),
        (1026, 1001, 42307),
    ] {
        let frame = reader.next_frame().unwrap().unwrap();
        assert_eq!((frame.sequence, frame.time_ms), (sequence, time_ms));
        assert_eq!(
            frame.levels,
            [
                vec![Level {
                    px: Decimal::new(bid, 0),
                    sz: Decimal::new(1, 5),
                    n: 2
                }],
                vec![Level {
                    px: Decimal::new(42310, 0),
                    sz: Decimal::new(1, 5),
                    n: 2
                }],
            ]
        );
    }
    assert!(reader.next_frame().unwrap().is_none());
    assert!(
        ReplayReader::open(&path, 1000, 1000)
            .unwrap()
            .next_frame()
            .unwrap()
            .is_none()
    );
    assert!(ReplayReader::open(&path, 1001, 1000).is_err());
}
