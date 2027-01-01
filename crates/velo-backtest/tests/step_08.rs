// SPDX-License-Identifier: LGPL-3.0-or-later
use std::{fs::File, path::Path, sync::Arc};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use rust_decimal::Decimal;
use velo_backtest::data::{BATCH_SIZE, Level, ReplayError, ReplayReader};

fn write_fixture(path: &Path, times: &[i64], bid_price: impl Fn(usize) -> &'static str) {
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        times.len() * 2,
    )));
    for row in 0..times.len() {
        for price in [bid_price(row), "42310.0"] {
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
        ("levels", Arc::new(levels.finish()) as _),
        ("time", Arc::new(Int64Array::from(times.to_vec())) as _),
    ])
    .unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(3 * BATCH_SIZE))
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create(path).unwrap(),
        batch.schema(),
        Some(properties),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn replay_window_keeps_equal_time_rows_in_file_order_across_batches() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("l2.parquet");
    let times: Vec<_> = std::iter::repeat_n(999, BATCH_SIZE - 1)
        .chain([1_000, 1_000, 1_001])
        .chain(std::iter::repeat_n(1_002, BATCH_SIZE))
        .collect();
    write_fixture(&path, &times, |row| match times[row] {
        1_000 if row == BATCH_SIZE => "42303.0",
        1_000 | 1_001 => "42307.0",
        _ => "out-of-window invalid price",
    });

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

fn assert_time_decreased(reader: &mut ReplayReader, expected_sequence: u64) {
    let error = reader.next_frame().unwrap_err();
    assert!(
        matches!(&error, ReplayError::Row { sequence, reason }
            if *sequence == expected_sequence && reason == "time decreased"),
        "expected a timestamp decrease at file row {expected_sequence}, got {error}"
    );
}

#[test]
fn replay_window_validates_timestamps_within_matching_row_groups_and_prunes_disjoint() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("l2.parquet");
    write_fixture(&path, &[999, 1_000, 1_000, 1_002, 1_001], |_| "42307.0");

    // Overlapping windows scan the RowGroup and reject the timestamp decrease at row 5.
    for (from, to, expected) in [
        (1_000, 1_002, &[(2, 1_000), (3, 1_000)][..]),
        (1_000, 1_003, &[(2, 1_000), (3, 1_000), (4, 1_002)]),
    ] {
        let mut reader = ReplayReader::open(&path, from, to).unwrap();
        assert_eq!(reader.pruned_row_groups(), 0);
        for &(sequence, time_ms) in expected {
            let frame = reader.next_frame().unwrap().unwrap();
            assert_eq!((frame.sequence, frame.time_ms), (sequence, time_ms));
        }
        assert_time_decreased(&mut reader, 5);
    }

    // Disjoint windows prune the RowGroup via Parquet min/max statistics without scanning it.
    for (from, to) in [(0, 999), (1_003, 1_004)] {
        let mut reader = ReplayReader::open(&path, from, to).unwrap();
        assert_eq!(reader.pruned_row_groups(), 1);
        assert!(reader.next_frame().unwrap().is_none());
    }
}

#[test]
fn replay_reader_prunes_disjoint_row_groups_and_preserves_sequences() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("multi_rg.parquet");
    let rg_rows = 3 * BATCH_SIZE;
    // 4 RowGroups: [1_000..], [10_000..], [20_000..], [30_000..]
    let mut times = Vec::with_capacity(4 * rg_rows);
    for (rg, base) in [1_000_i64, 10_000, 20_000, 30_000].into_iter().enumerate() {
        for i in 0..rg_rows {
            times.push(base + i as i64 + (rg as i64));
        }
    }
    write_fixture(&path, &times, |_| "42307.0");

    // Window [10_005, 20_005) overlaps RowGroups 1 and 2; RowGroups 0 and 3 must be pruned.
    let mut reader = ReplayReader::open(&path, 10_005, 20_005).unwrap();
    assert_eq!(
        reader.pruned_row_groups(),
        2,
        "expected RowGroups 0 and 3 to be pruned by Parquet time statistics"
    );
    let first = reader.next_frame().unwrap().unwrap();
    // RowGroup 1 starts at 1-based sequence `rg_rows + 1` with time `10_001`.
    // `time == 10_005` is at index 4 inside RowGroup 1 -> sequence `rg_rows + 5`.
    assert_eq!(first.time_ms, 10_005);
    assert_eq!(first.sequence, (rg_rows + 5) as u64);

    let mut count = 1usize;
    let mut last_seq = first.sequence;
    let mut last_time = first.time_ms;
    while let Some(frame) = reader.next_frame().unwrap() {
        assert_eq!(frame.sequence, last_seq + 1);
        assert!(frame.time_ms >= last_time);
        last_seq = frame.sequence;
        last_time = frame.time_ms;
        count += 1;
    }
    assert!(count > rg_rows - 5);
    assert_eq!(last_time, 20_004);
}

#[test]
fn replay_window_reports_the_first_decrease_across_post_window_batches() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("l2.parquet");
    let times: Vec<_> = [999, 1_000, 1_000, 1_002]
        .into_iter()
        .chain(std::iter::repeat_n(1_003, 3 * BATCH_SIZE - 4))
        .chain([1_001, 1_000])
        .collect();
    write_fixture(&path, &times, |_| "42307.0");

    let mut reader = ReplayReader::open(&path, 1_000, 1_002).unwrap();
    for sequence in [2, 3] {
        let frame = reader.next_frame().unwrap().unwrap();
        assert_eq!((frame.sequence, frame.time_ms), (sequence, 1_000));
    }
    // The first upper-bound row is in batch 1. The decrease starts batch 4
    // and is also the first row of the second Parquet row group.
    assert_time_decreased(&mut reader, (3 * BATCH_SIZE + 1) as u64);
}
