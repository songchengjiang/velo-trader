// SPDX-License-Identifier: LGPL-3.0-or-later
use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;
use std::{fs, path::Path, sync::Arc};

type BookSide<'a, const N: usize> = [(&'a str, &'a str); N];

pub(crate) fn write_l2_snapshots<'a, const N: usize>(
    path: &Path,
    frames: impl ExactSizeIterator<Item = (i64, [BookSide<'a, N>; 2])>,
) {
    let mut times = Vec::with_capacity(frames.len());
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        frames.len() * 2 * N,
    )));
    for (time, book) in frames {
        times.push(time);
        for side in book {
            let sides = levels.values();
            for (px, sz) in side {
                let level = sides.values();
                level
                    .field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(px);
                level
                    .field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value(sz);
                level
                    .field_builder::<Int32Builder>(2)
                    .unwrap()
                    .append_value(1);
                level.append(true);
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
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}
