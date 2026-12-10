//! Layer 1: Streaming Parquet reader (`BATCH_SIZE = 1024`, `[from, to)` filter,
//! non-decreasing timestamps, 1-based file `sequence`).

use std::{fs::File, io, path::Path};

use arrow_array::{
    Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Schema};
use parquet::{
    arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder},
    errors::ParquetError,
};
use rust_decimal::Decimal;
use thiserror::Error;

/// Number of Parquet rows decoded per Arrow `RecordBatch`.
pub const BATCH_SIZE: usize = 1024;

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("could not open replay input: {0}")]
    Open(#[from] io::Error),
    #[error("could not read replay Parquet: {0}")]
    Parquet(#[from] ParquetError),
    #[error("expected time int64 and levels list<list<struct<px string, sz string, n int32>>>")]
    Schema,
    #[error("could not decode replay batch: {0}")]
    Batch(String),
    #[error("--from must be less than or equal to --to")]
    Window,
    #[error("invalid replay row {sequence}: {reason}")]
    Row { sequence: u64, reason: String },
    #[error("invalid historical instrument configuration: {0}")]
    Instrument(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Level {
    pub px: Decimal,
    pub sz: Decimal,
    pub n: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    /// One-based file row. Equal timestamps retain their original row order.
    pub sequence: u64,
    pub time_ms: u64,
    pub levels: [Vec<Level>; 2],
}

pub struct ReplayReader {
    reader: ParquetRecordBatchReader,
    batch: Option<RecordBatch>,
    row: usize,
    sequence: u64,
    previous_time: Option<u64>,
    from: u64,
    to: u64,
    finished: bool,
}

impl ReplayReader {
    pub fn open(path: &Path, from: u64, to: u64) -> Result<Self, ReplayError> {
        if from > to {
            return Err(ReplayError::Window);
        }
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        if !has_book_schema(builder.schema()) {
            return Err(ReplayError::Schema);
        }
        let reader = builder.with_batch_size(BATCH_SIZE).build()?;
        Ok(Self {
            reader,
            batch: None,
            row: 0,
            sequence: 0,
            previous_time: None,
            from,
            to,
            finished: from == to,
        })
    }

    pub fn next_frame(&mut self) -> Result<Option<Frame>, ReplayError> {
        while !self.finished {
            if self
                .batch
                .as_ref()
                .is_none_or(|batch| self.row == batch.num_rows())
            {
                let Some(batch) = self.reader.next() else {
                    self.finished = true;
                    break;
                };
                self.batch = Some(batch.map_err(|error| ReplayError::Batch(error.to_string()))?);
                self.row = 0;
                continue;
            }

            let batch = self.batch.as_ref().expect("batch loaded");
            let row = self.row;
            self.row += 1;
            self.sequence += 1;
            let sequence = self.sequence;
            let invalid_row = |reason: &str| ReplayError::Row {
                sequence,
                reason: reason.to_owned(),
            };
            let time = batch
                .column_by_name("time")
                .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
                .filter(|array| array.is_valid(row))
                .and_then(|array| u64::try_from(array.value(row)).ok())
                .ok_or_else(|| invalid_row("time must be a nonnegative int64"))?;
            if self.previous_time.is_some_and(|previous| time < previous) {
                return Err(invalid_row("time decreased"));
            }
            self.previous_time = Some(time);
            if time < self.from {
                continue;
            }
            if time >= self.to {
                self.finished = true;
                break;
            }
            let sides = batch
                .column_by_name("levels")
                .and_then(|array| array.as_any().downcast_ref::<ListArray>())
                .filter(|array| array.is_valid(row))
                .map(|array| array.value(row))
                .ok_or_else(|| invalid_row("levels must be a list"))?;
            let sides = sides
                .as_any()
                .downcast_ref::<ListArray>()
                .filter(|array| array.len() == 2 && array.null_count() == 0)
                .ok_or_else(|| invalid_row("levels must contain a bid list and an ask list"))?;
            let bids = decode_side(sides.value(0).as_ref()).map_err(invalid_row)?;
            let asks = decode_side(sides.value(1).as_ref()).map_err(invalid_row)?;
            return Ok(Some(Frame {
                sequence,
                time_ms: time,
                levels: [bids, asks],
            }));
        }
        Ok(None)
    }
}

fn has_book_schema(schema: &Schema) -> bool {
    if !schema
        .field_with_name("time")
        .is_ok_and(|field| *field.data_type() == DataType::Int64)
    {
        return false;
    }
    let Ok(levels) = schema.field_with_name("levels") else {
        return false;
    };
    if let DataType::List(sides) = levels.data_type()
        && let DataType::List(levels) = sides.data_type()
        && let DataType::Struct(fields) = levels.data_type()
    {
        return [
            ("px", DataType::Utf8),
            ("sz", DataType::Utf8),
            ("n", DataType::Int32),
        ]
        .into_iter()
        .all(|(name, data_type)| {
            fields
                .iter()
                .any(|field| field.name() == name && *field.data_type() == data_type)
        });
    }
    false
}

fn decode_side(array: &dyn Array) -> Result<Vec<Level>, &'static str> {
    let levels = array
        .as_any()
        .downcast_ref::<StructArray>()
        .filter(|array| array.null_count() == 0)
        .ok_or("each level must be a struct")?;
    let decimal_column = |name| {
        levels
            .column_by_name(name)
            .and_then(|array| array.as_any().downcast_ref::<StringArray>())
            .filter(|array| array.null_count() == 0)
    };
    let prices = decimal_column("px").ok_or("px must be a decimal string")?;
    let sizes = decimal_column("sz").ok_or("sz must be a decimal string")?;
    let counts = levels
        .column_by_name("n")
        .and_then(|array| array.as_any().downcast_ref::<Int32Array>())
        .filter(|array| array.null_count() == 0)
        .ok_or("n must be an int32")?;
    (0..levels.len())
        .map(|row| {
            Ok(Level {
                px: Decimal::from_str_exact(prices.value(row)).map_err(|_| "invalid px decimal")?,
                sz: Decimal::from_str_exact(sizes.value(row)).map_err(|_| "invalid sz decimal")?,
                n: counts.value(row),
            })
        })
        .collect()
}
