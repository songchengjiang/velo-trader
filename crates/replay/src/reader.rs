//! Layer 1: Streaming Parquet reader (`BATCH_SIZE = 1024`, `[from, to)` filter,
//! non-decreasing timestamps, 1-based file `sequence`).

use std::{fs::File, path::Path};

use arrow_array::{
    Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Schema};
use parquet::arrow::{
    ProjectionMask,
    arrow_reader::{
        ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
    },
};
use rust_decimal::Decimal;

pub use velo_venues_core::{Frame, Level, ReplayError};

/// Number of Parquet rows decoded per Arrow `RecordBatch`.
pub const BATCH_SIZE: usize = 1024;

pub struct ReplayReader {
    reader: ParquetRecordBatchReader,
    tail_reader: Option<ParquetRecordBatchReaderBuilder<File>>,
    batch: Option<RecordBatch>,
    row: usize,
    sequence: u64,
    previous_time: Option<u64>,
    from: u64,
    to: u64,
    finished: bool,
    coverage: Option<(u64, u64, bool)>,
}

impl ReplayReader {
    pub fn open(path: &Path, from: u64, to: u64) -> Result<Self, ReplayError> {
        if from > to {
            return Err(ReplayError::Window);
        }
        let file = File::open(path)?;
        let metadata = ArrowReaderMetadata::load(&file, Default::default())?;
        if !has_book_schema(metadata.schema()) {
            return Err(ReplayError::Schema);
        }
        let projection = ProjectionMask::columns(metadata.parquet_schema(), ["time"]);
        let tail_reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(file.try_clone()?, metadata.clone())
                .with_projection(projection)
                .with_batch_size(BATCH_SIZE);
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata)
            .with_batch_size(BATCH_SIZE)
            .build()?;
        Ok(Self {
            reader,
            tail_reader: Some(tail_reader),
            batch: None,
            row: 0,
            sequence: 0,
            previous_time: None,
            from,
            to,
            finished: from == to,
            coverage: None,
        })
    }

    pub(crate) fn shard(
        shard: &crate::catalog::Shard,
        from: i64,
        to: i64,
    ) -> Result<Self, ReplayError> {
        let mut reader = Self::open(&shard.path, from as u64, to as u64)?;
        reader.coverage = Some((shard.from as u64, shard.to as u64, shard.boundary));
        Ok(reader)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.sequence == 0
    }

    pub fn next_frame(&mut self) -> Result<Option<Frame>, ReplayError> {
        while !self.finished {
            if self
                .batch
                .as_ref()
                .is_none_or(|batch| self.row == batch.num_rows())
            {
                // Once we've crossed the upper bound, any in-window timestamp would
                // be a decrease. Check the remaining times without decoding book columns.
                if self.previous_time.is_some_and(|time| time >= self.to)
                    && let Some(tail_reader) = self.tail_reader.take()
                {
                    self.reader = tail_reader.with_offset(self.sequence as usize).build()?;
                }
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
            if let Some((start, end, split)) = self.coverage
                && (time < start || time > end || time == end && !split)
            {
                return Err(invalid_row("time outside shard coverage"));
            }
            self.previous_time = Some(time);
            if time < self.from || time >= self.to {
                continue;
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
    if ["time", "levels"].iter().any(|name| {
        schema
            .fields
            .iter()
            .filter(|field| field.name() == *name)
            .count()
            != 1
    }) || !schema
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
            let mut matches = fields.iter().filter(|field| field.name() == name);
            matches
                .next()
                .is_some_and(|field| *field.data_type() == data_type)
                && matches.next().is_none()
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
                px: decimal(prices.value(row)).map_err(|_| "invalid px decimal")?,
                sz: decimal(sizes.value(row)).map_err(|_| "invalid sz decimal")?,
                n: counts.value(row),
            })
        })
        .collect()
}

use crate::catalog::{Source, invalid};
use arrow_array::BooleanArray;

/// A bounded, schema-checked cursor. Validate schema even for empty trades.
pub(crate) struct Rows {
    reader: ParquetRecordBatchReader,
    batch: Option<RecordBatch>,
    offset: usize,
}
pub(crate) struct Row<'a>(&'a RecordBatch, usize);
impl Rows {
    pub fn open(path: &Path, source: Source) -> Result<Self, ReplayError> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        use DataType::{Boolean, Int64, Utf8};
        let fields = match source {
            Source::Trades => vec![
                ("time", Int64),
                ("tid", Utf8),
                ("px", Utf8),
                ("sz", Utf8),
                ("side", Utf8),
            ],
            Source::Bars => vec![
                ("t", Int64),
                ("T", Int64),
                ("ts_visible", Int64),
                ("closed", Boolean),
                ("o", Utf8),
                ("h", Utf8),
                ("l", Utf8),
                ("c", Utf8),
                ("v", Utf8),
            ],
            _ => return Err(invalid("invalid source")),
        };
        for (name, dtype) in fields {
            let schema = builder.schema();
            if schema.fields.iter().filter(|f| f.name() == name).count() != 1
                || schema.field_with_name(name).map_err(invalid)?.data_type() != &dtype
            {
                return Err(invalid(format!("invalid {name} column")));
            }
        }
        Ok(Self {
            reader: builder.with_batch_size(BATCH_SIZE).build()?,
            batch: None,
            offset: 0,
        })
    }
    pub fn next(&mut self) -> Result<Option<Row<'_>>, ReplayError> {
        while self
            .batch
            .as_ref()
            .is_none_or(|b| self.offset == b.num_rows())
        {
            let Some(batch) = self.reader.next() else {
                return Ok(None);
            };
            self.batch = Some(batch.map_err(invalid)?);
            self.offset = 0;
        }
        self.offset += 1;
        Ok(Some(Row(self.batch.as_ref().unwrap(), self.offset - 1)))
    }
}

impl Row<'_> {
    fn get<T: Array + 'static>(&self, k: &str) -> Result<&T, ReplayError> {
        self.0
            .column_by_name(k)
            .and_then(|a| a.as_any().downcast_ref::<T>())
            .filter(|a| a.is_valid(self.1))
            .ok_or_else(|| invalid(format!("missing {k}")))
    }
    pub fn time(&self, k: &str) -> Result<i64, ReplayError> {
        Ok(self.get::<Int64Array>(k)?.value(self.1))
    }
    pub fn closed(&self) -> Result<bool, ReplayError> {
        Ok(self.get::<BooleanArray>("closed")?.value(self.1))
    }
    pub fn text(&self, k: &str) -> Result<&str, ReplayError> {
        Ok(self.get::<StringArray>(k)?.value(self.1))
    }
    pub fn decimal(&self, k: &str) -> Result<Decimal, ReplayError> {
        decimal(self.text(k)?).map_err(invalid)
    }
}
fn decimal(s: &str) -> Result<Decimal, &'static str> {
    if !s.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err("expected decimal string");
    }
    Decimal::from_str_exact(s).map_err(|_| "invalid decimal")
}
