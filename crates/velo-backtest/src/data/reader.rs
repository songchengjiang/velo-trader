//! Layer 1: Streaming Parquet reader (`BATCH_SIZE = 1024`, `[from, to)` filter,
//! RowGroup min/max time pruning, pre-cached column indices, 1-based file `sequence`).

use std::{
    fs::File,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use arrow_array::{
    Array, BooleanArray, Decimal128Array, DictionaryArray, Int32Array, Int64Array, ListArray,
    RecordBatch, StringArray, StructArray, TimestampNanosecondArray, UInt32Array, types::Int8Type,
};
use arrow_schema::{DataType, Schema, TimeUnit};
use parquet::{
    arrow::arrow_reader::{
        ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
    },
    file::statistics::Statistics,
};
use rust_decimal::Decimal;

use super::catalog::{Source, invalid};

pub use velo_venues_core::{Frame, Level, ReplayError};

pub const BATCH_SIZE: usize = 1024;

type MetadataBudget = Arc<dyn Fn(usize) -> std::io::Result<()> + Send + Sync>;

/// Shared by all inputs of a job, including catalog verification and warmup.
#[derive(Clone)]
pub struct DecodeControl {
    stop: Option<Arc<AtomicBool>>,
    batch_bytes: usize,
    metadata_budget: Option<MetadataBudget>,
}

impl std::fmt::Debug for DecodeControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodeControl")
            .field("stop", &self.stop)
            .field("batch_bytes", &self.batch_bytes)
            .finish_non_exhaustive()
    }
}

impl Default for DecodeControl {
    fn default() -> Self {
        Self {
            stop: None,
            batch_bytes: usize::MAX,
            metadata_budget: None,
        }
    }
}

impl DecodeControl {
    pub fn new(stop: Arc<AtomicBool>, batch_bytes: usize) -> Self {
        Self {
            stop: Some(stop),
            batch_bytes,
            metadata_budget: None,
        }
    }
    #[must_use]
    pub fn with_metadata_budget(
        mut self,
        budget: impl Fn(usize) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.metadata_budget = Some(Arc::new(budget));
        self
    }
    /// Catalogs, funding indices and receipts are materialized as JSON. Admit
    /// the opened file before allocation and do not let it grow past that size.
    pub(crate) fn read_metadata(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        use std::io::Read;
        self.check()?;
        let file = File::open(path)?;
        let len = usize::try_from(file.metadata()?.len()).map_err(std::io::Error::other)?;
        if let Some(budget) = &self.metadata_budget {
            budget(len)?;
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(len)
            .map_err(std::io::Error::other)?;
        let mut limited = file.take(len as u64);
        self.copy(&mut limited, &mut bytes)?;
        if bytes.len() != len || limited.into_inner().read(&mut [0])? != 0 {
            return Err(std::io::Error::other("metadata size changed during read"));
        }
        Ok(bytes)
    }
    pub(crate) fn digest(
        &self,
        bytes: &[u8],
    ) -> std::io::Result<sha2::digest::Output<sha2::Sha256>> {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        for block in bytes.chunks(64 * 1024) {
            self.check()?;
            hash.update(block);
        }
        self.check()?;
        Ok(hash.finalize())
    }
    pub(crate) fn check(&self) -> std::io::Result<()> {
        if self
            .stop
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(std::io::Error::other("cancelled"));
        }
        Ok(())
    }
    pub(crate) fn admit(&self, bytes: usize) -> Result<(), ReplayError> {
        self.check()?;
        if bytes > self.batch_bytes {
            return Err(invalid("backtest decode batch exceeds memory budget"));
        }
        Ok(())
    }
    pub(crate) fn copy(
        &self,
        mut file: impl std::io::Read,
        mut out: impl std::io::Write,
    ) -> std::io::Result<()> {
        let mut block = vec![0; 64 * 1024];
        loop {
            self.check()?;
            let n = file.read(&mut block)?;
            if n == 0 {
                return Ok(());
            }
            out.write_all(&block[..n])?;
        }
    }
}

#[derive(Clone, Copy)]
enum BookCols {
    Legacy {
        time: usize,
        levels: usize,
        px: usize,
        sz: usize,
        n: usize,
    },
    NautilusDepth {
        ts_event: usize,
        bids: usize,
        asks: usize,
        bid_px: usize,
        bid_sz: usize,
        bid_count: usize,
        ask_px: usize,
        ask_sz: usize,
        ask_count: usize,
    },
}

pub struct ReplayReader {
    pub(crate) control: DecodeControl,
    reader: ParquetRecordBatchReader,
    batch: Option<RecordBatch>,
    levels: Box<[LevelMemo; 2]>,
    cols: BookCols,
    row: usize,
    sequence: u64,
    total_file_rows: u64,
    pruned_row_groups: usize,
    previous_time: Option<u64>,
    from: u64,
    to: u64,
    finished: bool,
    coverage: Option<(u64, u64, bool)>,
}

fn select_row_groups(
    metadata: &ArrowReaderMetadata,
    time_col_name: &str,
    from: u64,
    to: u64,
) -> (Vec<usize>, u64, usize, u64) {
    let pq = metadata.metadata();
    let time_leaf = pq
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|c| c.name() == time_col_name);
    let mut total_file_rows = 0u64;
    let mut rg_stats = Vec::with_capacity(pq.num_row_groups());
    for rg in pq.row_groups() {
        let rows = rg.num_rows().max(0) as u64;
        total_file_rows += rows;
        let bounds = time_leaf.and_then(|idx| match rg.column(idx).statistics()? {
            Statistics::Int64(s) => Some((
                u64::try_from(*s.min_opt()?).ok()?,
                u64::try_from(*s.max_opt()?).ok()?,
            )),
            _ => None,
        });
        rg_stats.push((rows, bounds));
    }
    let (mut selected, mut skipped_leading, mut pruned, mut seen, mut prev_max) = (
        Vec::with_capacity(rg_stats.len()),
        0u64,
        0usize,
        false,
        None::<u64>,
    );
    for (idx, &(rows, bounds)) in rg_stats.iter().enumerate() {
        let Some((min, max)) = bounds else {
            selected.push(idx);
            seen = true;
            continue;
        };
        let mono = prev_max.is_none_or(|pm| min >= pm);
        prev_max = Some(prev_max.map_or(max, |pm| pm.max(max)));
        if max < from && mono && !seen {
            skipped_leading += rows;
            pruned += 1;
            continue;
        }
        if min >= to
            && mono
            && !rg_stats[idx + 1..]
                .iter()
                .any(|&(_, b)| b.is_none_or(|(lm, _)| lm < max))
        {
            pruned += 1;
            continue;
        }
        selected.push(idx);
        seen = true;
    }
    (selected, skipped_leading, pruned, total_file_rows)
}

/// Own the exact bytes used for both hashing and Parquet decoding. Larger files
/// remain on the streaming path and are never reused across jobs.
pub struct ReplaySnapshot(bytes::Bytes);
impl ReplaySnapshot {
    pub const MAX_BYTES: usize = 64 * 1024 * 1024;
    pub fn read(path: &Path) -> std::io::Result<Option<Self>> {
        Self::read_with_control(path, &DecodeControl::default())
    }
    pub fn read_with_control(
        path: &Path,
        control: &DecodeControl,
    ) -> std::io::Result<Option<Self>> {
        use std::io::Read;
        control.check()?;
        let file = File::open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() > Self::MAX_BYTES as u64 {
            return Ok(None);
        }
        let mut buf = Vec::with_capacity(meta.len() as usize);
        let mut file = file.take(meta.len());
        control.copy(&mut file, &mut buf)?;
        if file.into_inner().read(&mut [0])? != 0 {
            return Ok(None);
        }
        Ok(Some(Self(buf.into())))
    }
    pub fn digest(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        Sha256::digest(&self.0).into()
    }
    pub fn digest_with_control(&self, control: &DecodeControl) -> std::io::Result<[u8; 32]> {
        control.digest(&self.0).map(Into::into)
    }
    pub fn reader(self, from: u64, to: u64) -> Result<ReplayReader, ReplayError> {
        ReplayReader::from_chunk(self.0, from, to)
    }
}

impl ReplayReader {
    #[must_use]
    pub fn with_control(mut self, control: DecodeControl) -> Self {
        self.control = control;
        self
    }
    pub fn open(path: &Path, from: u64, to: u64) -> Result<Self, ReplayError> {
        if from > to {
            return Err(ReplayError::Window);
        }
        Self::from_chunk(File::open(path)?, from, to)
    }
    fn from_chunk<T: parquet::file::reader::ChunkReader + 'static>(
        file: T,
        from: u64,
        to: u64,
    ) -> Result<Self, ReplayError> {
        if from > to {
            return Err(ReplayError::Window);
        }
        let metadata = ArrowReaderMetadata::load(&file, Default::default())?;
        let cols = resolve_book_cols(metadata.schema()).ok_or(ReplayError::Schema)?;
        let (selected_rgs, skipped_leading, pruned_row_groups, total_file_rows) = if from == to {
            (Vec::new(), 0, metadata.metadata().num_row_groups(), 0)
        } else {
            match cols {
                BookCols::Legacy { .. } => select_row_groups(&metadata, "time", from, to),
                BookCols::NautilusDepth { .. } => select_row_groups(
                    &metadata,
                    "ts_event",
                    from.saturating_mul(1_000_000),
                    to.saturating_mul(1_000_000),
                ),
            }
        };
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata)
            .with_row_groups(selected_rgs)
            .with_batch_size(BATCH_SIZE)
            .build()?;
        Ok(Self {
            control: DecodeControl::default(),
            reader,
            batch: None,
            levels: Box::default(),
            cols,
            row: 0,
            sequence: skipped_leading,
            total_file_rows,
            pruned_row_groups,
            previous_time: None,
            from,
            to,
            finished: from == to,
            coverage: None,
        })
    }

    pub(crate) fn shard(
        shard: &super::catalog::Shard,
        from: i64,
        to: i64,
    ) -> Result<Self, ReplayError> {
        let mut r = Self::open(&shard.path, from as u64, to as u64)?;
        r.coverage = Some((shard.from as u64, shard.to as u64, shard.boundary));
        Ok(r)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.total_file_rows == 0
    }
    #[must_use]
    pub const fn pruned_row_groups(&self) -> usize {
        self.pruned_row_groups
    }

    pub fn next_frame(&mut self) -> Result<Option<Frame>, ReplayError> {
        self.next_frame_at(None)
    }

    /// With a timestamp, consume only another row of the current group.
    /// Leave the next group's payload (including any decoding error) for
    /// the next batch so a completed batch can still be reported.
    pub(crate) fn next_frame_at(
        &mut self,
        timestamp: Option<u64>,
    ) -> Result<Option<Frame>, ReplayError> {
        self.control.check()?;
        let cols = self.cols;
        while !self.finished {
            if self.batch.as_ref().is_none_or(|b| self.row == b.num_rows()) {
                self.control.check()?;
                let Some(batch) = self.reader.next() else {
                    self.finished = true;
                    break;
                };
                self.batch = Some(batch.map_err(|e| ReplayError::Batch(e.to_string()))?);
                self.levels.fill_with(Default::default);
                self.row = 0;
                continue;
            }
            let batch = self.batch.as_ref().expect("batch loaded");
            let row = self.row;
            let time = match cols {
                BookCols::Legacy { time, .. } => batch
                    .column(time)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .filter(|a| a.is_valid(row))
                    .and_then(|a| u64::try_from(a.value(row)).ok()),
                BookCols::NautilusDepth { ts_event, .. } => batch
                    .column(ts_event)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .filter(|a| a.is_valid(row))
                    .and_then(|a| u64::try_from(a.value(row)).ok())
                    .map(|ns| ns / 1_000_000),
            };
            if timestamp.is_some() && time != timestamp {
                return Ok(None);
            }
            self.row += 1;
            self.sequence += 1;
            let sequence = self.sequence;
            let err = |reason: &str| ReplayError::Row {
                sequence,
                reason: reason.to_owned(),
            };
            let time = time.ok_or_else(|| err("time must be a nonnegative int64"))?;
            if self.previous_time.is_some_and(|p| time < p) {
                return Err(err("time decreased"));
            }
            if let Some((start, end, split)) = self.coverage
                && (time < start || time > end || (time == end && !split))
            {
                return Err(err("time outside shard coverage"));
            }
            self.previous_time = Some(time);
            if time < self.from || time >= self.to {
                continue;
            }
            let (bids, asks) = match cols {
                BookCols::Legacy {
                    levels, px, sz, n, ..
                } => {
                    let levels_col = batch
                        .column(levels)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .filter(|a| a.is_valid(row))
                        .ok_or_else(|| err("levels must be a list"))?;
                    // Index the child buffers in place. Slicing two StructArrays per
                    // frame would allocate new arrays for every child column.
                    let offsets = levels_col.value_offsets();
                    let start = offsets[row] as usize;
                    let sides = levels_col
                        .values()
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .filter(|a| {
                            offsets[row + 1] as usize == start + 2
                                && a.is_valid(start)
                                && a.is_valid(start + 1)
                        })
                        .ok_or_else(|| err("levels must contain a bid list and an ask list"))?;
                    let offsets = sides.value_offsets();
                    let bids = offsets[start] as usize..offsets[start + 1] as usize;
                    let asks = bids.end..offsets[start + 2] as usize;
                    // Check nested lengths before materializing a potentially very deep book.
                    self.control.admit(
                        bids.len()
                            .saturating_add(asks.len())
                            .saturating_mul(size_of::<nautilus_model::data::OrderBookDelta>()),
                    )?;
                    let levels = sides.values().as_ref();
                    (
                        decode_side(
                            levels,
                            bids,
                            px,
                            sz,
                            n,
                            &self.control,
                            &mut self.levels[0],
                        )
                        .map_err(err)?,
                        decode_side(
                            levels,
                            asks,
                            px,
                            sz,
                            n,
                            &self.control,
                            &mut self.levels[1],
                        )
                        .map_err(err)?,
                    )
                }
                BookCols::NautilusDepth {
                    bids: bids_col,
                    asks: asks_col,
                    bid_px,
                    bid_sz,
                    bid_count,
                    ask_px,
                    ask_sz,
                    ask_count,
                    ..
                } => {
                    let bids_list = batch
                        .column(bids_col)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .filter(|a| a.is_valid(row))
                        .ok_or_else(|| err("bids must be a list"))?;
                    let asks_list = batch
                        .column(asks_col)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .filter(|a| a.is_valid(row))
                        .ok_or_else(|| err("asks must be a list"))?;
                    let bo = bids_list.value_offsets();
                    let ao = asks_list.value_offsets();
                    let bids = bo[row] as usize..bo[row + 1] as usize;
                    let asks = ao[row] as usize..ao[row + 1] as usize;
                    self.control.admit(
                        bids.len()
                            .saturating_add(asks.len())
                            .saturating_mul(size_of::<nautilus_model::data::OrderBookDelta>()),
                    )?;
                    (
                        decode_nautilus_side(
                            bids_list.values().as_ref(),
                            bids,
                            bid_px,
                            bid_sz,
                            bid_count,
                            &self.control,
                        )
                        .map_err(err)?,
                        decode_nautilus_side(
                            asks_list.values().as_ref(),
                            asks,
                            ask_px,
                            ask_sz,
                            ask_count,
                            &self.control,
                        )
                        .map_err(err)?,
                    )
                }
            };
            return Ok(Some(Frame {
                sequence,
                time_ms: time,
                levels: [bids, asks],
            }));
        }
        Ok(None)
    }
}

fn is_nautilus_decimal(ty: &DataType) -> bool {
    *ty == DataType::Decimal128(38, 16)
}

fn is_nautilus_timestamp(ty: &DataType) -> bool {
    matches!(ty, DataType::Timestamp(TimeUnit::Nanosecond, _))
}

fn resolve_nautilus_side(field_ty: &DataType) -> Option<(usize, usize, usize)> {
    let DataType::List(item) = field_ty else {
        return None;
    };
    let DataType::Struct(fields) = item.data_type() else {
        return None;
    };
    let find_s = |name: &str, pred: fn(&DataType) -> bool| {
        let mut it = fields.iter().enumerate().filter(|(_, f)| f.name() == name);
        let (idx, f) = it.next()?;
        (it.next().is_none() && pred(f.data_type())).then_some(idx)
    };
    Some((
        find_s("price", is_nautilus_decimal)?,
        find_s("size", is_nautilus_decimal)?,
        find_s("count", |ty| *ty == DataType::UInt32)?,
    ))
}

fn resolve_book_cols(schema: &Schema) -> Option<BookCols> {
    let find_u = |name: &str| {
        let mut it = schema
            .fields
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() == name);
        let first = it.next()?;
        it.next().is_none().then_some(first)
    };
    if let (Some((ts_event, tf)), Some((bids, bf)), Some((asks, af))) =
        (find_u("ts_event"), find_u("bids"), find_u("asks"))
        && is_nautilus_timestamp(tf.data_type())
        && let (Some((bid_px, bid_sz, bid_count)), Some((ask_px, ask_sz, ask_count))) = (
            resolve_nautilus_side(bf.data_type()),
            resolve_nautilus_side(af.data_type()),
        )
    {
        return Some(BookCols::NautilusDepth {
            ts_event,
            bids,
            asks,
            bid_px,
            bid_sz,
            bid_count,
            ask_px,
            ask_sz,
            ask_count,
        });
    }
    let (time, tf) = find_u("time")?;
    if *tf.data_type() != DataType::Int64 {
        return None;
    }
    let (levels, lf) = find_u("levels")?;
    let DataType::List(sides) = lf.data_type() else {
        return None;
    };
    let DataType::List(lvl) = sides.data_type() else {
        return None;
    };
    let DataType::Struct(fields) = lvl.data_type() else {
        return None;
    };
    let find_s = |name: &str, ty: DataType| {
        let mut it = fields.iter().enumerate().filter(|(_, f)| f.name() == name);
        let (idx, f) = it.next()?;
        (it.next().is_none() && *f.data_type() == ty).then_some(idx)
    };
    Some(BookCols::Legacy {
        time,
        levels,
        px: find_s("px", DataType::Utf8)?,
        sz: find_s("sz", DataType::Utf8)?,
        n: find_s("n", DataType::Int32)?,
    })
}

// Only retain indices into the current immutable Arrow batch. The common
// top 20 levels get a bounded fast path, deeper books still parse in full.
type LevelMemo = [Option<(usize, Decimal, Decimal)>; 20];

fn decode_side(
    array: &dyn Array,
    rows: std::ops::Range<usize>,
    px_col: usize,
    sz_col: usize,
    n_col: usize,
    control: &DecodeControl,
    memo: &mut LevelMemo,
) -> Result<Vec<Level>, &'static str> {
    let valid = |a: &dyn Array| {
        a.nulls()
            .is_none_or(|mask| mask.slice(rows.start, rows.len()).null_count() == 0)
    };
    let lvls = array
        .as_any()
        .downcast_ref::<StructArray>()
        .filter(|a| valid(*a))
        .ok_or("each level must be a struct")?;
    let px = lvls
        .column(px_col)
        .as_any()
        .downcast_ref::<StringArray>()
        .filter(|a| valid(*a))
        .ok_or("px must be a decimal string")?;
    let sz = lvls
        .column(sz_col)
        .as_any()
        .downcast_ref::<StringArray>()
        .filter(|a| valid(*a))
        .ok_or("sz must be a decimal string")?;
    let n = lvls
        .column(n_col)
        .as_any()
        .downcast_ref::<Int32Array>()
        .filter(|a| valid(*a))
        .ok_or("n must be an int32")?;
    let mut out = Vec::with_capacity(rows.len());
    for (depth, row) in rows.enumerate() {
        if depth > 0 && depth.is_multiple_of(1024) {
            control.check().map_err(|_| "cancelled")?;
        }
        // Reuse only fully parsed, byte-identical strings. Order count is
        // independent and must always be read from the current row.
        let (price, size) = match memo.get(depth) {
            Some(Some((i, price, size)))
                if px.value(row) == px.value(*i) && sz.value(row) == sz.value(*i) =>
            {
                (*price, *size)
            }
            _ => {
                let price = decimal(px.value(row)).map_err(|_| "invalid px decimal")?;
                let size = decimal(sz.value(row)).map_err(|_| "invalid sz decimal")?;
                if let Some(slot) = memo.get_mut(depth) {
                    *slot = Some((row, price, size));
                }
                (price, size)
            }
        };
        out.push(Level {
            px: price,
            sz: size,
            n: n.value(row),
        });
    }
    Ok(out)
}

fn decode_nautilus_side(
    array: &dyn Array,
    rows: std::ops::Range<usize>,
    px_col: usize,
    sz_col: usize,
    count_col: usize,
    control: &DecodeControl,
) -> Result<Vec<Level>, &'static str> {
    let valid = |a: &dyn Array| {
        a.nulls()
            .is_none_or(|mask| mask.slice(rows.start, rows.len()).null_count() == 0)
    };
    let lvls = array
        .as_any()
        .downcast_ref::<StructArray>()
        .filter(|a| valid(*a))
        .ok_or("each depth level must be a struct")?;
    let px = lvls
        .column(px_col)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .filter(|a| valid(*a))
        .ok_or("depth price must be Decimal128(38, 16)")?;
    let sz = lvls
        .column(sz_col)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .filter(|a| valid(*a))
        .ok_or("depth size must be Decimal128(38, 16)")?;
    let count = lvls
        .column(count_col)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .filter(|a| valid(*a))
        .ok_or("depth count must be UInt32")?;
    let mut out = Vec::with_capacity(rows.len());
    for (depth, row) in rows.enumerate() {
        if depth > 0 && depth.is_multiple_of(1024) {
            control.check().map_err(|_| "cancelled")?;
        }
        let px_dec =
            Decimal::try_from_i128_with_scale(px.value(row), 16).map_err(|_| "invalid px")?;
        let sz_dec =
            Decimal::try_from_i128_with_scale(sz.value(row), 16).map_err(|_| "invalid sz")?;
        let n = i32::try_from(count.value(row)).map_err(|_| "order count overflows i32")?;
        out.push(Level {
            px: px_dec,
            sz: sz_dec,
            n,
        });
    }
    Ok(out)
}

#[derive(Clone, Copy)]
enum RowCols {
    Quotes {
        time: usize,
        bid_px: usize,
        ask_px: usize,
        bid_sz: usize,
        ask_sz: usize,
    },
    Trades {
        time: usize,
        tid: usize,
        px: usize,
        sz: usize,
        side: usize,
    },
    NautilusTrades {
        ts_event: usize,
        tid: usize,
        px: usize,
        sz: usize,
        side: usize,
        side_is_dict: bool,
    },
    Bars {
        t: usize,
        t_end: usize,
        ts_visible: usize,
        closed: usize,
        o: usize,
        h: usize,
        l: usize,
        c: usize,
        v: usize,
    },
}

pub(crate) struct Rows {
    reader: ParquetRecordBatchReader,
    cols: RowCols,
    batch: Option<RecordBatch>,
    offset: usize,
}
pub(crate) struct Row<'a>(&'a RecordBatch, usize, RowCols);

fn select_bar_row_groups(metadata: &ArrowReaderMetadata, from: u64, to: u64) -> Vec<usize> {
    let pq = metadata.metadata();
    let cols = pq.file_metadata().schema_descr().columns();
    let vis_leaf = cols.iter().position(|c| c.name() == "ts_visible");
    let end_leaf = cols.iter().position(|c| c.name() == "T");
    let stats: Vec<_> = pq
        .row_groups()
        .iter()
        .map(|rg| {
            let stat_u64 = |leaf: Option<usize>| {
                leaf.and_then(|idx| match rg.column(idx).statistics()? {
                    Statistics::Int64(s) => Some((
                        u64::try_from(*s.min_opt()?).ok()?,
                        u64::try_from(*s.max_opt()?).ok()?,
                    )),
                    _ => None,
                })
            };
            (stat_u64(vis_leaf), stat_u64(end_leaf))
        })
        .collect();
    let (mut selected, mut seen, mut prev_vis_max, mut prev_end_max) = (
        Vec::with_capacity(stats.len()),
        false,
        None::<u64>,
        None::<u64>,
    );
    for (idx, &(vis, end)) in stats.iter().enumerate() {
        let (Some((vmin, vmax)), Some((emin, emax))) = (vis, end) else {
            selected.push(idx);
            seen = true;
            continue;
        };
        let mono_v = prev_vis_max.is_none_or(|pm| vmin >= pm);
        let mono_e = prev_end_max.is_none_or(|pm| emin >= pm);
        prev_vis_max = Some(prev_vis_max.map_or(vmax, |pm| pm.max(vmax)));
        prev_end_max = Some(prev_end_max.map_or(emax, |pm| pm.max(emax)));
        if vmax < from && mono_v && !seen {
            continue;
        }
        if emin >= to
            && mono_e
            && !stats[idx + 1..]
                .iter()
                .any(|&(_, b)| b.is_none_or(|(lm, _)| lm < emax))
        {
            continue;
        }
        selected.push(idx);
        seen = true;
    }
    selected
}

impl Rows {
    pub fn open(path: &Path, source: Source, from: i64, to: i64) -> Result<Self, ReplayError> {
        let file = File::open(path)?;
        let metadata = ArrowReaderMetadata::load(&file, Default::default())?;
        let schema = metadata.schema();
        let col = |name: &str, dtype: DataType| -> Result<usize, ReplayError> {
            let mut m = schema
                .fields
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name() == name);
            match (m.next(), m.next()) {
                (Some((i, f)), None) if *f.data_type() == dtype => Ok(i),
                _ => Err(invalid(format!("invalid {name} column"))),
            }
        };
        use DataType::{Boolean, Int64, Utf8};
        let cols = match source {
            Source::Quotes => RowCols::Quotes {
                time: col("time", Int64)?,
                bid_px: col("bid_px", Utf8)?,
                ask_px: col("ask_px", Utf8)?,
                bid_sz: col("bid_sz", Utf8)?,
                ask_sz: col("ask_sz", Utf8)?,
            },
            Source::Trades => {
                let find_field = |name: &str| {
                    let mut m = schema
                        .fields
                        .iter()
                        .enumerate()
                        .filter(|(_, f)| f.name() == name);
                    match (m.next(), m.next()) {
                        (Some(pair), None) => Some(pair),
                        _ => None,
                    }
                };
                let is_nautilus_side = |ty: &DataType| match ty {
                    DataType::Dictionary(k, v) => {
                        matches!(k.as_ref(), DataType::Int8) && matches!(v.as_ref(), Utf8)
                    }
                    Utf8 => true,
                    _ => false,
                };
                if let (
                    Some((ts_event, tf)),
                    Some((tid, tidf)),
                    Some((px, pxf)),
                    Some((sz, szf)),
                    Some((side, sf)),
                ) = (
                    find_field("ts_event"),
                    find_field("trade_id"),
                    find_field("price"),
                    find_field("size"),
                    find_field("aggressor_side"),
                ) && is_nautilus_timestamp(tf.data_type())
                    && *tidf.data_type() == Utf8
                    && is_nautilus_decimal(pxf.data_type())
                    && is_nautilus_decimal(szf.data_type())
                    && is_nautilus_side(sf.data_type())
                {
                    RowCols::NautilusTrades {
                        ts_event,
                        tid,
                        px,
                        sz,
                        side,
                        side_is_dict: matches!(sf.data_type(), DataType::Dictionary(_, _)),
                    }
                } else {
                    RowCols::Trades {
                        time: col("time", Int64)?,
                        tid: col("tid", Utf8)?,
                        px: col("px", Utf8)?,
                        sz: col("sz", Utf8)?,
                        side: col("side", Utf8)?,
                    }
                }
            }
            Source::Bars => RowCols::Bars {
                t: col("t", Int64)?,
                t_end: col("T", Int64)?,
                ts_visible: col("ts_visible", Int64)?,
                closed: col("closed", Boolean)?,
                o: col("o", Utf8)?,
                h: col("h", Utf8)?,
                l: col("l", Utf8)?,
                c: col("c", Utf8)?,
                v: col("v", Utf8)?,
            },
            _ => return Err(invalid("invalid source")),
        };
        let selected_rgs = if from < 0 || to <= from {
            (0..metadata.metadata().num_row_groups()).collect()
        } else if source == Source::Bars {
            select_bar_row_groups(&metadata, from as u64, to as u64)
        } else if matches!(cols, RowCols::NautilusTrades { .. }) {
            select_row_groups(
                &metadata,
                "ts_event",
                (from as u64).saturating_mul(1_000_000),
                (to as u64).saturating_mul(1_000_000),
            )
            .0
        } else {
            select_row_groups(&metadata, "time", from as u64, to as u64).0
        };
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata)
            .with_row_groups(selected_rgs)
            .with_batch_size(BATCH_SIZE)
            .build()?;
        Ok(Self {
            reader,
            cols,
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
        Ok(Some(Row(
            self.batch.as_ref().unwrap(),
            self.offset - 1,
            self.cols,
        )))
    }
}

impl Row<'_> {
    fn col_idx(&self, k: &str) -> Result<usize, ReplayError> {
        match (self.2, k) {
            (
                RowCols::Quotes { time, .. }
                | RowCols::Trades { time, .. }
                | RowCols::NautilusTrades { ts_event: time, .. },
                "time",
            ) => Ok(time),
            (RowCols::Quotes { bid_px, .. }, "bid_px") => Ok(bid_px),
            (RowCols::Quotes { ask_px, .. }, "ask_px") => Ok(ask_px),
            (RowCols::Quotes { bid_sz, .. }, "bid_sz") => Ok(bid_sz),
            (RowCols::Quotes { ask_sz, .. }, "ask_sz") => Ok(ask_sz),
            (RowCols::Trades { tid, .. } | RowCols::NautilusTrades { tid, .. }, "tid") => Ok(tid),
            (RowCols::Trades { px, .. } | RowCols::NautilusTrades { px, .. }, "px") => Ok(px),
            (RowCols::Trades { sz, .. } | RowCols::NautilusTrades { sz, .. }, "sz") => Ok(sz),
            (RowCols::Trades { side, .. } | RowCols::NautilusTrades { side, .. }, "side") => {
                Ok(side)
            }
            (RowCols::Bars { t, .. }, "t") => Ok(t),
            (RowCols::Bars { t_end, .. }, "T") => Ok(t_end),
            (RowCols::Bars { ts_visible, .. }, "ts_visible") => Ok(ts_visible),
            (RowCols::Bars { closed, .. }, "closed") => Ok(closed),
            (RowCols::Bars { o, .. }, "o") => Ok(o),
            (RowCols::Bars { h, .. }, "h") => Ok(h),
            (RowCols::Bars { l, .. }, "l") => Ok(l),
            (RowCols::Bars { c, .. }, "c") => Ok(c),
            (RowCols::Bars { v, .. }, "v") => Ok(v),
            _ => Err(invalid(format!("missing {k}"))),
        }
    }
    fn get<T: Array + 'static>(&self, k: &str) -> Result<&T, ReplayError> {
        let idx = self.col_idx(k)?;
        self.0
            .column(idx)
            .as_any()
            .downcast_ref::<T>()
            .filter(|a| a.is_valid(self.1))
            .ok_or_else(|| invalid(format!("missing {k}")))
    }
    pub fn time(&self, k: &str) -> Result<i64, ReplayError> {
        if matches!(self.2, RowCols::NautilusTrades { .. }) && k == "time" {
            let ns = self.get::<TimestampNanosecondArray>(k)?.value(self.1);
            if ns < 0 {
                return Err(invalid("negative ts_event"));
            }
            return Ok(ns / 1_000_000);
        }
        Ok(self.get::<Int64Array>(k)?.value(self.1))
    }
    pub fn closed(&self) -> Result<bool, ReplayError> {
        Ok(self.get::<BooleanArray>("closed")?.value(self.1))
    }
    pub fn text(&self, k: &str) -> Result<&str, ReplayError> {
        if let RowCols::NautilusTrades { side_is_dict, .. } = self.2
            && k == "side"
        {
            let raw = if side_is_dict {
                let dict = self.get::<DictionaryArray<Int8Type>>(k)?;
                let key = dict.keys().value(self.1);
                let values = dict
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| invalid("invalid aggressor_side dictionary"))?;
                let idx =
                    usize::try_from(key).map_err(|_| invalid("invalid aggressor_side key"))?;
                if idx >= values.len() || !values.is_valid(idx) {
                    return Err(invalid("invalid aggressor_side dictionary entry"));
                }
                values.value(idx)
            } else {
                self.get::<StringArray>(k)?.value(self.1)
            };
            return match raw {
                "BUY" | "BUYER" | "B" => Ok("B"),
                "SELL" | "SELLER" | "A" => Ok("A"),
                _ => Err(invalid("invalid aggressor_side")),
            };
        }
        Ok(self.get::<StringArray>(k)?.value(self.1))
    }
    pub fn decimal(&self, k: &str) -> Result<Decimal, ReplayError> {
        if matches!(self.2, RowCols::NautilusTrades { .. }) && matches!(k, "px" | "sz") {
            let raw = self.get::<Decimal128Array>(k)?.value(self.1);
            return Decimal::try_from_i128_with_scale(raw, 16)
                .map_err(|_| invalid("invalid trade decimal"));
        }
        decimal(self.text(k)?).map_err(invalid)
    }
}

fn decimal(s: &str) -> Result<Decimal, &'static str> {
    if !s.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err("expected decimal string");
    }
    Decimal::from_str_exact(s).map_err(|_| "invalid decimal")
}
