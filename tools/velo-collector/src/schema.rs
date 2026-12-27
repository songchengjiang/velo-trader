//! Exact NautilusTrader 0.69.0 Arrow schemas and RecordBatch builders.
//!
//! Emits byte-compatible `OrderBookDepth` and `TradeTick` Parquet batches using only
//! Apache Arrow crates, with zero `nautilus-*` dependencies.

use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result};
use arrow_array::{
    ArrayRef, Decimal128Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampNanosecondArray, UInt8Array, UInt32Array, UInt64Array,
    builder::StringDictionaryBuilder, types::Int8Type,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use parquet::{
    basic::{Compression, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties},
};

use crate::validate::{ValidatedBook, ValidatedLevel, ValidatedTrade};

pub const FIXED_DECIMAL_PRECISION: u8 = 38;
pub const FIXED_DECIMAL_SCALE: i8 = 16;
pub const RECORD_FLAG_SNAPSHOT: u8 = 32;
pub const PARQUET_ROW_GROUP_ROWS: usize = 1024;

pub const KEY_TYPE_NAME: &str = "type_name";
pub const KEY_INSTRUMENT_ID: &str = "instrument_id";
pub const KEY_PRICE_PRECISION: &str = "price_precision";
pub const KEY_SIZE_PRECISION: &str = "size_precision";
pub const KEY_IDENTIFIER: &str = "identifier";

pub fn fixed_decimal_data_type() -> DataType {
    DataType::Decimal128(FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE)
}

pub fn timestamp_data_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

pub fn enum_dictionary_data_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))
}

fn depth_level_fields() -> Fields {
    vec![
        Field::new("price", fixed_decimal_data_type(), false),
        Field::new("size", fixed_decimal_data_type(), false),
        Field::new("count", DataType::UInt32, false),
        Field::new("order_id", DataType::UInt64, false),
    ]
    .into()
}

fn depth_side_data_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(depth_level_fields()),
        false,
    )))
}

fn base_metadata(
    type_name: &str,
    instrument_id: &str,
    price_precision: u8,
    size_precision: u8,
) -> HashMap<String, String> {
    HashMap::from([
        (KEY_TYPE_NAME.to_owned(), type_name.to_owned()),
        (KEY_INSTRUMENT_ID.to_owned(), instrument_id.to_owned()),
        (KEY_PRICE_PRECISION.to_owned(), price_precision.to_string()),
        (KEY_SIZE_PRECISION.to_owned(), size_precision.to_string()),
    ])
}

/// Exact match to `nautilus_serialization::arrow::depth::OrderBookDepth::get_schema`.
pub fn order_book_depth_schema(
    instrument_id: &str,
    price_precision: u8,
    size_precision: u8,
) -> Arc<Schema> {
    let fields = vec![
        Field::new("bids", depth_side_data_type(), false),
        Field::new("asks", depth_side_data_type(), false),
        Field::new("flags", DataType::UInt8, false),
        Field::new("sequence", DataType::UInt64, false),
        Field::new("ts_event", timestamp_data_type(), false),
        Field::new("ts_init", timestamp_data_type(), false),
        Field::new(KEY_IDENTIFIER, DataType::Utf8, true),
    ];
    Arc::new(Schema::new_with_metadata(
        fields,
        base_metadata(
            "OrderBookDepth",
            instrument_id,
            price_precision,
            size_precision,
        ),
    ))
}

/// Exact match to `nautilus_serialization::arrow::trade::TradeTick::get_schema`.
pub fn trade_tick_schema(
    instrument_id: &str,
    price_precision: u8,
    size_precision: u8,
) -> Arc<Schema> {
    let fields = vec![
        Field::new("price", fixed_decimal_data_type(), false),
        Field::new("size", fixed_decimal_data_type(), false),
        Field::new("aggressor_side", enum_dictionary_data_type(), false),
        Field::new("trade_id", DataType::Utf8, false),
        Field::new("ts_event", timestamp_data_type(), false),
        Field::new("ts_init", timestamp_data_type(), false),
        Field::new(KEY_IDENTIFIER, DataType::Utf8, true),
    ];
    Arc::new(Schema::new_with_metadata(
        fields,
        base_metadata("TradeTick", instrument_id, price_precision, size_precision),
    ))
}

pub fn parquet_writer_properties() -> Result<WriterProperties> {
    let zstd = ZstdLevel::try_new(3).context("invalid zstd level")?;
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd))
        .set_max_row_group_row_count(Some(PARQUET_ROW_GROUP_ROWS))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build())
}

fn build_side_list<'a>(sides: impl Iterator<Item = &'a [ValidatedLevel]>) -> Result<ListArray> {
    let mut prices = Vec::new();
    let mut sizes = Vec::new();
    let mut counts = Vec::new();
    let mut order_ids = Vec::new();
    let mut offsets = vec![0i32];

    for side in sides {
        for lvl in side {
            prices.push(lvl.price_i128);
            sizes.push(lvl.size_i128);
            counts.push(lvl.count);
            order_ids.push(0u64);
        }
        offsets.push(i32::try_from(prices.len()).context("depth list offset overflow")?);
    }

    let fields = depth_level_fields();
    let price_arr = Decimal128Array::from(prices)
        .with_precision_and_scale(FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE)?;
    let size_arr = Decimal128Array::from(sizes)
        .with_precision_and_scale(FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE)?;
    let count_arr = UInt32Array::from(counts);
    let oid_arr = UInt64Array::from(order_ids);

    let struct_arr = StructArray::try_new(
        fields.clone(),
        vec![
            Arc::new(price_arr) as ArrayRef,
            Arc::new(size_arr) as ArrayRef,
            Arc::new(count_arr) as ArrayRef,
            Arc::new(oid_arr) as ArrayRef,
        ],
        None,
    )?;

    Ok(ListArray::try_new(
        Arc::new(Field::new("item", DataType::Struct(fields), false)),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(struct_arr),
        None,
    )?)
}

pub fn build_depth_batch(
    schema: Arc<Schema>,
    instrument_id: &str,
    rows: &[ValidatedBook],
) -> Result<RecordBatch> {
    let bids = build_side_list(rows.iter().map(|r| r.bids.as_slice()))?;
    let asks = build_side_list(rows.iter().map(|r| r.asks.as_slice()))?;
    let flags = UInt8Array::from(vec![RECORD_FLAG_SNAPSHOT; rows.len()]);
    let sequence = UInt64Array::from_iter_values(rows.iter().map(|r| r.sequence));
    let ts_ns: Vec<i64> = rows
        .iter()
        .map(|r| i64::try_from(r.time_ms * 1_000_000).context("ts overflow"))
        .collect::<Result<_>>()?;
    let ts_event = TimestampNanosecondArray::from(ts_ns.clone()).with_timezone("UTC");
    let ts_init = TimestampNanosecondArray::from(ts_ns).with_timezone("UTC");
    let identifier = StringArray::from_iter_values(std::iter::repeat_n(instrument_id, rows.len()));

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(bids),
            Arc::new(asks),
            Arc::new(flags),
            Arc::new(sequence),
            Arc::new(ts_event),
            Arc::new(ts_init),
            Arc::new(identifier),
        ],
    )?)
}

pub fn build_trade_batch(
    schema: Arc<Schema>,
    instrument_id: &str,
    rows: &[ValidatedTrade],
) -> Result<RecordBatch> {
    let prices = Decimal128Array::from_iter_values(rows.iter().map(|r| r.price_i128))
        .with_precision_and_scale(FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE)?;
    let sizes = Decimal128Array::from_iter_values(rows.iter().map(|r| r.size_i128))
        .with_precision_and_scale(FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE)?;
    let mut side_builder = StringDictionaryBuilder::<Int8Type>::new();
    for r in rows {
        side_builder.append_value(r.side.as_nautilus_str());
    }
    let sides = side_builder.finish();
    let trade_ids = StringArray::from_iter_values(rows.iter().map(|r| r.trade_id.as_str()));
    let ts_ns: Vec<i64> = rows
        .iter()
        .map(|r| i64::try_from(r.time_ms * 1_000_000).context("ts overflow"))
        .collect::<Result<_>>()?;
    let ts_event = TimestampNanosecondArray::from(ts_ns.clone()).with_timezone("UTC");
    let ts_init = TimestampNanosecondArray::from(ts_ns).with_timezone("UTC");
    let identifier = StringArray::from_iter_values(std::iter::repeat_n(instrument_id, rows.len()));

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(prices),
            Arc::new(sizes),
            Arc::new(sides),
            Arc::new(trade_ids),
            Arc::new(ts_event),
            Arc::new(ts_init),
            Arc::new(identifier),
        ],
    )?)
}
