// SPDX-License-Identifier: LGPL-3.0-or-later
use std::{fmt::Write, fs::File, path::Path, sync::Arc};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use nautilus_model::data::Data;
use parquet::arrow::ArrowWriter;
use velo_backtest::data::{
    Frame, HistoricalDataDecoder, Level, ReplayError, ReplayReader, default_decoder_for_venue,
};
use velo_backtest::replay::StreamingDataBatcher;

type FixtureLevel = (&'static str, &'static str, i32);
type FixtureRow = (i64, &'static [FixtureLevel], &'static [FixtureLevel]);
type RejectedFrame<'a> = (&'static str, u64, &'a [FixtureLevel], &'a [FixtureLevel]);

const BIDS: &[FixtureLevel] = &[("2307.00", "0.01000", 2), ("2306.9", "0.00001", 1)];
const ASKS: &[FixtureLevel] = &[("2310.0", "1.23456", 5), ("2310.1", "0.00002", 0)];
const ROWS: &[FixtureRow] = &[
    (999, BIDS, ASKS),
    (1000, BIDS, ASKS),
    (1000, &[("2308.5", "3.00000", 7)], ASKS),
    (1001, BIDS, &[("2307.0", "4.00100", 3)]),
    (1002, BIDS, ASKS),
];

fn write_fixture(path: &Path) {
    write_rows(path, ROWS);
}

fn write_rows(path: &Path, rows: &[FixtureRow]) {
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

#[test]
fn l2_reuse_preserves_scale_and_counts_and_stops_at_batch_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memo.parquet");
    let mut rows = vec![ROWS[1]; 1024];
    rows[1].1 = &[("2307.00", "0.01000", -1)];
    rows[2].1 = &[("2307.0", "0.0100", 3)];
    rows.push((1001, &[("2308.0", "2", 7)], ASKS));
    rows.push((1002, &[("2308.0", "2x", 7)], ASKS));
    write_rows(&path, &rows);
    let mut reader = ReplayReader::open(&path, 1000, 1003).unwrap();
    let decoder = default_decoder_for_venue("HYPERLIQUID".into()).unwrap();
    for (i, (_, bids, asks)) in rows[..1025].iter().enumerate() {
        let frame = reader.next_frame().unwrap().unwrap();
        assert_eq!(frame.levels, [levels(bids), levels(asks)]);
        if i == 1 {
            assert!(
                decoder
                    .decode_frame(&frame)
                    .unwrap_err()
                    .to_string()
                    .contains("negative order count")
            );
        }
        if i == 2 {
            assert_eq!(frame.levels[0][0].px.scale(), 1);
            assert_eq!(frame.levels[0][0].sz.scale(), 4);
        }
    }
    assert!(matches!(
        reader.next_frame(),
        Err(ReplayError::Row { sequence: 1026, .. })
    ));
}

fn record_event(out: &mut String, event: Data) {
    match event {
        Data::BookDeltas(book) => {
            writeln!(
                out,
                "book {} seq={} flags={} event={} init={} count={}",
                book.instrument_id,
                book.sequence,
                book.flags,
                book.ts_event,
                book.ts_init,
                book.deltas.len(),
            )
            .unwrap();
            for delta in book.deltas {
                let order = delta.order;
                writeln!(
                    out,
                    "  {} {:?} {:?} px={} sz={} id={} seq={} flags={} event={} init={}",
                    delta.instrument_id,
                    delta.action,
                    order.side,
                    order.price,
                    order.size,
                    order.order_id,
                    delta.sequence,
                    delta.flags,
                    delta.ts_event,
                    delta.ts_init,
                )
                .unwrap();
            }
        }
        Data::Quote(quote) => writeln!(
            out,
            "quote {} bid={}@{} ask={}@{} event={} init={}",
            quote.instrument_id,
            quote.bid_size,
            quote.bid_price,
            quote.ask_size,
            quote.ask_price,
            quote.ts_event,
            quote.ts_init,
        )
        .unwrap(),
        other => panic!("unexpected data in historical batch: {other:?}"),
    }
}

fn levels(side: &[FixtureLevel]) -> Vec<Level> {
    side.iter()
        .map(|&(px, sz, n)| Level {
            px: px.parse().unwrap(),
            sz: sz.parse().unwrap(),
            n,
        })
        .collect()
}

fn record_rejections(out: &mut String, decoder: &dyn HistoricalDataDecoder) {
    let cases: &[RejectedFrame<'_>] = &[
        ("missing bid", 1000, &[], ASKS),
        ("missing ask", 1000, BIDS, &[]),
        ("crossed", 1000, BIDS, &[("2306.9", "1.0", 1)]),
        ("bid order", 1000, &[BIDS[1], BIDS[0]], ASKS),
        ("ask order", 1000, BIDS, &[ASKS[1], ASKS[0]]),
        ("duplicate price", 1000, &[BIDS[0], BIDS[0]], ASKS),
        ("price precision", 1000, &[("2307.01", "1.0", 1)], ASKS),
        ("size precision", 1000, &[("2307.0", "0.000001", 1)], ASKS),
        ("zero size", 1000, &[("2307.0", "0", 1)], ASKS),
        ("negative count", 1000, &[("2307.0", "1.0", -1)], ASKS),
        ("timestamp overflow", 18_446_744_073_710, BIDS, ASKS),
        (
            "bbo price range",
            1000,
            &[("79228162514264337593543950335", "1", 1)],
            ASKS,
        ),
        (
            "deeper size range",
            1000,
            &[BIDS[0], ("2306.9", "79228162514264337593543950335", 1)],
            ASKS,
        ),
    ];
    for (label, time_ms, bids, asks) in cases.iter().copied() {
        let error = decoder
            .decode_frame(&Frame {
                sequence: 7,
                time_ms,
                levels: [levels(bids), levels(asks)],
            })
            .unwrap_err();
        assert!(matches!(error, ReplayError::Row { sequence: 7, .. }));
        writeln!(out, "{label}: {error}").unwrap();
    }
}

#[test]
fn historical_parquet_matches_pre_split_decoder() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("l2.parquet");
    write_fixture(&path);
    let reader = ReplayReader::open(&path, 1000, 1002).unwrap();
    let decoder = default_decoder_for_venue("HYPERLIQUID".into()).unwrap();
    let mut batcher = StreamingDataBatcher::new(reader, decoder, 2);
    let mut out = String::new();
    while let Some(batch) = batcher.next_batch().unwrap() {
        writeln!(
            out,
            "batch frames={} first_ms={} last_ms={} last_seq={}",
            batch.frames, batch.first_time_ms, batch.last_time_ms, batch.last_sequence,
        )
        .unwrap();
        for event in batch.data {
            record_event(&mut out, event);
        }
    }
    record_rejections(&mut out, batcher.decoder().as_ref());
    // Original c12cff32 golden layout with prices shifted down by 40,000
    // to keep one decimal while respecting the perpetual five-digit limit.
    assert_eq!(
        out,
        include_str!("fixtures/historical_decoder_baseline.txt")
    );
}

#[test]
fn incremental_l2_stream_yields_ordered_pairs_to_the_host() {
    use velo_backtest::replay::BacktestDataStream;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("l2.parquet");
    write_fixture(&path);
    let reader = ReplayReader::open(&path, 1000, 1002).unwrap();
    let decoder = default_decoder_for_venue("HYPERLIQUID".into()).unwrap();
    let mut batcher = StreamingDataBatcher::new_incremental(reader, decoder, 1);
    // Sequence 1 precedes the window. The two rows at t=1000 are distinct.
    let mut sequence = 2;
    let mut batches = Vec::new();
    while let Some(host) = BacktestDataStream::next_batch(&mut batcher).unwrap() {
        batches.push((host.first_time_ms, host.last_time_ms, host.frames));
        assert_eq!(host.quote_frames.len(), host.frames as usize);
        assert_eq!(host.data.len(), 2 * host.quote_frames.len());
        for (pair, key) in host.data.as_chunks::<2>().0.iter().zip(host.quote_frames) {
            let [Data::BookDeltas(book), Data::Quote(quote)] = pair else {
                panic!("expected book deltas followed by a quote");
            };
            assert_eq!(key, (book.instrument_id, book.sequence));
            assert_eq!(key, (quote.instrument_id, sequence));
            sequence += 1;
        }
    }
    assert_eq!(sequence, 5);
    assert_eq!(batches, [(1000, 1000, 2), (1001, 1001, 1)]);
}

#[test]
fn l2_batch_budget_includes_paired_quote_keys() {
    use std::sync::atomic::AtomicBool;
    use velo_backtest::data::DecodeControl;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("l2.parquet");
    write_fixture(&path);
    // An empty window isolates the up-front vector reservation from book depth.
    let reader = ReplayReader::open(&path, 1000, 1000)
        .unwrap()
        .with_control(DecodeControl::new(
            Arc::new(AtomicBool::new(false)),
            2 * size_of::<Data>(),
        ));
    let decoder = default_decoder_for_venue("HYPERLIQUID".into()).unwrap();
    let mut batcher = StreamingDataBatcher::new_incremental(reader, decoder, 1);
    let err = batcher.next_batch().unwrap_err();
    assert!(err.to_string().contains("memory budget"));
}
