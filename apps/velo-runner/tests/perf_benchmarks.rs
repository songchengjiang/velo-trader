//! PR 5 reproducible `--release` benchmark suite and `strategy_wire` v2 wire/I/O verification.
//!
//! Fast wire-invariant tests run under normal `cargo test --locked -p velo-runner --test perf_benchmarks`.
//! Heavy 100k-frame L2 backtest and 20k-callback `strategy_wire` v2 latency benchmarks are marked
//! `#[ignore]` and run via:
//!
//! ```text
//! cargo build --release --locked --workspace --bins
//! cargo test --release --locked -p velo-runner --test perf_benchmarks -- --ignored --nocapture
//! ```

use std::{
    collections::{BTreeMap, VecDeque},
    env, fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    pin::Pin,
    process::{Command, Stdio},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    thread,
    time::{Duration, Instant},
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use nautilus_common::cache::Cache;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, ReadBuf, ReadHalf, WriteHalf},
    process::{Child, Command as TokioCommand},
    sync::watch,
    time::timeout,
};
use velo_command::{
    ipc::{Endpoint, LocalConnection, LocalListener},
    protocol::{Environment, ReplayState},
    strategy::{
        SIMULATED_PENDING_TRADES, STRATEGY_PENDING_TRADES_ENV, StrategyExecutionEvent,
        StrategyMarketCallbacks, StrategyQueryResult, StrategyState, StrategyStatus,
        StrategyTradeResult,
    },
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, BOOK_DELTA_BYTES, BOOK_DELTAS_HEADER_BYTES,
        MAX_WIRE_FRAME_BYTES, QUOTE_PAYLOAD_BYTES, RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST,
        STRATEGY_ENDPOINT_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV, SyncWireReader,
        SyncWireWriter, WIRE_HEADER_BYTES, WIRE_TOKEN_BYTES, WireContext, WireError, WireReply,
        WireRequest, build_bar_type_table, encode_reply_frame, encode_request_frame,
        encode_token_hex,
    },
};
use velo_engine_core::{
    backtest_host::{
        BACKTEST_CHUNK_FRAMES, BacktestHostHandle, BacktestRunConfig, BacktestRunMode,
        MountedBacktestStrategy, MountedHandler,
    },
    backtest_strategy_core::{
        BacktestCallbackOutcome, BacktestStrategyCore, answer_backtest_query, bounded_message,
    },
    bridge::{
        BacktestCommandRejection, BacktestStepHandler, BacktestStepInput, BacktestStepOutput,
        BridgeSubscriptions, BridgeTelemetry, BufferedStrategyCommand,
    },
    risk_gate::RiskAdmissionGate,
    strategy_staging::stage_strategy_file,
};
use velo_replay::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder};
use velo_runner::replay_source::{ReplayBacktestSource, hyperliquid_simulated_venue_spec};

fn runner_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velo-runner"))
}

fn btc_instrument_id() -> InstrumentId {
    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
}

fn sample_quote(inst: InstrumentId, seq: u64) -> QuoteTick {
    let bid_px = 50_000.0 + ((seq % 200) as f64) * 0.5;
    let ask_px = bid_px + 0.5;
    QuoteTick::new(
        inst,
        Price::from(format!("{bid_px:.1}").as_str()),
        Price::from(format!("{ask_px:.1}").as_str()),
        Quantity::from("1.25000"),
        Quantity::from("1.50000"),
        (1_704_083_260_000_000_000u64 + seq * 100_000_000).into(),
        (1_704_083_260_000_000_000u64 + seq * 100_000_000).into(),
    )
}

fn sample_book_deltas(inst: InstrumentId, delta_count: usize, seq: u64) -> OrderBookDeltas {
    let ts = 1_704_083_260_000_000_000u64 + seq * 100_000_000;
    let mut deltas = Vec::with_capacity(delta_count);
    for idx in 0..delta_count {
        let side = if idx % 2 == 0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let level = (idx / 2) as f64;
        let px = if side == OrderSide::Buy {
            50_000.0 - level * 0.5
        } else {
            50_000.5 + level * 0.5
        };
        let flags = if idx + 1 == delta_count {
            RecordFlag::F_LAST as u8
        } else {
            0
        };
        deltas.push(OrderBookDelta::new(
            inst,
            BookAction::Add,
            BookOrder::new(
                side,
                Price::from(format!("{px:.1}").as_str()),
                Quantity::from("1.00000"),
                (idx as u64) + 1,
            ),
            flags,
            seq * (delta_count as u64 + 1) + (idx as u64) + 1,
            ts.into(),
            ts.into(),
        ));
    }
    OrderBookDeltas::new(inst, deltas)
}

/// Generates a deterministic multi-level Hyperliquid BTC L2 Parquet file in Arrow batches.
///
/// Each frame has `levels_per_side` bids (descending) and `levels_per_side` asks (ascending),
/// i.e. `2 * levels_per_side` book levels per frame (20 levels when `levels_per_side = 10`).
fn write_deterministic_l2_parquet(
    path: &Path,
    frame_count: usize,
    levels_per_side: usize,
    t0: i64,
) {
    const BATCH_ROWS: usize = 10_000;
    let mut writer: Option<ArrowWriter<fs::File>> = None;

    let mut row_idx = 0usize;
    while row_idx < frame_count {
        let chunk = (frame_count - row_idx).min(BATCH_ROWS);
        let mut times = Vec::with_capacity(chunk);
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            chunk * 2 * levels_per_side,
        )));

        // Pre-format reusable price/size templates per tick step to keep generation fast.
        for offset in 0..chunk {
            let i = row_idx + offset;
            times.push(t0 + (i as i64) * 100);
            // Deterministic sawtooth wave around 50,000.0 (period 1,000 frames, +-100.0 USD)
            let phase = (i % 1_000) as i64;
            let wave = if phase < 500 { phase } else { 1_000 - phase };
            let mid_tenths: i64 = 500_000 + (wave - 250) * 4; // 49,900.0 .. 50,100.0 in 0.1 steps

            // Bids side (index 0): descending from best bid
            {
                let sides = levels.values();
                for lvl in 0..levels_per_side {
                    let px_tenths = mid_tenths - 5 - (lvl as i64) * 5;
                    let px_str = format!("{}.{}", px_tenths / 10, (px_tenths % 10).abs());
                    let sz_str = format!("{}.00000", 2 + (lvl % 5));
                    let entry = sides.values();
                    entry
                        .field_builder::<StringBuilder>(0)
                        .unwrap()
                        .append_value(&px_str);
                    entry
                        .field_builder::<StringBuilder>(1)
                        .unwrap()
                        .append_value(&sz_str);
                    entry
                        .field_builder::<Int32Builder>(2)
                        .unwrap()
                        .append_value(1 + (lvl as i32));
                    entry.append(true);
                }
                sides.append(true);
            }

            // Asks side (index 1): ascending from best ask
            {
                let sides = levels.values();
                for lvl in 0..levels_per_side {
                    let px_tenths = mid_tenths + 5 + (lvl as i64) * 5;
                    let px_str = format!("{}.{}", px_tenths / 10, (px_tenths % 10).abs());
                    let sz_str = format!("{}.00000", 2 + ((lvl + 1) % 5));
                    let entry = sides.values();
                    entry
                        .field_builder::<StringBuilder>(0)
                        .unwrap()
                        .append_value(&px_str);
                    entry
                        .field_builder::<StringBuilder>(1)
                        .unwrap()
                        .append_value(&sz_str);
                    entry
                        .field_builder::<Int32Builder>(2)
                        .unwrap()
                        .append_value(1 + (lvl as i32));
                    entry.append(true);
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

        let w = writer.get_or_insert_with(|| {
            ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap()
        });
        w.write(&batch).unwrap();
        row_idx += chunk;
    }

    writer.expect("at least one batch written").close().unwrap();
}

// ---------------------------------------------------------------------------
// Deterministic counting I/O adapters for syscall/IO budget verification
// ---------------------------------------------------------------------------

struct CountingSyncWriter<W> {
    inner: W,
    writes: Arc<AtomicUsize>,
    bytes: Arc<AtomicUsize>,
}

impl<W> CountingSyncWriter<W> {
    fn new(inner: W, writes: Arc<AtomicUsize>, bytes: Arc<AtomicUsize>) -> Self {
        Self {
            inner,
            writes,
            bytes,
        }
    }
}

impl<W: Write> Write for CountingSyncWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        let n = self.inner.write(buf)?;
        self.bytes.fetch_add(n, Ordering::Relaxed);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

struct CountingSyncReader<R> {
    inner: R,
    reads: Arc<AtomicUsize>,
    bytes: Arc<AtomicUsize>,
}

impl<R> CountingSyncReader<R> {
    fn new(inner: R, reads: Arc<AtomicUsize>, bytes: Arc<AtomicUsize>) -> Self {
        Self {
            inner,
            reads,
            bytes,
        }
    }
}

impl<R: Read> Read for CountingSyncReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let n = self.inner.read(buf)?;
        self.bytes.fetch_add(n, Ordering::Relaxed);
        Ok(n)
    }
}

struct CountingAsyncWriter<W> {
    inner: W,
    writes: Arc<AtomicUsize>,
    bytes: Arc<AtomicUsize>,
}

impl<W> CountingAsyncWriter<W> {
    fn new(inner: W, writes: Arc<AtomicUsize>, bytes: Arc<AtomicUsize>) -> Self {
        Self {
            inner,
            writes,
            bytes,
        }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for CountingAsyncWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(n)) => {
                self.writes.fetch_add(1, Ordering::Relaxed);
                self.bytes.fetch_add(n, Ordering::Relaxed);
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct CountingAsyncReader<R> {
    inner: R,
    reads: Arc<AtomicUsize>,
    bytes: Arc<AtomicUsize>,
}

impl<R> CountingAsyncReader<R> {
    fn new(inner: R, reads: Arc<AtomicUsize>, bytes: Arc<AtomicUsize>) -> Self {
        Self {
            inner,
            reads,
            bytes,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for CountingAsyncReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let n = buf.filled().len() - before;
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.bytes.fetch_add(n, Ordering::Relaxed);
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

struct SharedPipeInner {
    buf: VecDeque<u8>,
    closed: bool,
}

#[derive(Clone)]
struct MemPipe {
    state: Arc<(Mutex<SharedPipeInner>, Condvar)>,
}

impl MemPipe {
    fn endpoints() -> (MemPipeWriter, MemPipeReader) {
        let pipe = Self {
            state: Arc::new((
                Mutex::new(SharedPipeInner {
                    buf: VecDeque::with_capacity(64 * 1024),
                    closed: false,
                }),
                Condvar::new(),
            )),
        };
        (MemPipeWriter { pipe: pipe.clone() }, MemPipeReader { pipe })
    }
}

struct MemPipeWriter {
    pipe: MemPipe,
}

impl Write for MemPipeWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let (lock, cvar) = &*self.pipe.state;
        let mut inner = lock.lock().unwrap();
        inner.buf.extend(buf);
        cvar.notify_one();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for MemPipeWriter {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.pipe.state;
        let mut inner = lock.lock().unwrap();
        inner.closed = true;
        cvar.notify_all();
    }
}

struct MemPipeReader {
    pipe: MemPipe,
}

impl Read for MemPipeReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let (lock, cvar) = &*self.pipe.state;
        let mut inner = lock.lock().unwrap();
        while inner.buf.is_empty() && !inner.closed {
            inner = cvar.wait(inner).unwrap();
        }
        if inner.buf.is_empty() {
            return Ok(0);
        }
        let n = out.len().min(inner.buf.len());
        for slot in &mut out[..n] {
            *slot = inner.buf.pop_front().unwrap();
        }
        Ok(n)
    }
}

// ---------------------------------------------------------------------------
// Fast non-ignored verification tests (Final v2.1 §7 wire & syscall invariants)
// ---------------------------------------------------------------------------

#[test]
fn wire_frame_size_invariants_match_spec() {
    let inst = btc_instrument_id();
    let mut ctx = WireContext::default();
    ctx.install(velo_command::strategy_wire::Session::all(inst), vec![])
        .unwrap();

    // 1. QuoteTick: exact 102 bytes (8B header + 84B compact payload)
    assert_eq!(WIRE_HEADER_BYTES, 8);
    assert_eq!(QUOTE_PAYLOAD_BYTES, 84);
    let mut quote_buf = Vec::new();
    encode_request_frame(
        &mut quote_buf,
        &WireRequest::Quote(sample_quote(inst, 1)),
        &mut ctx,
    )
    .unwrap();
    assert_eq!(
        quote_buf.len(),
        102,
        "QuoteTick total wire frame must be 102 bytes (8B header + 2B index + 84B body + 8B stamp)"
    );

    // 2. OrderBookDelta: exact 69-byte stride per delta (+ 8B header + 29B BookDeltas header)
    assert_eq!(BOOK_DELTAS_HEADER_BYTES, 29);
    assert_eq!(BOOK_DELTA_BYTES, 69);
    let mut one_delta_buf = Vec::new();
    encode_request_frame(
        &mut one_delta_buf,
        &WireRequest::BookDeltas(Box::new(sample_book_deltas(inst, 1, 1))),
        &mut ctx,
    )
    .unwrap();
    assert_eq!(one_delta_buf.len(), 8 + 10 + 29 + 69);

    let mut twenty_delta_buf = Vec::new();
    encode_request_frame(
        &mut twenty_delta_buf,
        &WireRequest::BookDeltas(Box::new(sample_book_deltas(inst, 20, 1))),
        &mut ctx,
    )
    .unwrap();
    assert_eq!(twenty_delta_buf.len(), 8 + 10 + 29 + 20 * 69);
    assert_eq!(
        (twenty_delta_buf.len() - one_delta_buf.len()) / 19,
        69,
        "Single OrderBookDelta wire stride must be exactly 69 bytes"
    );

    // 3. CompletedEmpty: exact 8 bytes (8B header + 0B body)
    let mut empty_reply_buf = Vec::new();
    encode_reply_frame(
        &mut empty_reply_buf,
        &WireReply::Completed { logs: Vec::new() },
    )
    .unwrap();
    assert_eq!(
        empty_reply_buf.len(),
        8,
        "CompletedEmpty total wire frame must be 8 bytes"
    );
}

#[test]
fn wire_large_payload_over_64kib_round_trips_within_4mib_cap() {
    let inst = btc_instrument_id();
    let start_req = WireRequest::Start {
        session: velo_command::strategy_wire::Session::all(inst),
        bar_type: None,
        indicator_bars: BTreeMap::new(),
        bar_type_table: Vec::new(),
        initial_params: BTreeMap::new(),
    };

    // 2,500 deltas * 69B + 29B = 172,529 bytes (> 160 KiB, well above old 64 KiB cap)
    let big_book = sample_book_deltas(inst, 2_500, 42);
    let expected_book_payload = BOOK_DELTAS_HEADER_BYTES + 2_500 * BOOK_DELTA_BYTES;
    assert!(expected_book_payload > 160 * 1024);
    assert!(expected_book_payload < MAX_WIRE_FRAME_BYTES);

    // > 160 KiB QueryResult MessagePack payload
    let big_blob = "X".repeat(160 * 1024);
    let big_query_result = WireRequest::QueryResult {
        id: 7,
        result: StrategyQueryResult::Ok {
            data: json!({ "payload": big_blob }),
        },
    };

    // SyncWire round-trip
    let mut wire_bytes = Vec::new();
    {
        let mut writer = SyncWireWriter::new(&mut wire_bytes);
        writer.write_request(&start_req).unwrap();
        writer
            .write_request(&WireRequest::BookDeltas(Box::new(big_book.clone())))
            .unwrap();
        writer.write_request(&big_query_result).unwrap();
    }
    assert!(wire_bytes.len() > 320 * 1024);
    {
        let mut reader = SyncWireReader::new(io::Cursor::new(&wire_bytes));
        assert_eq!(reader.read_request().unwrap(), Some(start_req.clone()));
        assert_eq!(
            reader.read_request().unwrap(),
            Some(WireRequest::BookDeltas(Box::new(big_book.clone())))
        );
        assert_eq!(
            reader.read_request().unwrap(),
            Some(big_query_result.clone())
        );
    }

    // AsyncWire round-trip
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (a, b) = tokio::io::duplex(512 * 1024);
        let mut writer = AsyncWireWriter::new(a);
        let mut reader = AsyncWireReader::new(b);
        writer.write_request(&start_req).await.unwrap();
        writer
            .write_request(&WireRequest::BookDeltas(Box::new(big_book.clone())))
            .await
            .unwrap();
        writer.write_request(&big_query_result).await.unwrap();

        assert_eq!(reader.read_request().await.unwrap(), Some(start_req));
        assert_eq!(
            reader.read_request().await.unwrap(),
            Some(WireRequest::BookDeltas(Box::new(big_book)))
        );
        assert_eq!(reader.read_request().await.unwrap(), Some(big_query_result));
    });

    // Reject payloads exceeding 4 MiB frame cap
    let mut oversized_buf = Vec::new();
    let mut ctx = WireContext::default();
    ctx.install(velo_command::strategy_wire::Session::all(inst), vec![])
        .unwrap();
    let oversized_reply = WireReply::Failed {
        message: "Z".repeat(MAX_WIRE_FRAME_BYTES + 128),
    };
    let err = encode_reply_frame(&mut oversized_buf, &oversized_reply).unwrap_err();
    assert!(
        matches!(err, WireError::FrameTooLarge { .. }),
        "Expected FrameTooLarge above 4 MiB cap, got {err:?}"
    );
}

#[test]
fn wire_empty_log_callback_round_trip_uses_at_most_4_io_calls() {
    let inst = btc_instrument_id();
    let start_req = WireRequest::Start {
        session: velo_command::strategy_wire::Session::all(inst),
        bar_type: None,
        indicator_bars: BTreeMap::new(),
        bar_type_table: Vec::new(),
        initial_params: BTreeMap::new(),
    };

    // 1. SyncWire host <-> SyncWire runner (counting every single Read::read & Write::write call)
    {
        let (req_tx, req_rx) = MemPipe::endpoints();
        let (rep_tx, rep_rx) = MemPipe::endpoints();

        let host_writes = Arc::new(AtomicUsize::new(0));
        let host_write_bytes = Arc::new(AtomicUsize::new(0));
        let host_reads = Arc::new(AtomicUsize::new(0));
        let host_read_bytes = Arc::new(AtomicUsize::new(0));
        let runner_reads = Arc::new(AtomicUsize::new(0));
        let runner_read_bytes = Arc::new(AtomicUsize::new(0));
        let runner_writes = Arc::new(AtomicUsize::new(0));
        let runner_write_bytes = Arc::new(AtomicUsize::new(0));

        let mut host_writer = SyncWireWriter::new(CountingSyncWriter::new(
            req_tx,
            Arc::clone(&host_writes),
            Arc::clone(&host_write_bytes),
        ));
        let mut host_reader = SyncWireReader::new(CountingSyncReader::new(
            rep_rx,
            Arc::clone(&host_reads),
            Arc::clone(&host_read_bytes),
        ));
        let mut runner_reader = SyncWireReader::new(CountingSyncReader::new(
            req_rx,
            Arc::clone(&runner_reads),
            Arc::clone(&runner_read_bytes),
        ));
        let mut runner_writer = SyncWireWriter::new(CountingSyncWriter::new(
            rep_tx,
            Arc::clone(&runner_writes),
            Arc::clone(&runner_write_bytes),
        ));

        // Bind Start handshake first
        host_writer.write_request(&start_req).unwrap();
        assert_eq!(
            runner_reader.read_request().unwrap(),
            Some(start_req.clone())
        );
        runner_writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .unwrap();
        assert_eq!(
            host_reader.read_reply().unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );

        // Reset counters and verify 50 Quote + 50 20-level BookDeltas lockstep round-trips
        for &is_book in &[false, true] {
            for seq in 0..50u64 {
                host_writes.store(0, Ordering::Relaxed);
                host_write_bytes.store(0, Ordering::Relaxed);
                host_reads.store(0, Ordering::Relaxed);
                host_read_bytes.store(0, Ordering::Relaxed);
                runner_reads.store(0, Ordering::Relaxed);
                runner_read_bytes.store(0, Ordering::Relaxed);
                runner_writes.store(0, Ordering::Relaxed);
                runner_write_bytes.store(0, Ordering::Relaxed);

                let req = if is_book {
                    WireRequest::BookDeltas(Box::new(sample_book_deltas(inst, 20, seq)))
                } else {
                    WireRequest::Quote(sample_quote(inst, seq))
                };
                host_writer.write_request(&req).unwrap();
                let decoded = runner_reader.read_request().unwrap().unwrap();
                assert_eq!(decoded, req);
                runner_writer
                    .write_reply(&WireReply::Completed { logs: Vec::new() })
                    .unwrap();
                let reply = host_reader.read_reply().unwrap().unwrap();
                assert_eq!(reply, WireReply::Completed { logs: Vec::new() });

                let hw = host_writes.load(Ordering::Relaxed);
                let rr = runner_reads.load(Ordering::Relaxed);
                let rw = runner_writes.load(Ordering::Relaxed);
                let hr = host_reads.load(Ordering::Relaxed);
                let total_io = hw + rr + rw + hr;

                assert_eq!(hw, 1, "host must coalesce header+payload into 1 write");
                assert_eq!(rr, 1, "runner BufReader must read frame in 1 read");
                assert_eq!(rw, 1, "runner must write 8B CompletedEmpty in 1 write");
                assert_eq!(hr, 1, "host BufReader must read reply in 1 read");
                assert!(
                    total_io <= 4,
                    "round-trip I/O budget exceeded: {total_io} calls (limit <= 4)"
                );

                let expected_req_bytes = if is_book { 8 + 10 + 29 + 20 * 69 } else { 102 };
                assert_eq!(host_write_bytes.load(Ordering::Relaxed), expected_req_bytes);
                assert_eq!(
                    runner_read_bytes.load(Ordering::Relaxed),
                    expected_req_bytes
                );
                assert_eq!(runner_write_bytes.load(Ordering::Relaxed), 8);
                assert_eq!(host_read_bytes.load(Ordering::Relaxed), 8);
            }
        }
    }

    // 2. AsyncWire host <-> AsyncWire runner over tokio::io::duplex
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (host_conn, runner_conn) = tokio::io::duplex(64 * 1024);
        let (host_r, host_w) = tokio::io::split(host_conn);
        let (runner_r, runner_w) = tokio::io::split(runner_conn);

        let host_writes = Arc::new(AtomicUsize::new(0));
        let host_write_bytes = Arc::new(AtomicUsize::new(0));
        let host_reads = Arc::new(AtomicUsize::new(0));
        let host_read_bytes = Arc::new(AtomicUsize::new(0));
        let runner_reads = Arc::new(AtomicUsize::new(0));
        let runner_read_bytes = Arc::new(AtomicUsize::new(0));
        let runner_writes = Arc::new(AtomicUsize::new(0));
        let runner_write_bytes = Arc::new(AtomicUsize::new(0));

        let mut host_writer = AsyncWireWriter::new(CountingAsyncWriter::new(
            host_w,
            Arc::clone(&host_writes),
            Arc::clone(&host_write_bytes),
        ));
        let mut host_reader = AsyncWireReader::new(CountingAsyncReader::new(
            host_r,
            Arc::clone(&host_reads),
            Arc::clone(&host_read_bytes),
        ));
        let mut runner_reader = AsyncWireReader::new(CountingAsyncReader::new(
            runner_r,
            Arc::clone(&runner_reads),
            Arc::clone(&runner_read_bytes),
        ));
        let mut runner_writer = AsyncWireWriter::new(CountingAsyncWriter::new(
            runner_w,
            Arc::clone(&runner_writes),
            Arc::clone(&runner_write_bytes),
        ));

        host_writer.write_request(&start_req).await.unwrap();
        assert_eq!(runner_reader.read_request().await.unwrap(), Some(start_req));
        runner_writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .await
            .unwrap();
        assert_eq!(
            host_reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );

        for &is_book in &[false, true] {
            for seq in 0..50u64 {
                host_writes.store(0, Ordering::Relaxed);
                host_reads.store(0, Ordering::Relaxed);
                runner_reads.store(0, Ordering::Relaxed);
                runner_writes.store(0, Ordering::Relaxed);

                let req = if is_book {
                    WireRequest::BookDeltas(Box::new(sample_book_deltas(inst, 20, seq)))
                } else {
                    WireRequest::Quote(sample_quote(inst, seq))
                };
                host_writer.write_request(&req).await.unwrap();
                let decoded = runner_reader.read_request().await.unwrap().unwrap();
                assert_eq!(decoded, req);
                runner_writer
                    .write_reply(&WireReply::Completed { logs: Vec::new() })
                    .await
                    .unwrap();
                let reply = host_reader.read_reply().await.unwrap().unwrap();
                assert_eq!(reply, WireReply::Completed { logs: Vec::new() });

                let total_io = host_writes.load(Ordering::Relaxed)
                    + runner_reads.load(Ordering::Relaxed)
                    + runner_writes.load(Ordering::Relaxed)
                    + host_reads.load(Ordering::Relaxed);
                assert_eq!(
                    total_io, 4,
                    "AsyncWire round trip must execute exactly 4 I/O calls (1W+1R each side)"
                );
            }
        }
    });
}

// ---------------------------------------------------------------------------
// Subprocess `strategy_wire` v2 BacktestStepHandler for apples-to-apples 100k L2 comparison
// ---------------------------------------------------------------------------

struct SubprocessBenchStepHandler {
    child: Option<Child>,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
    runtime: tokio::runtime::Runtime,
    core: BacktestStrategyCore,
    callbacks: StrategyMarketCallbacks,
    execution_callbacks: bool,
    status_tx: watch::Sender<StrategyStatus>,
    finished: bool,
}

impl SubprocessBenchStepHandler {
    fn spawn(
        strategy_path: &Path,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        status_tx: watch::Sender<StrategyStatus>,
    ) -> (Self, BridgeSubscriptions) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let inst_id = instrument.id();
        let (child, reader, writer, callbacks, execution_callbacks) = runtime.block_on(async {
            let ep_ns = format!("bench-sub-{}-{}", std::process::id(), inst_id.symbol);
            let endpoint = Endpoint::with_namespace(Environment::Replay, &ep_ns).unwrap();
            let token = [0x6Bu8; WIRE_TOKEN_BYTES];
            let mut listener = LocalListener::bind(&endpoint).unwrap();

            let mut cmd = TokioCommand::new(runner_bin());
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .env_clear()
                .env(RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST)
                .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
                .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
                .env(STRATEGY_SOURCE_ENV, strategy_path)
                .env(
                    STRATEGY_PENDING_TRADES_ENV,
                    SIMULATED_PENDING_TRADES.to_string(),
                )
                .kill_on_drop(true);
            for name in [
                "PATH",
                "SystemRoot",
                "WINDIR",
                "LD_LIBRARY_PATH",
                "DYLD_LIBRARY_PATH",
                #[cfg(unix)]
                "XDG_RUNTIME_DIR",
            ] {
                if let Some(val) = env::var_os(name) {
                    cmd.env(name, val);
                }
            }
            let child = cmd.spawn().unwrap();
            let mut conn = timeout(Duration::from_secs(10), listener.accept())
                .await
                .expect("accept timeout")
                .unwrap();
            drop(listener);
            let mut received = [0u8; WIRE_TOKEN_BYTES];
            timeout(Duration::from_secs(5), conn.read_exact(&mut received))
                .await
                .expect("token timeout")
                .unwrap();
            assert_eq!(received, token);

            tokio::io::AsyncWriteExt::write_all(&mut conn, &velo_command::strategy_wire::PREFACE)
                .await
                .unwrap();
            let (read_half, write_half) = tokio::io::split(conn);
            let mut reader = AsyncWireReader::new(read_half);
            let writer = AsyncWireWriter::new(write_half);
            let (callbacks, execution_callbacks) =
                match timeout(Duration::from_secs(10), reader.read_reply())
                    .await
                    .expect("Ready timeout")
                    .unwrap()
                    .expect("Ready frame")
                {
                    WireReply::Ready {
                        callbacks,
                        execution_callbacks,
                        ..
                    } => (callbacks, execution_callbacks),
                    other => panic!("expected WireReply::Ready, got {other:?}"),
                };
            (child, reader, writer, callbacks, execution_callbacks)
        });

        let core = BacktestStrategyCore::new(strategy_id, instrument);
        let mut handler = Self {
            child: Some(child),
            reader,
            writer,
            runtime,
            core,
            callbacks,
            execution_callbacks,
            status_tx,
            finished: false,
        };

        let bar_type_table = build_bar_type_table(None, &BTreeMap::new());
        let outcome = handler
            .exchange_wire(
                WireRequest::Start {
                    session: velo_command::strategy_wire::Session::all(inst_id),
                    bar_type: None,
                    indicator_bars: BTreeMap::new(),
                    bar_type_table: bar_type_table.clone(),
                    initial_params: BTreeMap::new(),
                },
                None,
            )
            .unwrap();
        handler.core.extend_queued_trades(outcome.queued_trades);
        let (drain_logs, startup_cmds) = handler.drain_trades(None, 0).unwrap();
        let mut all_logs = outcome.logs;
        all_logs.extend(drain_logs);
        handler.core.set_startup_commands(startup_cmds);
        handler
            .core
            .publish_status(&handler.status_tx, all_logs, |s| {
                s.state = StrategyState::Running;
            });

        let subscriptions = BridgeSubscriptions {
            instrument_id: inst_id,
            quotes: callbacks.quote,
            trades: callbacks.trade,
            book_deltas: true,
            bar_types: bar_type_table,
        };
        (handler, subscriptions)
    }

    fn exchange_wire(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
    ) -> io::Result<BacktestCallbackOutcome> {
        let instrument = self.core.instrument().clone();
        let reader = &mut self.reader;
        let writer = &mut self.writer;
        self.runtime.block_on(async move {
            writer
                .write_request(&request)
                .await
                .map_err(io::Error::other)?;
            let mut queued_trades = Vec::new();
            loop {
                match reader.read_reply().await.map_err(io::Error::other)? {
                    Some(WireReply::Query { id, query }) => {
                        let result = match answer_backtest_query(&instrument, query, cache) {
                            Ok(data) => StrategyQueryResult::Ok { data },
                            Err(error) => StrategyQueryResult::Error { error },
                        };
                        writer
                            .write_request(&WireRequest::QueryResult { id, result })
                            .await
                            .map_err(io::Error::other)?;
                    }
                    Some(WireReply::Trade { id, trade, after }) => {
                        queued_trades.push((id, after, trade));
                    }
                    Some(WireReply::Completed { logs }) => {
                        return Ok(BacktestCallbackOutcome {
                            logs,
                            queued_trades,
                        });
                    }
                    Some(WireReply::Failed { message }) => {
                        return Err(io::Error::other(message));
                    }
                    Some(other) => {
                        return Err(io::Error::other(format!(
                            "unexpected wire reply: {other:?}"
                        )));
                    }
                    None => {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "strategy-host closed connection",
                        ));
                    }
                }
            }
        })
    }

    fn complete_trade_wire(
        reader: &mut AsyncWireReader<ReadHalf<LocalConnection>>,
        writer: &mut AsyncWireWriter<WriteHalf<LocalConnection>>,
        runtime: &tokio::runtime::Runtime,
        instrument: &InstrumentAny,
        cache: Option<&Cache>,
        id: u32,
        result: StrategyTradeResult,
    ) -> io::Result<BacktestCallbackOutcome> {
        let instrument = instrument.clone();
        runtime.block_on(async move {
            writer
                .write_request(&WireRequest::TradeResult { id, result })
                .await
                .map_err(io::Error::other)?;
            let mut queued_trades = Vec::new();
            loop {
                match reader.read_reply().await.map_err(io::Error::other)? {
                    Some(WireReply::Query { id, query }) => {
                        let res = match answer_backtest_query(&instrument, query, cache) {
                            Ok(data) => StrategyQueryResult::Ok { data },
                            Err(error) => StrategyQueryResult::Error { error },
                        };
                        writer
                            .write_request(&WireRequest::QueryResult { id, result: res })
                            .await
                            .map_err(io::Error::other)?;
                    }
                    Some(WireReply::Trade { id, trade, after }) => {
                        queued_trades.push((id, after, trade));
                    }
                    Some(WireReply::Completed { logs }) => {
                        return Ok(BacktestCallbackOutcome {
                            logs,
                            queued_trades,
                        });
                    }
                    Some(WireReply::Failed { message }) => {
                        return Err(io::Error::other(message));
                    }
                    other => {
                        return Err(io::Error::other(format!(
                            "unexpected wire reply during trade completion: {other:?}"
                        )));
                    }
                }
            }
        })
    }

    fn drain_trades(
        &mut self,
        cache: Option<&Cache>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let reader = &mut self.reader;
        let writer = &mut self.writer;
        let runtime = &self.runtime;
        let instrument = self.core.instrument().clone();
        self.core
            .drain_queued_trades(cache, ts_event_ns, &mut |id, result| {
                Self::complete_trade_wire(reader, writer, runtime, &instrument, cache, id, result)
            })
    }

    fn settle_in_flight(
        &mut self,
        cache: Option<&Cache>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let reader = &mut self.reader;
        let writer = &mut self.writer;
        let runtime = &self.runtime;
        let instrument = self.core.instrument().clone();
        self.core
            .settle_completed_in_flight(cache, ts_event_ns, &mut |id, result| {
                Self::complete_trade_wire(reader, writer, runtime, &instrument, cache, id, result)
            })
    }
}

impl Drop for SubprocessBenchStepHandler {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            self.runtime.block_on(async {
                let _ = child.kill().await;
                let _ = child.wait().await;
            });
        }
    }
}

impl BacktestStepHandler for SubprocessBenchStepHandler {
    fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }

    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        self.core.take_startup_commands()
    }

    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        cache: &Cache,
    ) -> BacktestStepOutput {
        if self.finished {
            return BacktestStepOutput::default();
        }
        self.core
            .observe_outcomes(&input.rejected_commands, &input.execution_events);

        let mut all_commands = self.core.take_startup_commands();
        match self.settle_in_flight(Some(cache), input.ts_event_ns) {
            Ok((logs, cmds)) => {
                if !logs.is_empty() {
                    self.core.publish_status(&self.status_tx, logs, |_| {});
                }
                all_commands.extend(cmds);
            }
            Err(e) => {
                self.finished = true;
                let msg = e.to_string();
                self.status_tx.send_modify(|s| {
                    s.state = StrategyState::Faulted;
                    s.last_error = Some(bounded_message(&msg));
                });
                return BacktestStepOutput {
                    commands: all_commands,
                    faulted: Some(msg),
                };
            }
        }

        if self.execution_callbacks {
            for ev in input.execution_events {
                if let Ok(outcome) =
                    self.exchange_wire(WireRequest::Execution(Box::new(ev)), Some(cache))
                {
                    self.core.extend_queued_trades(outcome.queued_trades);
                    if let Ok((drain_logs, cmds)) =
                        self.drain_trades(Some(cache), input.ts_event_ns)
                    {
                        all_commands.extend(cmds);
                        if !outcome.logs.is_empty() || !drain_logs.is_empty() {
                            let mut l = outcome.logs;
                            l.extend(drain_logs);
                            self.core.publish_status(&self.status_tx, l, |_| {});
                        }
                    }
                }
            }
        }

        if self.callbacks.book_deltas
            && let Some(deltas) = input.book_deltas
        {
            match self.exchange_wire(WireRequest::BookDeltas(deltas), Some(cache)) {
                Ok(outcome) => {
                    self.core.extend_queued_trades(outcome.queued_trades);
                    match self.drain_trades(Some(cache), input.ts_event_ns) {
                        Ok((drain_logs, cmds)) => {
                            all_commands.extend(cmds);
                            let mut logs = outcome.logs;
                            logs.extend(drain_logs);
                            self.core.publish_status(&self.status_tx, logs, |s| {
                                s.book_updates_processed += 1;
                            });
                        }
                        Err(e) => {
                            self.finished = true;
                            return BacktestStepOutput {
                                commands: all_commands,
                                faulted: Some(e.to_string()),
                            };
                        }
                    }
                }
                Err(e) => {
                    self.finished = true;
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(e.to_string()),
                    };
                }
            }
        }

        if self.callbacks.quote
            && let Some(quote) = input.quote
        {
            match self.exchange_wire(WireRequest::Quote(quote), Some(cache)) {
                Ok(outcome) => {
                    self.core.extend_queued_trades(outcome.queued_trades);
                    match self.drain_trades(Some(cache), input.ts_event_ns) {
                        Ok((drain_logs, cmds)) => {
                            all_commands.extend(cmds);
                            let mut logs = outcome.logs;
                            logs.extend(drain_logs);
                            self.core.publish_status(&self.status_tx, logs, |s| {
                                s.quotes_processed += 1;
                            });
                        }
                        Err(e) => {
                            self.finished = true;
                            return BacktestStepOutput {
                                commands: all_commands,
                                faulted: Some(e.to_string()),
                            };
                        }
                    }
                }
                Err(e) => {
                    self.finished = true;
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(e.to_string()),
                    };
                }
            }
        }

        BacktestStepOutput {
            commands: all_commands,
            faulted: None,
        }
    }

    fn on_finish(&mut self, trailing_exec_events: Vec<StrategyExecutionEvent>) {
        self.on_finish_with_context(trailing_exec_events, Vec::new());
    }

    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.core
            .observe_outcomes(&trailing_rejections, &trailing_exec_events);
        let _ = self.settle_in_flight(None, 0);
        let _ = self.exchange_wire(WireRequest::Stop, None);
        let _ = self.exchange_wire(WireRequest::FinishStop, None);
        self.status_tx.send_modify(|s| {
            if s.state != StrategyState::Faulted {
                s.state = StrategyState::Stopped;
            }
        });
        if let Some(mut child) = self.child.take() {
            self.runtime.block_on(async {
                let _ = timeout(Duration::from_secs(3), child.wait()).await;
                let _ = child.kill().await;
                let _ = child.wait().await;
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Release performance benchmarks (`--release -- --ignored --nocapture`)
// ---------------------------------------------------------------------------

fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_ns.len() as f64) * pct / 100.0).ceil() as usize;
    let clamped = idx.saturating_sub(1).min(sorted_ns.len() - 1);
    (sorted_ns[clamped] as f64) / 1_000.0
}

#[test]
#[ignore = "release performance benchmark; run with --release -- --ignored --nocapture"]
fn bench_backtest_100k_l2_single_and_4way_parallel_and_subprocess_comparison() {
    const FRAME_COUNT: usize = 100_000;
    const LEVELS_PER_SIDE: usize = 10; // 20 L2 depth levels per frame
    const T0: i64 = 1_704_083_260_000;
    let t_end = T0 + (FRAME_COUNT as i64) * 100 + 1_000;

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("btc_100k_l2_20lvl.parquet");
    let gen_start = Instant::now();
    write_deterministic_l2_parquet(&parquet_path, FRAME_COUNT, LEVELS_PER_SIDE, T0);
    let gen_elapsed = gen_start.elapsed();
    let parquet_bytes = fs::metadata(&parquet_path).unwrap().len();
    println!(
        "\n=== PR 5 Backtest Benchmark (100,000 BTC L2 frames, {} depth levels/frame) ===",
        LEVELS_PER_SIDE * 2
    );
    println!(
        "Dataset: {} ({:.2} MiB generated in {:.2}s)",
        parquet_path.display(),
        (parquet_bytes as f64) / (1024.0 * 1024.0),
        gen_elapsed.as_secs_f64()
    );

    // Strategy exercising BOTH `on_book_deltas` (20-level scan) AND `on_quote` + periodic trades
    // (100 round-trips = 200 fills across 100,000 frames; silent on normal frames).
    let strategy_path = dir.path().join("bench_l2_trader.ts");
    fs::write(
        &strategy_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let quoteCount = 0;
let bookCount = 0;
let lastImbalance = 0;
let isLong = false;

export default VeloStrategy({
  on_book_deltas(_ctx, book) {
    bookCount += 1;
    let bidQty = 0;
    let askQty = 0;
    const deltas = book.deltas;
    for (let i = 0; i < deltas.length; i++) {
      const d = deltas[i];
      if (d.action === "CLEAR") continue;
      const order = d.order;
      const sz = Number(order.size);
      if (order.side === "BUY") bidQty += sz;
      else if (order.side === "SELL") askQty += sz;
    }
    lastImbalance = bidQty - askQty;
  },

  on_quote(ctx, _q) {
    quoteCount += 1;
    const mod = quoteCount % 1000;
    if (mod === 100 && !isLong && Number.isFinite(lastImbalance)) {
      isLong = true;
      void ctx.trade.market({ side: "BUY", amount: "0.00100" });
    } else if (mod === 600 && isLong) {
      isLong = false;
      void ctx.trade.market({ side: "SELL", amount: "0.00100", reduce_only: true });
    }
  },
});
"#,
    )
    .unwrap();

    let from_s = T0.to_string();
    let to_s = t_end.to_string();
    let run_single_cli = || -> (Duration, Value) {
        let started = Instant::now();
        let out = Command::new(runner_bin())
            .args([
                "run",
                "--parquet",
                parquet_path.to_str().unwrap(),
                "--from",
                &from_s,
                "--to",
                &to_s,
                "--balance",
                "100000",
                "--symbol",
                "BTC",
                "--strategy",
                strategy_path.to_str().unwrap(),
                "--json",
            ])
            .output()
            .unwrap();
        let elapsed = started.elapsed();
        assert!(
            out.status.success(),
            "velo-runner run failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(json["status"], "completed", "{json}");
        (elapsed, json)
    };

    // (a) Single-process in-process V8 `velo-runner run --json`
    let (single_elapsed, single_json) = run_single_cli();
    let single_frames = single_json["summary"]["frames"].as_u64().unwrap();
    let single_fills = single_json["summary"]["fill_count"].as_u64().unwrap();
    let single_quotes = single_json["strategies"][0]["quotes_processed"]
        .as_u64()
        .unwrap();
    let single_books = single_json["strategies"][0]["book_updates_processed"]
        .as_u64()
        .unwrap();
    assert_eq!(single_frames, FRAME_COUNT as u64);
    assert_eq!(single_quotes, FRAME_COUNT as u64);
    assert_eq!(single_books, FRAME_COUNT as u64);
    assert_eq!(single_fills, 200);
    let single_fps = (single_frames as f64) / single_elapsed.as_secs_f64();
    println!(
        "[a] Single-process in-process V8 (`velo-runner run --json`): {:.3}s | {:.1} frames/s | fills={} | quotes={} | books={}",
        single_elapsed.as_secs_f64(),
        single_fps,
        single_fills,
        single_quotes,
        single_books
    );

    // (b) 4-process fully parallel `velo-runner run --json` (4 * 100,000 = 400,000 frames)
    let parallel_start = Instant::now();
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let pq = parquet_path.clone();
            let st = strategy_path.clone();
            let f = from_s.clone();
            let t = to_s.clone();
            thread::spawn(move || {
                let proc_start = Instant::now();
                let out = Command::new(runner_bin())
                    .args([
                        "run",
                        "--parquet",
                        pq.to_str().unwrap(),
                        "--from",
                        &f,
                        "--to",
                        &t,
                        "--balance",
                        "100000",
                        "--symbol",
                        "BTC",
                        "--strategy",
                        st.to_str().unwrap(),
                        "--json",
                    ])
                    .output()
                    .unwrap();
                let elapsed = proc_start.elapsed();
                assert!(
                    out.status.success(),
                    "parallel velo-runner failed: stderr={}",
                    String::from_utf8_lossy(&out.stderr)
                );
                let json: Value = serde_json::from_slice(&out.stdout).unwrap();
                assert_eq!(json["status"], "completed");
                (elapsed, json)
            })
        })
        .collect();
    let parallel_results: Vec<(Duration, Value)> =
        handles.into_iter().map(|h| h.join().unwrap()).collect();
    let parallel_wall = parallel_start.elapsed();
    let mut sum_proc_secs = 0.0;
    for (idx, (dur, json)) in parallel_results.iter().enumerate() {
        sum_proc_secs += dur.as_secs_f64();
        assert_eq!(
            json["summary"], single_json["summary"],
            "parallel worker {idx} summary must be 100% bit-identical to single-process"
        );
    }
    let total_parallel_frames = (FRAME_COUNT * 4) as u64;
    let parallel_agg_fps = (total_parallel_frames as f64) / parallel_wall.as_secs_f64();
    let scaling = parallel_agg_fps / single_fps;
    println!(
        "[b] 4-process parallel (`4x velo-runner run`): wall={:.3}s (avg_proc={:.3}s) | aggregate={:.1} frames/s | scaling={:.2}x",
        parallel_wall.as_secs_f64(),
        sum_proc_secs / 4.0,
        parallel_agg_fps,
        scaling
    );

    // (c) `strategy_wire` v2 subprocess comparison on exact same 100k dataset & strategy
    let (staged, hash) = stage_strategy_file(&strategy_path, None).unwrap();
    let initial_balance = Money::new(100_000.0, Currency::USDC());
    let sim_venue = hyperliquid_simulated_venue_spec(initial_balance).unwrap();
    let venue = sim_venue.venue;
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();
    let (status_tx, status_rx) = watch::channel(StrategyStatus {
        name: "bench_l2_trader".into(),
        instrument_id: Some(inst_id),
        run_id: "bench-sub-100k".into(),
        version: hash,
        state: StrategyState::Starting,
        quotes_processed: 0,
        trades_processed: 0,
        book_updates_processed: 0,
        bars_processed: 0,
        market_events_dropped: 0,
        bars_dropped: 0,
        candle_interval: None,
        recent_logs: Vec::new(),
        last_error: None,
        param_version: 1,
        params: BTreeMap::new(),
        param_schema: BTreeMap::new(),
        commands: Vec::new(),
        run_epoch: 1,
    });

    let sub_start = Instant::now();
    let (sub_handler, sub_subs) = SubprocessBenchStepHandler::spawn(
        staged.source.path(),
        StrategyId::from("VELO-BENCH-SUB"),
        instrument,
        status_tx,
    );
    let mut sub_handle = BacktestHostHandle::spawn(
        sim_venue,
        ReplayBacktestSource::new(decoder),
        BacktestRunConfig {
            job_id: 1,
            trader_id: TraderId::from("TRADER-BENCH-SUB"),
            venue,
            parquet_path: parquet_path.clone(),
            from_ms: T0 as u64,
            to_ms: t_end as u64,
            initial_balance,
            latency_ms: 0,
            mode: BacktestRunMode::Batch {
                chunk_frames: BACKTEST_CHUNK_FRAMES,
            },
            risk_gate: RiskAdmissionGate::in_memory(None, None),
            strategies: vec![MountedBacktestStrategy {
                strategy_id: StrategyId::from("VELO-BENCH-SUB"),
                handler: MountedHandler::Ready {
                    subscriptions: sub_subs,
                    handler: Box::new(sub_handler),
                },
                telemetry: BridgeTelemetry::default(),
                activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
            }],
        },
    )
    .unwrap();
    let sub_final = sub_handle.wait_blocking();
    let sub_elapsed = sub_start.elapsed();
    assert_eq!(sub_final.state, ReplayState::Completed, "{sub_final:?}");
    let sub_summary = sub_final.summary.unwrap();
    let sub_status = status_rx.borrow().clone();
    assert_eq!(
        serde_json::to_value(&sub_summary).unwrap(),
        single_json["summary"],
        "subprocess strategy_wire v2 BacktestSummary must match in-process velo-runner run field-for-field"
    );
    assert_eq!(sub_status.quotes_processed, single_quotes);
    assert_eq!(sub_status.book_updates_processed, single_books);
    let sub_fps = (sub_summary.frames as f64) / sub_elapsed.as_secs_f64();
    let in_proc_vs_wire_sub = single_fps / sub_fps;
    println!(
        "[c] Subprocess `strategy_wire` v2 (`velo-runner` strategy-host): {:.3}s | {:.1} frames/s | fills={} | in-process vs wire-subprocess={:.2}x",
        sub_elapsed.as_secs_f64(),
        sub_fps,
        sub_summary.fill_count,
        in_proc_vs_wire_sub
    );
    drop(staged);
}

#[test]
#[ignore = "release performance benchmark; run with --release -- --ignored --nocapture"]
fn bench_strategy_wire_v2_hot_path_latency() {
    const WARMUP: usize = 1_000;
    const SAMPLES: usize = 20_000;

    let dir = tempfile::tempdir().unwrap();
    let strategy_path = dir.path().join("wire_latency_empty_log.ts");
    fs::write(
        &strategy_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let acc = 0;
export default VeloStrategy({
  on_quote(_ctx, q) {
    acc += Number(q.bid_price);
  },
  on_book_deltas(_ctx, book) {
    acc += book.deltas.length;
  },
});
"#,
    )
    .unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let ep_ns = format!("bench-wire-lat-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &ep_ns).unwrap();
        let token = [0x99u8; WIRE_TOKEN_BYTES];
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let mut cmd = TokioCommand::new(runner_bin());
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .env_clear()
            .env(RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST)
            .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
            .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
            .env(STRATEGY_SOURCE_ENV, &strategy_path)
            .env(
                STRATEGY_PENDING_TRADES_ENV,
                SIMULATED_PENDING_TRADES.to_string(),
            )
            .kill_on_drop(true);
        for name in [
            "PATH",
            "SystemRoot",
            "WINDIR",
            "LD_LIBRARY_PATH",
            "DYLD_LIBRARY_PATH",
            #[cfg(unix)]
            "XDG_RUNTIME_DIR",
        ] {
            if let Some(val) = env::var_os(name) {
                cmd.env(name, val);
            }
        }
        let mut child = cmd.spawn().unwrap();
        let mut conn = timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("accept timeout")
            .unwrap();
        drop(listener);

        let mut received_token = [0u8; WIRE_TOKEN_BYTES];
        timeout(Duration::from_secs(5), conn.read_exact(&mut received_token))
            .await
            .expect("token timeout")
            .unwrap();
        assert_eq!(received_token, token);

        tokio::io::AsyncWriteExt::write_all(&mut conn,&velo_command::strategy_wire::PREFACE).await.unwrap();let (read_half, write_half) = tokio::io::split(conn);
        let mut reader = AsyncWireReader::new(read_half);
        let mut writer = AsyncWireWriter::new(write_half);

        let ready = timeout(Duration::from_secs(5), reader.read_reply())
            .await
            .expect("Ready timeout")
            .unwrap()
            .expect("Ready reply");
        assert!(matches!(ready, WireReply::Ready { .. }));

        let inst = btc_instrument_id();
        writer
            .write_request(&WireRequest::Start {
                session:velo_command::strategy_wire::Session::all(inst),
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: Vec::new(),
                initial_params: BTreeMap::new(),

            })
            .await
            .unwrap();
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );

        println!(
            "\n=== PR 5 `strategy_wire` v2 Subprocess Hot-Path Latency (warmup={WARMUP}, samples={SAMPLES}) ==="
        );

        // 1. `on_quote` empty-log callback (102B request / 8B CompletedEmpty reply)
        let quote_req = WireRequest::Quote(sample_quote(inst, 1));
        for _ in 0..WARMUP {
            writer.write_request(&quote_req).await.unwrap();
            assert_eq!(
                reader.read_reply().await.unwrap(),
                Some(WireReply::Completed { logs: Vec::new() })
            );
        }
        let mut quote_lat_ns = Vec::with_capacity(SAMPLES);
        let quote_wall_start = Instant::now();
        for _ in 0..SAMPLES {
            let t0 = Instant::now();
            writer.write_request(&quote_req).await.unwrap();
            let rep = reader.read_reply().await.unwrap();
            let dt = t0.elapsed().as_nanos() as u64;
            assert_eq!(rep, Some(WireReply::Completed { logs: Vec::new() }));
            quote_lat_ns.push(dt);
        }
        let quote_wall = quote_wall_start.elapsed();
        quote_lat_ns.sort_unstable();
        let quote_mean_us =
            (quote_lat_ns.iter().sum::<u64>() as f64) / (SAMPLES as f64) / 1_000.0;
        let quote_cps = (SAMPLES as f64) / quote_wall.as_secs_f64();
        println!(
            "[on_quote (102B req / 8B reply)]        p50={:.1} us | p95={:.1} us | p99={:.1} us | mean={:.1} us | throughput={:.0} callbacks/s (wall={:.3}s)",
            percentile_us(&quote_lat_ns, 50.0),
            percentile_us(&quote_lat_ns, 95.0),
            percentile_us(&quote_lat_ns, 99.0),
            quote_mean_us,
            quote_cps,
            quote_wall.as_secs_f64(),
        );

        // 2. `on_book_deltas` 20-level L2 book empty-log callback (1,417B request / 8B reply)
        let book_req = WireRequest::BookDeltas(Box::new(sample_book_deltas(inst, 20, 1)));
        for _ in 0..WARMUP {
            writer.write_request(&book_req).await.unwrap();
            assert_eq!(
                reader.read_reply().await.unwrap(),
                Some(WireReply::Completed { logs: Vec::new() })
            );
        }
        let mut book_lat_ns = Vec::with_capacity(SAMPLES);
        let book_wall_start = Instant::now();
        for _ in 0..SAMPLES {
            let t0 = Instant::now();
            writer.write_request(&book_req).await.unwrap();
            let rep = reader.read_reply().await.unwrap();
            let dt = t0.elapsed().as_nanos() as u64;
            assert_eq!(rep, Some(WireReply::Completed { logs: Vec::new() }));
            book_lat_ns.push(dt);
        }
        let book_wall = book_wall_start.elapsed();
        book_lat_ns.sort_unstable();
        let book_mean_us =
            (book_lat_ns.iter().sum::<u64>() as f64) / (SAMPLES as f64) / 1_000.0;
        let book_cps = (SAMPLES as f64) / book_wall.as_secs_f64();
        println!(
            "[on_book_deltas 20-lvl (1417B / 8B)]   p50={:.1} us | p95={:.1} us | p99={:.1} us | mean={:.1} us | throughput={:.0} callbacks/s (wall={:.3}s)",
            percentile_us(&book_lat_ns, 50.0),
            percentile_us(&book_lat_ns, 95.0),
            percentile_us(&book_lat_ns, 99.0),
            book_mean_us,
            book_cps,
            book_wall.as_secs_f64(),
        );

        // Clean shutdown
        writer.write_request(&WireRequest::Stop).await.unwrap();
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );
        writer
            .write_request(&WireRequest::FinishStop)
            .await
            .unwrap();
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );
        let exit = timeout(Duration::from_secs(3), child.wait())
            .await
            .expect("child exit timeout")
            .unwrap();
        assert!(exit.success());
    });
}
