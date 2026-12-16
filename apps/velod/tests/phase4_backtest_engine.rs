//! Phase 4 integration tests verifying the shared 3-layer `velo-replay` pipeline,
//! `BacktestHost` (`BacktestEngine`), and `VeloStrategyBridge (BridgeMode::Backtest)`.
//!
//! Proves Architecture Decision D1 & Production Invariants #4, #5:
//! 1. First-frame consumption (Frame 0) with zero missed frames.
//! 2. Normal cross-frame strict next-frame matching (order emitted on Frame 0 matches at Frame 1's book).
//! 3. Same-millisecond strict next-frame matching preserving Parquet file row order.
//! 4. Final-frame no phantom fill (`pending_unsubmitted_commands` reports unsubmitted final-frame commands).
//! 5. Cross-batch streaming (`chunk_frames = 2` over 6 frames) seamlessly flushes commands across batch boundaries.
//! 6. `RiskAdmissionGate` exposure reservation for orders buffered in `NextFrameCommandBuffer` (Invariant #5).
//! 7. `--environment replay` mode on `BacktestEngine` (`streaming = true`) with speed pacing,
//!    `pause` / `resume`, and interactive manual order insertion via `VeloManualDesk`.

use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use arrow_array::{
    Int64Array, RecordBatch, StringArray, StructArray,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field, Fields, Schema};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::Instrument,
    orders::{MarketOrder, OrderAny},
    types::{Currency, Money, Quantity},
};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use tempfile::TempDir;
use velo_command::{
    command::Command,
    protocol::{BacktestSummary, ExchangeResult, ReplayState},
    strategy::StrategyExecutionEvent,
};
use velo_replay::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder};
use velod::{
    backtest_host::{
        BacktestHostHandle, BacktestRunConfig, BacktestRunMode, MountedBacktestStrategy,
        MountedHandler,
    },
    bridge::{
        BacktestStepHandler, BacktestStepInput, BacktestStepOutput, BridgeSubscriptions,
        BridgeTelemetry, BufferedStrategyCommand,
    },
    engine_adapters::{ReplayBacktestSource, simulated_venue_spec_for_hyperliquid},
    risk_gate::{ProposedRiskOrder, RiskAdmissionGate},
};

/// Writes a Hyperliquid-format L2 Parquet fixture:
/// `(time_ms, bid_px, ask_px)` per row.
fn write_l2_parquet(dir: &Path, name: &str, rows: &[(i64, &str, &str)]) -> PathBuf {
    let path = dir.join(name);
    let level_fields = Fields::from(vec![
        Field::new("px", DataType::Utf8, false),
        Field::new("sz", DataType::Utf8, false),
        Field::new("n", DataType::Int32, false),
    ]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new(
            "levels",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(level_fields.clone()),
                    false,
                ))),
                false,
            ))),
            false,
        ),
    ]));

    let times = Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());

    let px_b = StringBuilder::new();
    let sz_b = StringBuilder::new();
    let n_b = Int32Builder::new();
    let struct_b = StructBuilder::new(
        level_fields,
        vec![Box::new(px_b), Box::new(sz_b), Box::new(n_b)],
    );
    let side_b = ListBuilder::new(struct_b).with_field(Field::new(
        "item",
        DataType::Struct(Fields::from(vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ])),
        false,
    ));
    let mut row_b = ListBuilder::new(side_b).with_field(Field::new(
        "item",
        DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(Fields::from(vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ])),
            false,
        ))),
        false,
    ));

    for &(_, bid_px, ask_px) in rows {
        // Bids side
        {
            let side = row_b.values();
            let sb = side.values();
            sb.field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(bid_px);
            sb.field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("5.00000");
            sb.field_builder::<Int32Builder>(2).unwrap().append_value(1);
            sb.append(true);
            side.append(true);
        }
        // Asks side
        {
            let side = row_b.values();
            let sb = side.values();
            sb.field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(ask_px);
            sb.field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("5.00000");
            sb.field_builder::<Int32Builder>(2).unwrap().append_value(1);
            sb.append(true);
            side.append(true);
        }
        row_b.append(true);
    }

    let levels_arr = row_b.finish();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(times), Arc::new(levels_arr)],
    )
    .unwrap();
    let file = File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let _ = (
        StringArray::from(Vec::<&str>::new()),
        StructArray::new_empty_fields(0, None),
    );
    path
}

fn make_market_buy(
    trader_id: TraderId,
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    cid: &str,
    qty: &str,
    ts_ns: u64,
    notional: Decimal,
) -> BufferedStrategyCommand {
    let client_order_id = ClientOrderId::from(cid);
    let order = OrderAny::Market(MarketOrder::new(
        trader_id,
        strategy_id,
        instrument_id,
        client_order_id,
        OrderSide::Buy,
        Quantity::from(qty),
        TimeInForce::Ioc,
        UUID4::new(),
        UnixNanos::from(ts_ns),
        false,
        false,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    ));
    BufferedStrategyCommand::SubmitOrder {
        order,
        position_id: None,
        params: None,
        risk: vec![ProposedRiskOrder {
            client_order_id,
            instrument_id,
            strategy_id: Some(strategy_id),
            side: OrderSide::Buy,
            price: nautilus_model::types::Price::from("0.0"),
            quantity: Quantity::from(qty).as_decimal(),
            reduce_only: false,
            notional: Some(notional),
            is_resting_limit: false,
        }],
    }
}

struct ScriptedStrategy {
    trader_id: TraderId,
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    seen_frames: Arc<Mutex<Vec<(u64, Decimal)>>>,
    seen_fills: Arc<Mutex<Vec<(String, Decimal)>>>,
    orders_on_frame: Vec<(usize, String, String, Decimal)>,
    frame_idx: usize,
}

impl BacktestStepHandler for ScriptedStrategy {
    fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
        for ev in input.execution_events {
            if let StrategyExecutionEvent::OrderFilled(fill) = ev {
                self.seen_fills
                    .lock()
                    .unwrap()
                    .push((fill.client_order_id.to_string(), fill.last_px.as_decimal()));
            }
        }
        let ask_px = input
            .quote
            .map_or(Decimal::ZERO, |q| q.ask_price.as_decimal());
        self.seen_frames
            .lock()
            .unwrap()
            .push((input.ts_event_ns / 1_000_000, ask_px));

        let mut commands = Vec::new();
        for (target_frame, cid, qty, notional) in &self.orders_on_frame {
            if *target_frame == self.frame_idx {
                commands.push(make_market_buy(
                    self.trader_id,
                    self.strategy_id,
                    self.instrument_id,
                    cid,
                    qty,
                    input.ts_event_ns,
                    *notional,
                ));
            }
        }
        self.frame_idx += 1;
        BacktestStepOutput {
            commands,
            faulted: None,
        }
    }
}

#[test]
fn backtest_strict_next_frame_same_ms_cross_batch_final_frame_and_risk_reservation() {
    let dir = TempDir::new().unwrap();
    // 6 frames across 3 streaming chunks (chunk_frames = 2):
    // Frame 0: t=1000, ask=50001.0  -> emit ORD-F0 (must fill on Frame 1 @ 50010.0, NOT 50001.0!)
    // Frame 1: t=1500, ask=50010.0  -> emit ORD-CROSSBATCH (last frame of Chunk 1 -> must fill on Frame 2 of Chunk 2 @ 50020.0!)
    // Frame 2: t=2000, ask=50020.0  -> same-ms row A! emit ORD-SAMEMS (must skip same-ms row B and fill on Frame 4 @ 50040.0)
    // Frame 3: t=2000, ask=50030.0  -> same-ms row B! emit TWO orders (ORD-RISK1 ok, ORD-RISK2 denied by max_market_exposure!)
    // Frame 4: t=3000, ask=50040.0  -> receives ORD-SAMEMS and ORD-RISK1 fills @ 50040.0
    // Frame 5: t=4000, ask=50050.0  -> FINAL FRAME! emit ORD-FINAL (must NOT submit or phantom-fill!)
    let parquet = write_l2_parquet(
        dir.path(),
        "btc_l2.parquet",
        &[
            (1000, "50000.0", "50001.0"),
            (1500, "50009.0", "50010.0"),
            (2000, "50019.0", "50020.0"),
            (2000, "50029.0", "50030.0"),
            (3000, "50039.0", "50040.0"),
            (4000, "50049.0", "50050.0"),
        ],
    );

    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let inst_id = decoder.instrument().id();
    let trader_id = TraderId::from("TRADER-001");
    let strat_id = StrategyId::from("VELO-BT-S1");

    let seen_frames = Arc::new(Mutex::new(Vec::new()));
    let seen_fills = Arc::new(Mutex::new(Vec::new()));
    let handler = ScriptedStrategy {
        trader_id,
        strategy_id: strat_id,
        instrument_id: inst_id,
        seen_frames: Arc::clone(&seen_frames),
        seen_fills: Arc::clone(&seen_fills),
        orders_on_frame: vec![
            (
                0,
                "ORD-F0".to_owned(),
                "0.10000".to_owned(),
                Decimal::from(5_000),
            ),
            (
                1,
                "ORD-CROSSBATCH".to_owned(),
                "0.10000".to_owned(),
                Decimal::from(5_000),
            ),
            (
                2,
                "ORD-SAMEMS".to_owned(),
                "0.10000".to_owned(),
                Decimal::from(5_000),
            ),
            // At frame 3, open position plus the pending order totals 0.3 BTC (~15,000 USD). With max_market_exposure = 22,000:
            // ORD-RISK1 (5,000 -> total 20,000 <= 22,000) is ADMITTED and reserved;
            // ORD-RISK2 (5,000 -> total 25,000 > 22,000) MUST BE DENIED by RiskAdmissionGate reservation!
            (
                3,
                "ORD-RISK1".to_owned(),
                "0.10000".to_owned(),
                Decimal::from(5_000),
            ),
            (
                3,
                "ORD-RISK2".to_owned(),
                "0.10000".to_owned(),
                Decimal::from(5_000),
            ),
            (
                5,
                "ORD-FINAL".to_owned(),
                "0.01000".to_owned(),
                Decimal::from(500),
            ),
        ],
        frame_idx: 0,
    };

    let risk_gate = RiskAdmissionGate::in_memory_with_config(velo_storage::PersistedRiskConfig {
        max_order_notional: Some(Decimal::from(10_000)),
        max_market_exposure: Some(Decimal::from(22_000)),
        ..Default::default()
    })
    .unwrap();
    let telemetry = BridgeTelemetry::default();

    let mut handle = velod::engine_adapters::spawn_backtest_host(
        decoder,
        BacktestRunConfig {
            job_id: 1,
            trader_id,
            venue: Venue::from("HYPERLIQUID"),
            parquet_path: parquet,
            from_ms: 1000,
            to_ms: 5000,
            initial_balance: Money::new(100_000.0, Currency::USDC()),
            latency_ms: 0,
            mode: BacktestRunMode::Batch { chunk_frames: 2 },
            risk_gate,
            strategies: vec![MountedBacktestStrategy {
                strategy_id: strat_id,
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id: inst_id,
                        extra_instruments: vec![],
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                        mark_funding: false,
                        timer_ms: None,
                        role_gate: None,
                    },
                    handler: Box::new(handler),
                },
                telemetry: telemetry.clone(),
            }],
        },
    )
    .unwrap();

    let final_status = handle.wait_blocking();
    assert_eq!(
        final_status.state,
        ReplayState::Completed,
        "Backtest failed: {:?}",
        final_status.error
    );
    assert_eq!(final_status.frames, 6);

    // 1. Verify Frame 0 through Frame 5 ALL consumed in exact order (zero missed frames!)
    let frames = seen_frames.lock().unwrap().clone();
    assert_eq!(frames.len(), 6);
    assert_eq!(frames[0], (1000, Decimal::from(50001)));
    assert_eq!(frames[1], (1500, Decimal::from(50010)));
    assert_eq!(frames[2], (2000, Decimal::from(50020)));
    assert_eq!(frames[3], (2000, Decimal::from(50030)));
    assert_eq!(frames[4], (3000, Decimal::from(50040)));
    assert_eq!(frames[5], (4000, Decimal::from(50050)));

    // 2. Verify strict next-frame matching prices (normal, cross-batch, same-ms, risk-reserved)
    let snap = handle.snapshot();
    let fill_prices: Vec<(String, Decimal)> = snap
        .fills
        .iter()
        .map(|f| {
            (
                f.client_order_id.unwrap().to_string(),
                f.last_px.as_decimal().normalize(),
            )
        })
        .collect();

    assert_eq!(
        fill_prices,
        vec![
            ("ORD-F0".to_owned(), Decimal::from(50010)),
            ("ORD-CROSSBATCH".to_owned(), Decimal::from(50020)),
            ("ORD-SAMEMS".to_owned(), Decimal::from(50040)),
            ("ORD-RISK1".to_owned(), Decimal::from(50040)),
        ],
        "Expected strict next-frame fills (no Frame 0 fill, no ORD-RISK2, no ORD-FINAL phantom fill)"
    );

    // 3. Verify strategy received execution callbacks for all 4 fills
    let strat_fills = seen_fills.lock().unwrap().clone();
    assert_eq!(strat_fills.len(), 4);

    // 4. Verify Final-Frame unsubmitted command is counted and NEVER phantom-filled!
    let summary = final_status
        .summary
        .expect("BacktestSummary must be populated");
    assert_eq!(summary.frames, 6);
    assert_eq!(summary.fill_count, 4);
    assert_eq!(summary.pending_unsubmitted_commands, 1);
    assert!(summary.final_balance.is_some());
    assert!(summary.final_equity.is_some());
    assert_eq!(snap.positions.len(), 1);
    assert_eq!(
        snap.positions[0].quantity.as_decimal().normalize(),
        Decimal::new(4, 1)
    );
}

#[test]
fn backtest_drawdown_counts_intrachunk_price_changes() {
    let run = |low_ms| {
        let dir = TempDir::new().unwrap();
        let parquet = write_l2_parquet(
            dir.path(),
            "drawdown.parquet",
            &[
                (1000, "50000.0", "50001.0"),
                (1500, "50000.0", "50001.0"),
                (2000, "60000.0", "60001.0"),
                (low_ms, "40000.0", "40001.0"),
                (2500, "50000.0", "50001.0"),
            ],
        );
        let summary = run_drawdown_fixture(
            false,
            parquet,
            vec![(
                0,
                "ORD-DD".to_owned(),
                "0.1".to_owned(),
                Decimal::from(5001),
            )],
        );
        assert_eq!(summary.fill_count, 1);
        summary
    };
    assert_eq!(run(2001).max_drawdown, Decimal::from(2000));
    // At equal visibility time the intermediate 60,000 bid cannot set a peak.
    // The loss from initial equity is 0.1 * (50,001 - 40,000) plus the entry fee.
    let same_time = run(2000);
    assert_eq!(
        same_time.max_drawdown,
        Decimal::new(10001, 1) + same_time.total_fees
    );
}

#[test]
fn backtest_drawdown_revalues_after_fills_at_the_same_quote() {
    let dir = TempDir::new().unwrap();
    let parquet = write_l2_parquet(
        dir.path(),
        "drawdown-unchanged-mark.parquet",
        &[1000, 1001, 1002].map(|t| (t, "50000.0", "50001.0")),
    );
    let summary = run_drawdown_fixture(
        true,
        parquet,
        vec![
            (
                0,
                "ORD-DD-1".to_owned(),
                "0.1".to_owned(),
                Decimal::from(5001),
            ),
            (
                1,
                "ORD-DD-2".to_owned(),
                "0.1".to_owned(),
                Decimal::from(5001),
            ),
        ],
    );
    assert_eq!(summary.fill_count, 2);
    assert_eq!(summary.final_balance, summary.initial_balance);
    assert_eq!(summary.max_drawdown, Decimal::new(2, 1));
}

fn run_drawdown_fixture(
    zero_fees: bool,
    parquet: PathBuf,
    orders_on_frame: Vec<(usize, String, String, Decimal)>,
) -> BacktestSummary {
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument_id = decoder.instrument().id();
    let trader_id = TraderId::from("TRADER-001");
    let strategy_id = StrategyId::from("VELO-BT-DD");
    let handler = ScriptedStrategy {
        trader_id,
        strategy_id,
        instrument_id,
        seen_frames: Arc::default(),
        seen_fills: Arc::default(),
        orders_on_frame,
        frame_idx: 0,
    };
    let initial_balance = Money::new(100_000.0, Currency::USDC());
    let mut spec = simulated_venue_spec_for_hyperliquid(initial_balance).unwrap();
    if zero_fees {
        spec.maker_fee = Decimal::ZERO;
        spec.taker_fee = Decimal::ZERO;
    }
    let mut handle = BacktestHostHandle::spawn(
        spec,
        ReplayBacktestSource::new(decoder),
        BacktestRunConfig {
            job_id: 3,
            trader_id,
            venue: instrument_id.venue,
            parquet_path: parquet,
            from_ms: 1000,
            to_ms: 3000,
            initial_balance,
            latency_ms: 0,
            mode: BacktestRunMode::Batch { chunk_frames: 5 },
            risk_gate: RiskAdmissionGate::in_memory(),
            strategies: vec![MountedBacktestStrategy {
                strategy_id,
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id,
                        extra_instruments: vec![],
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                        mark_funding: false,
                        timer_ms: None,
                        role_gate: None,
                    },
                    handler: Box::new(handler),
                },
                telemetry: BridgeTelemetry::default(),
            }],
        },
    )
    .unwrap();
    let status = handle.wait_blocking();
    assert_eq!(status.state, ReplayState::Completed, "{status:?}");
    status.summary.unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn replay_mode_supports_speed_pause_resume_and_interactive_manual_order() {
    let dir = TempDir::new().unwrap();
    // 5 frames spaced 100ms apart at speed 1x => ~400ms total playback window
    let parquet = write_l2_parquet(
        dir.path(),
        "replay_l2.parquet",
        &[
            (1000, "50000.0", "50001.0"),
            (1100, "50005.0", "50006.0"),
            (1200, "50010.0", "50011.0"),
            (1300, "50015.0", "50016.0"),
            (1400, "50020.0", "50021.0"),
        ],
    );

    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();

    let mut handle = velod::engine_adapters::spawn_backtest_host(
        decoder,
        BacktestRunConfig {
            job_id: 2,
            trader_id: TraderId::from("TRADER-001"),
            venue: Venue::from("HYPERLIQUID"),
            parquet_path: parquet,
            from_ms: 1000,
            to_ms: 2000,
            initial_balance: Money::new(100_000.0, Currency::USDC()),
            latency_ms: 0,
            mode: BacktestRunMode::Replay {
                speed: Decimal::ONE,
            },
            risk_gate: RiskAdmissionGate::in_memory(),
            strategies: vec![],
        },
    )
    .unwrap();

    // Wait for first frame to process so a quote is cached
    tokio::time::timeout(Duration::from_secs(3), async {
        while handle.replay_status().frames == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Replay did not process frame 0");

    // Pause replay
    let paused = handle.pause().await.unwrap();
    assert_eq!(paused.state, ReplayState::Paused);
    let frames_at_pause = paused.frames;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        handle.replay_status().frames,
        frames_at_pause,
        "Replay must not advance frames while paused"
    );

    // Insert interactive manual market buy order while paused!
    let buy_cmd = Command::parse_repl("buy 0.1").unwrap();
    let buy_res = handle
        .execute_manual_command(buy_cmd, Some("BTC".to_owned()))
        .await
        .unwrap();
    assert!(matches!(buy_res.exchange, Some(ExchangeResult::Order(_))));

    // Resume replay and wait for completion
    let resumed = handle.resume().await.unwrap();
    assert_eq!(resumed.state, ReplayState::Running);

    let final_status =
        tokio::task::spawn_blocking(move || (handle.wait_blocking(), handle.snapshot()))
            .await
            .unwrap();
    assert_eq!(final_status.0.state, ReplayState::Completed);
    assert_eq!(final_status.0.frames, 5);
    assert!(
        !final_status.1.fills.is_empty(),
        "Interactive manual order inserted during replay must match and fill in BacktestEngine"
    );
    assert_eq!(final_status.1.positions.len(), 1);
}

#[test]
fn backtest_engine_executes_batch_submit_order_list_isomorphically() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use velo_command::strategy::{StrategyBatchOrder, StrategyTimeInForce};
    use velod::order_planner::{OrderPlanner, PlanContext, PlannedSubmission};

    let dir = TempDir::new().unwrap();
    let parquet_path = write_l2_parquet(
        dir.path(),
        "btc_batch_l2.parquet",
        &[
            (1000, "50000.0", "50010.0"),
            (2000, "50000.0", "50010.0"),
            (3000, "49800.0", "49810.0"),
            (4000, "50200.0", "50210.0"),
        ],
    );

    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();
    let trader_id = TraderId::from("TRADER-BT");
    let sid = StrategyId::from("VELO-BT-BATCH-S2");

    struct BatchTestHandler {
        submitted: bool,
        trader_id: TraderId,
        instrument: nautilus_model::instruments::InstrumentAny,
        strategy_id: StrategyId,
        accepted_count: Arc<AtomicUsize>,
        filled_count: Arc<AtomicUsize>,
    }

    impl BacktestStepHandler for BatchTestHandler {
        fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
            for ev in &input.execution_events {
                match ev {
                    StrategyExecutionEvent::OrderAccepted(_) => {
                        self.accepted_count.fetch_add(1, Ordering::SeqCst);
                    }
                    StrategyExecutionEvent::OrderFilled(_) => {
                        self.filled_count.fetch_add(1, Ordering::SeqCst);
                    }
                    _ => {}
                }
            }
            if !self.submitted {
                self.submitted = true;
                let legs = vec![
                    StrategyBatchOrder::Limit {
                        side: OrderSide::Buy,
                        amount: "0.01".into(),
                        price: "49900".into(),
                        tif: Some(StrategyTimeInForce::Gtc),
                        reduce_only: false,
                    },
                    StrategyBatchOrder::Limit {
                        side: OrderSide::Buy,
                        amount: "0.01".into(),
                        price: "49850".into(),
                        tif: Some(StrategyTimeInForce::Gtc),
                        reduce_only: false,
                    },
                ];
                let PlannedSubmission::List {
                    orders,
                    params,
                    risk,
                } = OrderPlanner::plan_batch(
                    &legs,
                    &PlanContext {
                        trader_id: self.trader_id,
                        strategy_id: self.strategy_id,
                        instrument: &self.instrument,
                        quote: input.quote,
                        mark_price: None,
                        available_quote_balance: Some(Decimal::from(100_000)),
                        open_position_qty: None,
                        ts_init: UnixNanos::from(input.ts_event_ns),
                    },
                )
                .unwrap()
                else {
                    panic!("expected batch list");
                };
                return BacktestStepOutput {
                    commands: vec![BufferedStrategyCommand::SubmitOrderList {
                        orders,
                        position_id: None,
                        params,
                        risk,
                    }],
                    faulted: None,
                };
            }
            BacktestStepOutput::default()
        }
    }

    let accepted_count = Arc::new(AtomicUsize::new(0));
    let filled_count = Arc::new(AtomicUsize::new(0));
    let handler = BatchTestHandler {
        submitted: false,
        trader_id,
        instrument,
        strategy_id: sid,
        accepted_count: Arc::clone(&accepted_count),
        filled_count: Arc::clone(&filled_count),
    };

    let mut handle = velod::engine_adapters::spawn_backtest_host(
        decoder,
        BacktestRunConfig {
            job_id: 3,
            trader_id,
            venue: Venue::from("HYPERLIQUID"),
            parquet_path,
            from_ms: 1000,
            to_ms: 5000,
            initial_balance: Money::new(100_000.0, Currency::USDC()),
            latency_ms: 0,
            mode: BacktestRunMode::Batch { chunk_frames: 4 },
            risk_gate: RiskAdmissionGate::in_memory(),
            strategies: vec![MountedBacktestStrategy {
                strategy_id: sid,
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id: inst_id,
                        extra_instruments: vec![],
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                        mark_funding: false,
                        timer_ms: None,
                        role_gate: None,
                    },
                    handler: Box::new(handler),
                },
                telemetry: BridgeTelemetry::default(),
            }],
        },
    )
    .unwrap();
    let status = handle.wait_blocking();
    assert_eq!(
        status.state,
        ReplayState::Completed,
        "Backtest failed: {:?}",
        status.error
    );
    let snap = handle.snapshot();
    assert_eq!(
        snap.fills.len(),
        2,
        "Both limit legs in batch SubmitOrderList must fill when price drops to 49810"
    );
    assert!(accepted_count.load(Ordering::SeqCst) >= 2);
    assert_eq!(filled_count.load(Ordering::SeqCst), 2);
}

#[test]
fn backtest_engine_executes_native_normal_tpsl_bracket_and_cancels_sibling() {
    use nautilus_model::{enums::OrderSide, identifiers::StrategyId};
    use velo_command::strategy::{StrategyTimeInForce, StrategyTrade};
    use velo_engine_core::order_planner::{
        OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission,
    };

    let dir = TempDir::new().unwrap();
    // Entry Buy limit @ 50001 -> price rises to 50500 (TP @ 50400 triggers!) -> drops to 49000 (SL @ 49500 must already be canceled!)
    let parquet_path = write_l2_parquet(
        dir.path(),
        "tpsl_bracket.parquet",
        &[
            (1000, "50000.00", "50001.00"),
            (2000, "50000.00", "50001.00"),
            (3000, "50450.00", "50460.00"),
            (4000, "49000.00", "49010.00"),
        ],
    );

    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let inst = decoder.instrument().clone();
    let inst_id = inst.id();
    let sid = StrategyId::from("VELO-STRAT-TPSL-1");

    struct TpslHandler {
        inst: nautilus_model::instruments::InstrumentAny,
        sid: StrategyId,
        sent: bool,
    }
    impl BacktestStepHandler for TpslHandler {
        fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
            if self.sent {
                return BacktestStepOutput::default();
            }
            let Some(quote) = input.quote else {
                return BacktestStepOutput::default();
            };
            self.sent = true;
            let trade = StrategyTrade::Limit {
                instrument_id: self.inst.id(),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                price: "50001".into(),
                tif: Some(StrategyTimeInForce::Gtc),
                sl: Some("49500".into()),
                tp: Some("50400".into()),
                reduce_only: false,
                ttl_ms: None,
                client_order_id: Some("BRK-1".into()),
            };
            let ctx = PlanContext {
                trader_id: TraderId::from("TRADER-BT-TPSL"),
                strategy_id: self.sid,
                instrument: &self.inst,
                quote: Some(quote),
                mark_price: None,
                available_quote_balance: Some(Decimal::from(100_000)),
                open_position_qty: None,
                ts_init: UnixNanos::from(input.ts_event_ns),
            };
            let PlannedStrategyTrade::Submit(sub) =
                OrderPlanner::plan_strategy_trade(&trade, &ctx).unwrap()
            else {
                panic!("expected submit");
            };
            let PlannedSubmission::List {
                orders,
                params,
                risk,
            } = *sub
            else {
                panic!("expected OTO/OCO list");
            };
            assert_eq!(orders.len(), 3);
            BacktestStepOutput {
                commands: vec![BufferedStrategyCommand::SubmitOrderList {
                    orders,
                    position_id: None,
                    params,
                    risk,
                }],
                faulted: None,
            }
        }
    }

    let mut handle = velod::engine_adapters::spawn_backtest_host(
        decoder,
        BacktestRunConfig {
            job_id: 99,
            trader_id: TraderId::from("TRADER-BT-TPSL"),
            venue: Venue::from("HYPERLIQUID"),
            parquet_path,
            from_ms: 1000,
            to_ms: 5000,
            initial_balance: Money::new(100_000.0, Currency::USDC()),
            latency_ms: 0,
            mode: BacktestRunMode::Batch { chunk_frames: 4 },
            risk_gate: RiskAdmissionGate::in_memory(),
            strategies: vec![MountedBacktestStrategy {
                strategy_id: sid,
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id: inst_id,
                        extra_instruments: vec![],
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                        mark_funding: false,
                        timer_ms: None,
                        role_gate: None,
                    },
                    handler: Box::new(TpslHandler {
                        inst,
                        sid,
                        sent: false,
                    }),
                },
                telemetry: BridgeTelemetry::default(),
            }],
        },
    )
    .unwrap();
    let status = handle.wait_blocking();
    assert_eq!(
        status.state,
        ReplayState::Completed,
        "Backtest failed: {:?}",
        status.error
    );
    let snap = handle.snapshot();
    // Entry fills on frame 2; TP @ 50400 triggers on frame 3; SL @ 49500 is OCO-canceled before frame 4!
    assert_eq!(
        snap.fills.len(),
        2,
        "Expected entry + TP fill (and OCO-canceled SL), got fills: {:?}, orders: {:?}",
        snap.fills,
        snap.orders,
    );
    assert!(
        snap.positions.is_empty(),
        "Expected flat position after TP fill: {:?}",
        snap.positions
    );
}
