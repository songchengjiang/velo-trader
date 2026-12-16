use super::*;
use std::collections::{HashSet, VecDeque};

use crate::{
    backtest_strategy_core::plan_backtest_trade,
    bridge::{BacktestStepInput, BacktestStepOutput},
    risk_gate::ProposedRiskOrder,
};
use nautilus_common::cache::Cache;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas},
    enums::BookAction,
    types::{Price, Quantity},
};
use velo_command::{command::Command, strategy::StrategyTrade};

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";

struct Books {
    panic_on_batch: bool,
    funding: FundingPlan,
    instruments: Vec<InstrumentAny>,
    frames: VecDeque<BacktestDecodedFrame>,
    warmup_before: u64,
    chunk: usize,
}

impl Books {
    fn new(markets: &[&str], closes: &[[f64; 2]]) -> Self {
        Self::timed(markets, (1..).step_by(450).zip(closes.iter().copied()))
    }

    fn timed(markets: &[&str], closes: impl IntoIterator<Item = (u64, [f64; 2])>) -> Self {
        let instruments: Vec<_> = markets
            .iter()
            .map(|id| test_perp_instrument(id, Currency::USDC()))
            .collect();
        let mut frames = VecDeque::new();
        for (index, (time_ms, prices)) in closes.into_iter().enumerate() {
            let ts = UnixNanos::from(time_ms * 1_000_000);
            let sequence = index as u64 + 1;
            for instrument in &instruments {
                let id = instrument.id();
                let mid = prices[usize::from(id == InstrumentId::from(ETH))];
                let bid = Price::new(mid - 0.1, 2);
                let ask = Price::new(mid + 0.1, 2);
                let size = Quantity::from("3.0000");
                let level = |side, price, flags| {
                    OrderBookDelta::new(
                        id,
                        BookAction::Add,
                        BookOrder::new(side, price, size, 0),
                        flags,
                        sequence,
                        ts,
                        ts,
                    )
                };
                let book = OrderBookDeltas::new(
                    id,
                    vec![
                        OrderBookDelta::clear(id, sequence, ts, ts),
                        level(OrderSide::Buy, bid, 0),
                        level(OrderSide::Sell, ask, 0x80),
                    ],
                );
                frames.push_back(BacktestDecodedFrame {
                    time_ms,
                    quote_frames: vec![(id, sequence)],
                    data: vec![
                        Data::BookDeltas(Box::new(book)),
                        Data::Quote(QuoteTick::new(id, bid, ask, size, size, ts, ts)),
                    ],
                });
            }
        }
        Self {
            panic_on_batch: false,
            funding: FundingPlan::default(),
            instruments,
            frames,
            warmup_before: 0,
            chunk: 1,
        }
    }
}

impl BacktestDataSource for Books {
    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        Ok(Some(self.funding.clone()))
    }
    fn record_ledger(&self) -> bool {
        true
    }
    fn instrument(&self) -> &InstrumentAny {
        &self.instruments[0]
    }
    fn instruments(&self) -> Vec<InstrumentAny> {
        self.instruments.clone()
    }
    fn open_stream(
        mut self: Box<Self>,
        _: &Path,
        _: u64,
        _: u64,
        chunk: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
        self.chunk = chunk;
        Ok(self)
    }
}

impl BacktestDataStream for Books {
    fn next_warmup_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        if self
            .frames
            .front()
            .is_some_and(|frame| frame.time_ms < self.warmup_before)
        {
            assert_eq!(self.chunk, 1);
            return self.next_batch();
        }
        Ok(None)
    }

    fn next_decoded_frame(&mut self) -> anyhow::Result<Option<BacktestDecodedFrame>> {
        Ok(self.frames.pop_front())
    }

    fn next_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        if self.panic_on_batch {
            panic!("simulated stream panic");
        }
        // Deliberately split equal timestamps, even when a catalog would align them.
        let Some(first) = self.frames.front() else {
            return Ok(None);
        };
        let mut batch = BacktestDataBatch {
            first_time_ms: first.time_ms,
            last_time_ms: first.time_ms,
            frames: 0,
            quote_frames: vec![],
            data: vec![],
        };
        for frame in self.frames.drain(..self.chunk.min(self.frames.len())) {
            batch.data.extend(frame.data);
            batch.quote_frames.extend(frame.quote_frames);
            batch.last_time_ms = frame.time_ms;
            batch.frames += 1;
        }
        Ok(Some(batch))
    }
}

async fn pause_after(host: &BacktestHostHandle, count: u64) {
    let mut status = host.subscribe_status();
    tokio::time::timeout(
        Duration::from_secs(5),
        status.wait_for(|s| s.frames >= count),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(host.pause().await.unwrap().frames, count);
}

async fn submit(host: &BacktestHostHandle, expr: &str, market: &str) -> ClientOrderId {
    let receipt = host
        .execute_manual_command(Command::parse_repl(expr).unwrap(), Some(market.to_owned()))
        .await
        .unwrap();
    let Some(ExchangeResult::Order(order)) = receipt.exchange else {
        panic!("{receipt:?}")
    };
    assert_eq!(order.order_status, OrderStatus::Initialized);
    order.client_order_id.unwrap()
}

async fn command(host: &BacktestHostHandle, expr: &str) -> Result<ExchangeResult, CommandError> {
    Ok(host
        .execute_manual_command(Command::parse_repl(expr).unwrap(), Some(BTC.to_owned()))
        .await?
        .exchange
        .unwrap())
}

#[test]
fn paused_multi_limit_cancel_releases_budget_atomically() {
    run_test(async {
        let (mut host, gate) = paused_replay().await;
        let first = submit(&host, "limit buy 0.0100 89", BTC).await;
        let second = submit(&host, "limit buy 0.0100 90", BTC).await;
        command(&host, &format!("cancel {first}")).await.unwrap();
        assert!(!budget_available(&gate, BTC));
        cancel_batch(&host, "cancel-all", &[second], &[]).await;
        assert!(budget_available(&gate, BTC));
        host.resume().await.unwrap();
        assert_eq!(host.wait_blocking().state, ReplayState::Completed);
        assert!(host.snapshot().orders.is_empty());
        assert!(host.snapshot().fills.is_empty());
    });
}

async fn cancel_batch(
    host: &BacktestHostHandle,
    expr: &str,
    canceled: &[ClientOrderId],
    pending: &[ClientOrderId],
) {
    let receipt = command(host, expr).await.unwrap();
    let ExchangeResult::CancelBatch(report) = receipt else {
        panic!("expected cancellation statuses for {expr}, got {receipt:?}")
    };
    assert_eq!(report.canceled, canceled.len());
    assert_eq!(report.unknown, pending.len());
    assert_eq!(report.items.len(), canceled.len() + pending.len());
    assert_eq!(report.rejected + report.not_sent + report.omitted, 0);
    for (status, expected) in [
        (CancelBatchStatus::Canceled, canceled),
        (CancelBatchStatus::Unknown, pending),
    ] {
        assert_eq!(
            report
                .items
                .iter()
                .filter(|item| item.status == status)
                .map(|item| item.order_id.clone())
                .collect::<HashSet<_>>(),
            expected.iter().map(ToString::to_string).collect()
        );
    }
}

fn budget_available(gate: &RiskAdmissionGate, market: &str) -> bool {
    let probe = ProposedRiskOrder {
        client_order_id: ClientOrderId::from("TEST-BUDGET"),
        instrument_id: InstrumentId::from(market),
        strategy_id: None,
        side: OrderSide::Buy,
        price: Price::from("10.00"),
        quantity: Decimal::ONE,
        reduce_only: false,
        notional: Some(Decimal::from(10)),
        is_resting_limit: false,
    };
    match gate.admit(std::slice::from_ref(&probe)) {
        Ok(()) => {
            gate.release(&probe.client_order_id);
            true
        }
        Err(err) => {
            assert_eq!(err.code, "risk_market_limit");
            false
        }
    }
}

fn reserve_dummy(gate: &RiskAdmissionGate, cid: ClientOrderId, market: &str) {
    gate.admit(&[ProposedRiskOrder {
        client_order_id: cid,
        instrument_id: InstrumentId::from(market),
        strategy_id: None,
        side: OrderSide::Buy,
        price: Price::from("1.00"),
        quantity: Decimal::ONE,
        reduce_only: false,
        notional: Some(Decimal::ONE),
        is_resting_limit: false,
    }])
    .unwrap();
}

async fn paused_replay() -> (BacktestHostHandle, RiskAdmissionGate) {
    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000.0, Currency::USDC());
    let mut cfg = test_run_config(venue, balance);
    cfg.mode = BacktestRunMode::Replay {
        speed: Decimal::new(2, 1),
    };
    cfg.risk_gate = RiskAdmissionGate::in_memory_with_config(velo_storage::PersistedRiskConfig {
        max_market_exposure: Some(Decimal::from(10)),
        ..velo_storage::PersistedRiskConfig::default()
    })
    .unwrap();
    cfg.latency_ms = 100;
    let gate = cfg.risk_gate.clone();
    let host = BacktestHostHandle::spawn(
        test_simulated_venue_spec(venue, balance),
        Books::timed(
            &[BTC, ETH],
            [
                (1, [100.0; 2]),
                (151, [100.0; 2]),
                (226, [80.0, 100.0]),
                (301, [80.0, 100.0]),
                (376, [80.0, 100.0]),
            ],
        ),
        cfg,
    )
    .unwrap();
    pause_after(&host, 2).await;
    (host, gate)
}

fn run_test(future: impl std::future::Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(future);
}

#[test]
fn manual_latency_starts_at_window_open_then_tracks_active_replay_time() {
    run_test(async {
        let venue = Venue::from("HYPERLIQUID");
        let balance = Money::new(10_000.0, Currency::USDC());
        let mut cfg = test_run_config(venue, balance);
        cfg.from_ms = 1000;
        cfg.to_ms = 2000;
        cfg.latency_ms = 500;
        cfg.mode = BacktestRunMode::Replay {
            speed: Decimal::new(5, 1),
        };
        let mut books = Books::timed(
            &[BTC],
            [100, 1300, 1500, 1800].into_iter().map(|t| (t, [100.; 2])),
        );
        books.warmup_before = cfg.from_ms;
        let mut host =
            BacktestHostHandle::spawn(test_simulated_venue_spec(venue, balance), books, cfg)
                .unwrap();
        assert_eq!(host.pause().await.unwrap().frames, 0);
        let first = submit(&host, "buy 0.0100", BTC).await;
        host.resume().await.unwrap();
        pause_after(&host, 1).await;
        assert!(host.snapshot().fills.is_empty(), "too early at 1300 ms");
        let second = submit(&host, "buy 0.0100", BTC).await;
        host.resume().await.unwrap();
        assert_eq!(host.wait_blocking().state, ReplayState::Completed);
        let snap = host.snapshot();
        assert_eq!(snap.orders.len(), 2);
        assert_eq!(snap.fills.len(), 2);
        for (i, cid, decision, fill) in [(0, first, 1000, 1500), (1, second, 1300, 1800)] {
            assert_eq!(snap.orders[i].client_order_id, Some(cid));
            assert_eq!(snap.orders[i].ts_accepted.as_millis(), decision);
            assert_eq!(snap.fills[i].client_order_id, Some(cid));
            assert_eq!(snap.fills[i].ts_event.as_millis(), fill);
        }
    });
}

#[test]
fn paused_single_cancel_releases_once_and_never_dispatches() {
    run_test(async {
        let (mut host, gate) = paused_replay().await;
        let cid = submit(&host, "buy 0.0100", BTC).await;
        assert!(!budget_available(&gate, BTC));
        assert!(
            command(&host, &format!("cancel {cid} --symbol ETH"))
                .await
                .is_err()
        );
        assert!(!budget_available(&gate, BTC));
        let cmd = format!("cancel {cid}");
        let ExchangeResult::Cancel(receipt) = command(&host, &cmd).await.unwrap() else {
            panic!()
        };
        assert_eq!(receipt.order_id, cid.to_string());
        assert!(budget_available(&gate, BTC));

        // Reuse the CID to catch an accidental second release on retry or stop.
        reserve_dummy(&gate, cid, BTC);
        assert_eq!(
            command(&host, &cmd).await.unwrap_err().code,
            "order_not_found"
        );
        cancel_batch(&host, "cancel-all", &[], &[]).await;
        host.resume().await.unwrap();
        assert_eq!(host.wait_blocking().state, ReplayState::Completed);
        assert!(host.snapshot().orders.is_empty());
        assert!(host.snapshot().fills.is_empty());
        assert!(!budget_available(&gate, BTC));
        gate.release(&cid);
        assert!(budget_available(&gate, BTC));
    });
}

async fn live_order_status(host: &BacktestHostHandle, cid: ClientOrderId) -> OrderStatus {
    let res = host
        .query_live_cache(
            velo_command::command::QueryTarget::Order {
                order_id: cid.to_string(),
            },
            None,
        )
        .await
        .unwrap();
    let Some(ExchangeResult::OrderStatus(Some(order))) = res.exchange else {
        panic!("expected live order status for {cid}");
    };
    order.order_status
}

async fn live_open_orders(host: &BacktestHostHandle) -> Vec<OrderStatusReport> {
    let res = host
        .query_live_cache(
            velo_command::command::QueryTarget::Orders { symbol: None },
            None,
        )
        .await
        .unwrap();
    let Some(ExchangeResult::Orders(orders)) = res.exchange else {
        panic!("expected live open orders");
    };
    orders
}

async fn live_fills(host: &BacktestHostHandle) -> Vec<FillReport> {
    let res = host
        .query_live_cache(
            velo_command::command::QueryTarget::Fills { symbol: None },
            None,
        )
        .await
        .unwrap();
    let Some(ExchangeResult::Fills(fills)) = res.exchange else {
        panic!("expected live fills");
    };
    fills
}

#[test]
fn paused_single_resting_cancel_can_lose_to_a_fill_before_the_deadline() {
    run_test(async {
        let (mut host, cid) = queue_resting_cancel(90).await;
        host.resume().await.unwrap();
        pause_after(&host, 6).await; // 226 ms, before the cancel is eligible at 251 ms.
        assert_eq!(live_order_status(&host, cid).await, OrderStatus::Filled);
        assert_eq!(
            command(&host, &format!("cancel {cid}"))
                .await
                .unwrap_err()
                .code,
            "cancel_failed"
        );
        host.resume().await.unwrap();
        assert_eq!(host.wait_blocking().state, ReplayState::Completed);
        let snapshot = host.snapshot();
        assert_eq!(snapshot.orders[0].order_status, OrderStatus::Filled);
        assert_eq!(snapshot.fills.len(), 1);
        assert_eq!(snapshot.fills[0].client_order_id, Some(cid));
    });
}

#[test]
fn paused_single_resting_cancel_waits_for_an_eligible_book() {
    run_test(async {
        let (mut host, cid) = queue_resting_cancel(70).await;
        host.resume().await.unwrap();
        pause_after(&host, 6).await; // 226 ms, still inside the 100 ms latency window.
        assert_eq!(live_order_status(&host, cid).await, OrderStatus::Accepted);
        host.resume().await.unwrap();
        pause_after(&host, 8).await; // 301 ms, first book after the 251 ms deadline.
        assert_eq!(live_order_status(&host, cid).await, OrderStatus::Canceled);
        let ExchangeResult::Cancel(confirmed) =
            command(&host, &format!("cancel {cid}")).await.unwrap()
        else {
            panic!("expected an acknowledged cancellation")
        };
        assert_eq!(confirmed.order_id, cid.to_string());
        host.resume().await.unwrap();
        assert_eq!(host.wait_blocking().state, ReplayState::Completed);
        let snapshot = host.snapshot();
        assert_eq!(snapshot.orders[0].client_order_id, Some(cid));
        assert_eq!(snapshot.orders[0].order_status, OrderStatus::Canceled);
        assert!(snapshot.fills.is_empty());
    });
}

async fn queue_resting_cancel(limit: u64) -> (BacktestHostHandle, ClientOrderId) {
    let (host, _) = paused_replay().await;
    let cid = submit(&host, &format!("limit buy 0.0100 {limit}"), BTC).await;
    host.resume().await.unwrap();
    pause_after(&host, 4).await; // 151 ms
    let resting = live_open_orders(&host).await;
    assert_eq!(resting[0].client_order_id, Some(cid));
    assert_eq!(resting[0].order_status, OrderStatus::Accepted);
    cancel_batch(&host, &format!("cancel {cid}"), &[], &[cid]).await;
    assert_eq!(live_order_status(&host, cid).await, OrderStatus::Accepted);
    assert!(live_fills(&host).await.is_empty());
    (host, cid)
}

#[test]
fn paused_bulk_cancel_is_scoped_and_combines_resting_and_unsent_orders() {
    run_test(async {
        let (mut host, gate) = paused_replay().await;
        let eth = submit(&host, "buy 0.0100", ETH).await;
        let crossing = submit(&host, "limit buy 0.0100 90", BTC).await;
        let resting = submit(&host, "limit buy 0.0100 70", BTC).await;
        let first = submit(&host, "buy 0.0100", BTC).await;
        let ExchangeResult::Cancel(single) =
            command(&host, &format!("cancel {first}")).await.unwrap()
        else {
            panic!()
        };
        assert_eq!(single.order_id, first.to_string());
        cancel_batch(&host, "cancel-all --symbol ETH", &[eth], &[]).await;
        assert!(budget_available(&gate, ETH));
        assert!(!budget_available(&gate, BTC));
        reserve_dummy(&gate, eth, ETH);
        cancel_batch(&host, "cancel-all --symbol ETH", &[], &[]).await;
        host.resume().await.unwrap();
        pause_after(&host, 4).await;
        assert!(!budget_available(&gate, BTC));
        let a = submit(&host, "buy 0.0100", BTC).await;
        let b = submit(&host, "sell 0.0100", BTC).await;
        assert!(!budget_available(&gate, BTC));
        cancel_batch(&host, "cancel-all", &[a, b], &[crossing, resting]).await;
        let status = |snapshot: &BacktestSnapshot, cid| {
            snapshot
                .orders
                .iter()
                .find(|o| o.client_order_id == Some(cid))
                .unwrap()
                .order_status
        };
        let open = live_open_orders(&host).await;
        assert_eq!(open.len(), 2);
        assert_eq!(
            live_order_status(&host, crossing).await,
            OrderStatus::Accepted
        );
        assert_eq!(
            live_order_status(&host, resting).await,
            OrderStatus::Accepted
        );
        assert!(live_fills(&host).await.is_empty());
        reserve_dummy(&gate, a, BTC);
        assert_eq!(
            command(&host, &format!("cancel {a}"))
                .await
                .unwrap_err()
                .code,
            "order_not_found"
        );
        // The 226 ms book crosses 90 before the cancel is eligible at 251 ms.
        host.resume().await.unwrap();
        pause_after(&host, 6).await;
        assert_eq!(
            live_order_status(&host, crossing).await,
            OrderStatus::Filled
        );
        assert_eq!(
            live_order_status(&host, resting).await,
            OrderStatus::Accepted
        );

        // Only the 70 limit remains for the cancel at the 301 ms book.
        host.resume().await.unwrap();
        assert_eq!(host.wait_blocking().state, ReplayState::Completed);
        let snapshot = host.snapshot();
        assert_eq!(snapshot.fills.len(), 1);
        assert_eq!(snapshot.fills[0].client_order_id, Some(crossing));
        assert_eq!(snapshot.orders.len(), 2);
        assert_eq!(status(&snapshot, crossing), OrderStatus::Filled);
        assert_eq!(status(&snapshot, resting), OrderStatus::Canceled);
        gate.release(&a);
        assert!(!budget_available(&gate, ETH));
        gate.release(&eth);
        assert!(budget_available(&gate, ETH));
    });
}

struct BuyOnce(StrategyId, InstrumentAny);

#[test]
fn full_id_is_exact_even_when_another_markets_short_name_matches() {
    let other = test_perp_instrument("btc-USD-PERP.HYPERLIQUID", Currency::USDC());
    assert!(validate_historical_instrument(&other, "BTC").is_ok());
    assert!(validate_historical_instrument(&other, BTC).is_err());
}

#[test]
fn pre_roll_never_dispatches_or_reserves_and_is_absent_from_return_samples() {
    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000.0, Currency::USDC());
    let mut cfg = test_run_config(venue, balance);
    cfg.from_ms = 100;
    cfg.mode = BacktestRunMode::Batch { chunk_frames: 1 };
    cfg.risk_gate = RiskAdmissionGate::in_memory_with_config(velo_storage::PersistedRiskConfig {
        max_market_exposure: Some(Decimal::from(10)),
        ..velo_storage::PersistedRiskConfig::default()
    })
    .unwrap();
    let gate = cfg.risk_gate.clone();
    let id = StrategyId::from("WARM-1");
    let mut books = Books::timed(
        &[BTC],
        [(1, [5.; 2]), (99, [4.; 2]), (100, [3.; 2]), (200, [3.; 2])],
    );
    books.warmup_before = cfg.from_ms;
    // BuyOnce would submit at 1 ms and fill at 99 ms if pre-roll leaked.
    cfg.strategies.push(MountedBacktestStrategy {
        strategy_id: id,
        handler: MountedHandler::Ready {
            subscriptions: BridgeSubscriptions::single(
                InstrumentId::from(BTC),
                true,
                false,
                false,
                vec![],
            ),
            handler: Box::new(BuyOnce(id, books.instrument().clone())),
        },
        telemetry: BridgeTelemetry::default(),
    });
    let mut host = BacktestHostHandle::spawn_with_options(
        test_simulated_venue_spec(venue, balance),
        books,
        cfg,
        Arc::new(AtomicBool::new(false)),
        Some(100),
    )
    .unwrap();
    assert_eq!(host.wait_blocking().state, ReplayState::Completed);
    let snap = host.snapshot();
    assert_eq!(snap.summary.start_time_ms, Some(100));
    assert_eq!(snap.summary.frames, 2);
    assert!(snap.orders.is_empty() && snap.fills.is_empty() && snap.positions.is_empty());
    assert_eq!(snap.summary.pending_unsubmitted_commands, 0);
    assert_eq!(snap.summary.total_fees, Decimal::ZERO);
    assert_eq!(snap.summary.max_drawdown, Decimal::ZERO);
    assert_eq!(snap.return_stats.unwrap().sample_count, 2);
    assert!(budget_available(&gate, BTC));
}

impl BacktestStepHandler for BuyOnce {
    fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
        unreachable!()
    }

    fn on_step_with_cache(&mut self, step: BacktestStepInput, cache: &Cache) -> BacktestStepOutput {
        if step.ts_event_ns != 1_000_000 || step.quote.is_none() {
            return BacktestStepOutput::default();
        }
        let trade = StrategyTrade::Market {
            instrument_id: self.1.id(),
            side: OrderSide::Buy,
            amount: "1.0000".into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        };
        BacktestStepOutput {
            commands: vec![
                plan_backtest_trade(self.0, &self.1, trade, Some(cache), step.ts_event_ns).unwrap(),
            ],
            faulted: None,
        }
    }
}

fn run_pair(markets: &[&str], chunk_frames: usize, closes: &[[f64; 2]]) -> BacktestSnapshot {
    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000.0, Currency::USDC());
    let books = Books::new(markets, closes);
    let mut cfg = test_run_config(venue, balance);
    cfg.to_ms = 3000;
    cfg.mode = BacktestRunMode::Batch { chunk_frames };
    for instrument in &books.instruments {
        let id = instrument.id();
        let strategy_id = StrategyId::from(if id == InstrumentId::from(BTC) {
            "BTC-101"
        } else {
            "ETH-102"
        });
        cfg.strategies.push(MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Ready {
                subscriptions: BridgeSubscriptions::single(id, true, false, false, vec![]),
                handler: Box::new(BuyOnce(strategy_id, instrument.clone())),
            },
            telemetry: BridgeTelemetry::default(),
        });
    }
    let mut host = BacktestHostHandle::spawn_with_options(
        test_simulated_venue_spec(venue, balance),
        books,
        cfg,
        Arc::new(AtomicBool::new(false)),
        Some(450),
    )
    .unwrap();
    let status = host.wait_blocking();
    assert_eq!(status.state, ReplayState::Completed, "{status:?}");
    let snapshot = host.snapshot();
    assert_eq!(snapshot.positions.len(), 2);
    assert_eq!(snapshot.fills.len(), 2);
    snapshot
}

#[test]
fn drawdown_uses_joint_marks_across_chunk_boundaries_and_permutations() {
    let flat = [100.0; 2];
    let control = run_pair(&[BTC, ETH], 16, &[flat; 4]);
    assert_eq!(control.summary.max_drawdown, Decimal::new(5001, 4));
    assert_eq!(control.summary.total_fees, Decimal::new(1001, 4));
    assert_eq!(control.return_stats.as_ref().unwrap().sample_count, 4);
    for markets in [[BTC, ETH], [ETH, BTC]] {
        for chunk in [1, 3, 5, 16] {
            let pair = run_pair(&markets, chunk, &[flat, flat, [120., 80.], [80., 120.]]);
            assert_eq!(pair.summary, control.summary, "{markets:?} chunk={chunk}");
            assert_eq!(pair.return_stats, control.return_stats);
        }
    }
    // A real loss must still count, both mid-stream and at the final timestamp.
    for tail in [[[99., 99.], flat], [flat, [99., 99.]]] {
        let loss = run_pair(&[BTC, ETH], 1, &[flat, flat, tail[0], tail[1]]);
        assert_eq!(loss.summary.max_drawdown, Decimal::new(25001, 4));
        assert_eq!(
            loss.return_stats.unwrap().peak_drawdown_pct,
            Some(Decimal::new(25001, 6))
        );
    }
}

struct OffsetOnce(StrategyId, InstrumentAny, &'static str);

impl BacktestStepHandler for OffsetOnce {
    fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
        unreachable!()
    }
    fn on_step_with_cache(&mut self, step: BacktestStepInput, cache: &Cache) -> BacktestStepOutput {
        if step.ts_event_ns != 1_000_000 || step.quote.is_none() {
            return BacktestStepOutput::default();
        }
        let trade = StrategyTrade::Market {
            instrument_id: self.1.id(),
            side: OrderSide::Sell,
            amount: self.2.into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        };
        BacktestStepOutput {
            commands: vec![
                plan_backtest_trade(self.0, &self.1, trade, Some(cache), step.ts_event_ns).unwrap(),
            ],
            faulted: None,
        }
    }
}

#[test]
fn same_market_bindings_only_charge_the_actual_net_and_keep_residual() {
    use funding::{HOUR_MS, Settlement};
    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000., Currency::USDC());
    for (sold, net, rebate) in [
        ("1.0000", 0, false),
        ("0.4000", 6, false),
        ("0.4000", 6, true),
    ] {
        let mut books = Books::new(&[BTC], &[[100.; 2]; 3]);
        let instrument = books.instrument().clone();
        let id = instrument.id();
        let mut cfg = test_run_config(venue, balance);
        cfg.to_ms = HOUR_MS + 1;
        let row = Settlement {
            event_ms: HOUR_MS,
            oracle_price: Some(Decimal::from(120)),
            hourly_rate: Some(Decimal::new(1, 3)),
            evidence: serde_json::json!({"synthetic":true}),
        };
        books.funding.insert(id, row.clone()).unwrap();
        books.funding.insert(id, row.clone()).unwrap();
        let mut conflict = row;
        conflict.event_ms += 1;
        assert!(books.funding.insert(id, conflict).is_err());
        for long in [true, false] {
            let sid = StrategyId::from(if long { "LONG-1" } else { "SHORT-2" });
            let handler: Box<dyn BacktestStepHandler + Send> = if long {
                Box::new(BuyOnce(sid, instrument.clone()))
            } else {
                Box::new(OffsetOnce(sid, instrument.clone(), sold))
            };
            cfg.strategies.push(MountedBacktestStrategy {
                strategy_id: sid,
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions::single(id, true, false, false, vec![]),
                    handler,
                },
                telemetry: BridgeTelemetry::default(),
            });
        }
        let mut spec = test_simulated_venue_spec(venue, balance);
        if rebate {
            spec.taker_fee = Decimal::new(-1, 4);
        }
        let mut host = BacktestHostHandle::spawn(spec, books, cfg).unwrap();
        let status = host.wait_blocking();
        assert_eq!(status.state, ReplayState::Completed, "{status:?}");
        let snap = host.snapshot();
        assert_eq!(snap.fills.len(), 2, "{:?}", snap.ledger);
        let s = snap.summary;
        let amount = Decimal::new(net, 1);
        let funding = -amount * Decimal::new(12, 2);
        assert_eq!(snap.attribution.account_residual, funding);
        assert_eq!(
            snap.attribution.by_instrument[&id].funding_cashflow,
            funding
        );
        assert_eq!(snap.attribution.by_instrument[&id].signed_base_qty, amount);
        assert_eq!(snap.attribution.by_binding.len(), 2);
        assert!(
            snap.attribution
                .by_binding
                .values()
                .all(|v| v[&id].funding_cashflow.is_zero())
        );
        let fees = (Decimal::new(1001, 1) + (Decimal::ONE - amount) * Decimal::new(999, 1))
            * if rebate {
                Decimal::new(-1, 4)
            } else {
                Decimal::new(5, 4)
            };
        assert_eq!(s.total_fees, fees);
        assert_eq!(s.funding_cashflow, funding);
        let cash = balance.as_decimal() - fees + funding;
        assert_eq!(s.final_balance.unwrap().as_decimal(), cash);
        // Existing portfolio marks each open strategy lot at its executable
        // exit side. The 0.20 spread per unit is unrealized, never a cash debit.
        let marked = (Decimal::TWO - amount) * Decimal::new(-2, 1);
        assert_eq!(s.unrealized_pnl, marked);
        assert_eq!(s.final_equity.unwrap().as_decimal(), cash + marked);
        let entries: Vec<_> = snap
            .ledger
            .iter()
            .filter(|e| e["event"] == "Funding")
            .collect();
        if net == 0 {
            assert!(entries.is_empty());
        } else {
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0]["signed_base_qty"], "0.6");
            assert_eq!(entries[0]["account_residual"], "-0.072");
            assert!(entries[0]["binding_id"].is_null());
        }
    }
}

struct BuyBeforeDelayedFunding(StrategyId, InstrumentAny);

impl BacktestStepHandler for BuyBeforeDelayedFunding {
    fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
        unreachable!()
    }

    fn on_step_with_cache(&mut self, step: BacktestStepInput, cache: &Cache) -> BacktestStepOutput {
        if step.ts_event_ns != (funding::HOUR_MS + 1) * 1_000_000 || step.quote.is_none() {
            return BacktestStepOutput::default();
        }
        let trade = StrategyTrade::Market {
            instrument_id: self.1.id(),
            side: OrderSide::Buy,
            amount: "1.0000".into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        };
        BacktestStepOutput {
            commands: vec![
                plan_backtest_trade(self.0, &self.1, trade, Some(cache), step.ts_event_ns).unwrap(),
            ],
            faulted: None,
        }
    }
}

#[test]
fn review_missing_both_funding_inputs_must_fail_if_open_at_delayed_settlement() {
    use funding::{HOUR_MS, Settlement};
    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000., Currency::USDC());
    let at = HOUR_MS + 6;
    let mut results = Vec::new();
    for include_btc in [true, false] {
        let mut books = Books::timed(
            &[BTC, ETH],
            [HOUR_MS - 1, HOUR_MS + 1, HOUR_MS + 2, at, at + 1]
                .into_iter()
                .map(|ts| (ts, [100.; 2])),
        );
        let row = Settlement {
            event_ms: at,
            oracle_price: Some(Decimal::from(120)),
            hourly_rate: Some(Decimal::new(1, 3)),
            evidence: serde_json::json!({"synthetic": true}),
        };
        books
            .funding
            .insert(InstrumentId::from(ETH), row.clone())
            .unwrap();
        if include_btc {
            books.funding.insert(InstrumentId::from(BTC), row).unwrap();
        }
        let mut cfg = test_run_config(venue, balance);
        cfg.from_ms = HOUR_MS - 1;
        cfg.to_ms = at + 2;
        cfg.mode = BacktestRunMode::Batch { chunk_frames: 1 };
        let id = StrategyId::from("DELAYED-FUNDING-1");
        cfg.strategies.push(MountedBacktestStrategy {
            strategy_id: id,
            handler: MountedHandler::Ready {
                subscriptions: BridgeSubscriptions::single(
                    InstrumentId::from(BTC),
                    true,
                    false,
                    false,
                    vec![],
                ),
                handler: Box::new(BuyBeforeDelayedFunding(id, books.instrument().clone())),
            },
            telemetry: BridgeTelemetry::default(),
        });
        let mut host =
            BacktestHostHandle::spawn(test_simulated_venue_spec(venue, balance), books, cfg)
                .unwrap();
        let status = host.wait_blocking();
        let snap = host.snapshot();
        assert_eq!(snap.fills.len(), 1, "{status:?}");
        assert_eq!(snap.fills[0].ts_event.as_millis(), HOUR_MS + 2);
        eprintln!(
            "btc_inputs={include_btc} fill_ms={} eth_settlement_ms={at} state={:?} cashflow={}",
            snap.fills[0].ts_event.as_millis(),
            status.state,
            snap.summary.funding_cashflow
        );
        results.push((status.state, snap.summary.funding_cashflow));
    }
    assert_eq!(results[0], (ReplayState::Completed, Decimal::new(-12, 2)));
    assert_eq!(results[1], (ReplayState::Failed, Decimal::ZERO));
}

#[test]
fn review_unresolved_leading_period_must_not_skip_exposure_after_window_open() {
    use funding::{HOUR_MS, Settlement};
    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000., Currency::USDC());
    let at = HOUR_MS + 6;
    let from = HOUR_MS + 1;
    let mut results = Vec::new();
    for event in [Some(at), Some(HOUR_MS), None] {
        let mut books = Books::timed(
            &[BTC],
            [from, from + 1, at, at + 1]
                .into_iter()
                .map(|ts| (ts, [100.; 2])),
        );
        let instrument = books.instrument().clone();
        match event {
            Some(ts) if ts == at => {
                books
                    .funding
                    .insert(
                        instrument.id(),
                        Settlement {
                            event_ms: ts,
                            oracle_price: Some(Decimal::from(120)),
                            hourly_rate: Some(Decimal::new(1, 3)),
                            evidence: serde_json::json!({"synthetic": true}),
                        },
                    )
                    .unwrap();
            }
            Some(ts) => books.funding.record_time(venue, ts).unwrap(),
            None => {}
        }
        let mut cfg = test_run_config(venue, balance);
        cfg.from_ms = from;
        cfg.to_ms = at + 2;
        cfg.mode = BacktestRunMode::Batch { chunk_frames: 1 };
        let id = StrategyId::from("LEADING-FUNDING-1");
        cfg.strategies.push(MountedBacktestStrategy {
            strategy_id: id,
            handler: MountedHandler::Ready {
                subscriptions: BridgeSubscriptions::single(
                    instrument.id(),
                    true,
                    false,
                    false,
                    vec![],
                ),
                handler: Box::new(BuyBeforeDelayedFunding(id, instrument)),
            },
            telemetry: BridgeTelemetry::default(),
        });
        let mut host =
            BacktestHostHandle::spawn(test_simulated_venue_spec(venue, balance), books, cfg)
                .unwrap();
        let status = host.wait_blocking();
        let snap = host.snapshot();
        assert_eq!(snap.fills.len(), 1, "{status:?}");
        assert_eq!(snap.fills[0].ts_event.as_millis(), HOUR_MS + 2);
        eprintln!(
            "from={from} fill={} evidence={event:?} state={:?} funding={}",
            snap.fills[0].ts_event.as_millis(),
            status.state,
            snap.summary.funding_cashflow
        );
        results.push((status.state, snap.summary.funding_cashflow));
    }
    assert_eq!(
        results,
        [
            (ReplayState::Completed, Decimal::new(-12, 2)),
            (ReplayState::Completed, Decimal::ZERO),
            (ReplayState::Failed, Decimal::ZERO),
        ]
    );
}

#[test]
fn emergency_cancels_bypass_exhausted_budget_and_wait_for_simulated_time() {
    run_test(async {
        let (mut host, gate) = paused_replay().await;
        let a = submit(&host, "limit buy 0.0100 65", BTC).await;
        let b = submit(&host, "limit buy 0.0100 70", BTC).await;
        host.resume().await.unwrap();
        pause_after(&host, 4).await;
        gate.configure(
            crate::risk_gate::RiskLimitUpdate {
                max_cancel_rate: Some("1/00:00:10".into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        gate.admit_cancel(1).unwrap();
        assert_eq!(
            command(&host, "cancel-all").await.unwrap_err().code,
            "cancel_rate_limited"
        );
        command(&host, "halt").await.unwrap();
        cancel_batch(&host, "nuke", &[], &[a, b]).await;
        assert!(gate.admit_cancel(1).is_err());
        assert_eq!(live_open_orders(&host).await.len(), 2);
        host.resume().await.unwrap();
        assert_eq!(host.wait_blocking().state, ReplayState::Completed);
        assert!(
            host.snapshot()
                .orders
                .iter()
                .all(|o| o.order_status == OrderStatus::Canceled)
        );
    });
}

#[test]
fn auto_halt_blocks_delayed_strategy_open() {
    struct BuyTwice(StrategyId, InstrumentAny, RiskAdmissionGate);
    impl BacktestStepHandler for BuyTwice {
        fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
            unreachable!()
        }

        fn on_step_with_cache(
            &mut self,
            step: BacktestStepInput,
            cache: &Cache,
        ) -> BacktestStepOutput {
            if step.ts_event_ns == 275_000_000 {
                assert!(self.2.is_paused());
            }

            if !matches!(step.ts_event_ns, 1_000_000 | 101_000_000) || step.quote.is_none() {
                return BacktestStepOutput::default();
            }
            let trade = StrategyTrade::Market {
                instrument_id: self.1.id(),
                side: OrderSide::Buy,
                amount: "1.0000".into(),
                slippage_bps: None,
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            };
            BacktestStepOutput {
                commands: vec![
                    plan_backtest_trade(self.0, &self.1, trade, Some(cache), step.ts_event_ns)
                        .unwrap(),
                ],
                faulted: None,
            }
        }
    }

    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000.0, Currency::USDC());
    let mut cfg = test_run_config(venue, balance);
    cfg.mode = BacktestRunMode::Batch { chunk_frames: 1 };
    cfg.latency_ms = 200;
    cfg.risk_gate = RiskAdmissionGate::in_memory_with_config(velo_storage::PersistedRiskConfig {
        max_daily_loss: Some(1.into()),
        ..Default::default()
    })
    .unwrap();
    let gate = cfg.risk_gate.clone();
    let id = StrategyId::from("HALT-101");
    let books = Books::timed(
        &[BTC],
        [
            (1, [100.; 2]),
            (101, [100.; 2]),
            (201, [100.; 2]),
            (251, [97.; 2]),
            (275, [97.; 2]),
            (301, [97.; 2]),
            (401, [97.; 2]),
        ],
    );
    cfg.strategies.push(MountedBacktestStrategy {
        strategy_id: id,
        handler: MountedHandler::Ready {
            subscriptions: BridgeSubscriptions::single(
                InstrumentId::from(BTC),
                true,
                false,
                false,
                vec![],
            ),
            handler: Box::new(BuyTwice(id, books.instrument().clone(), gate.clone())),
        },
        telemetry: BridgeTelemetry::default(),
    });
    let mut host = BacktestHostHandle::spawn_with_options(
        test_simulated_venue_spec(venue, balance),
        books,
        cfg,
        Arc::new(AtomicBool::new(false)),
        Some(50),
    )
    .unwrap();
    let status = host.wait_blocking();
    assert_eq!(status.state, ReplayState::Completed, "{status:?}");
    let snap = host.snapshot();
    assert!(
        gate.is_paused(),
        "equity={:?}, fills={:?}",
        gate.status().current_equity,
        snap.fills
    );
    assert_eq!(
        snap.fills.len(),
        1,
        "fill times (ms) = {:?}",
        snap.fills
            .iter()
            .map(|f| f.ts_event.as_u64() / 1_000_000)
            .collect::<Vec<_>>()
    );
}

#[test]
fn panicked_stream_has_failed_terminal_state() {
    let venue = Venue::from("HYPERLIQUID");
    let balance = Money::new(10_000.0, Currency::USDC());
    let mut cfg = test_run_config(venue, balance);
    cfg.mode = BacktestRunMode::Batch { chunk_frames: 1 };
    let mut source = Books::new(&[BTC], &[[100.; 2], [101.; 2]]);
    source.panic_on_batch = true;
    let mut host = BacktestHostHandle::spawn_with_options(
        test_simulated_venue_spec(venue, balance),
        source,
        cfg,
        Arc::new(AtomicBool::new(false)),
        Some(50),
    )
    .unwrap();
    let status = host.wait_blocking();
    assert_eq!(
        status.state,
        ReplayState::Failed,
        "status after worker panic: {status:?}"
    );
}
