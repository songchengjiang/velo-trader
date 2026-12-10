use nautilus_model::{
    data::QuoteTick,
    types::{Price, Quantity},
};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use tokio::time::MissedTickBehavior;

use crate::{
    journal::{Journal, RiskLimits, receipt_path},
    live::{LiveExecution, tests::StrategyPerfVenue},
    market_data,
    reporting::Reporter,
};

use super::*;

const CYCLES: usize = 120;
const EXPOSURE_CYCLES: usize = 20;
const QUOTE_INTERVAL: Duration = Duration::from_millis(5);
const RUN_TIMEOUT: Duration = Duration::from_secs(30);
const SCRIPT: &str = include_str!("../../tests/fixtures/on_quote_trade_perf.ts");

#[derive(Clone, Copy, PartialEq, Eq)]
enum Workload {
    OpenClose,
    LinkedLimits,
    IndependentLimits,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Self::OpenClose => "open_close",
            Self::LinkedLimits => "linked_limits",
            Self::IndependentLimits => "independent_limits",
        }
    }
}

#[tokio::test]
#[ignore = "loopback benchmark; build the standalone TS host first"]
async fn on_quote_trade_performance() {
    let host = benchmark_host();
    for (ack_delay_ms, pending_limit) in [(0, 1), (0, 8), (20, 1), (20, 8)] {
        run_profile(
            &host,
            ack_delay_ms,
            pending_limit,
            CYCLES,
            false,
            Workload::OpenClose,
        )
        .await;
    }
    // Keep this sample below the adapter's HTTP rate limit for the extra exposure queries.
    run_profile(&host, 0, 1, EXPOSURE_CYCLES, true, Workload::OpenClose).await;
}

#[tokio::test]
#[ignore = "loopback benchmark; build the standalone TS host first"]
async fn on_quote_independent_trade_performance() {
    let host = benchmark_host();
    for workload in [
        Workload::LinkedLimits,
        Workload::IndependentLimits,
        Workload::IndependentLimits,
        Workload::LinkedLimits,
    ] {
        run_profile(&host, 20, 8, CYCLES, false, workload).await;
    }
}

fn benchmark_host() -> PathBuf {
    let test_executable = env::current_exe().unwrap();
    let host_name = format!("ts-strategy-host{}", env::consts::EXE_SUFFIX);
    test_executable
        .ancestors()
        .skip(1)
        .map(|directory| directory.join(&host_name))
        .find(|path| path.is_file())
        .expect("build ts-strategy-host in the benchmark's Cargo target directory and profile")
}

async fn run_profile(
    host: &Path,
    ack_delay_ms: u64,
    pending_limit: usize,
    cycles: usize,
    exposure_limit: bool,
    workload: Workload,
) {
    let delay = Duration::from_millis(ack_delay_ms);
    let venue = if workload == Workload::OpenClose {
        StrategyPerfVenue::start(delay).await
    } else {
        StrategyPerfVenue::start_limit(delay).await
    };
    let (execution, events, markets) = venue.connect().await;
    let instrument = Arc::new(execution.instrument().clone());
    let instrument_id = instrument.id();
    let directory = tempfile::tempdir().unwrap();
    let journal_path = directory.path().join("orders.sqlite3");
    let journal = Journal::open(&journal_path, execution.account_address()).unwrap();
    if exposure_limit {
        journal
            .configure_risk_limits(RiskLimits {
                max_order_notional: None,
                max_market_exposure: Some(1_000.into()),
            })
            .await
            .unwrap();
    }
    let reporter = Reporter::start().unwrap();
    let markets = Arc::new(markets);
    let live = LiveExecution::start(
        execution,
        events,
        journal,
        reporter.sender(),
        markets.clone(),
    );
    let (publisher, market) = market_data::channel();
    let market_source = MarketSource::Live {
        events: market.strategy_events,
        instrument: Arc::clone(&instrument),
    };
    let queries = StrategyQueries::new(
        Environment::Testnet,
        Some(market.latest),
        Some(Arc::clone(&live)),
        Some(markets),
    );
    let mut source = tempfile::Builder::new()
        .suffix(".ts")
        .tempfile_in(directory.path())
        .unwrap();
    let script = SCRIPT
        .replace("__PERF_CYCLES__", &cycles.to_string())
        .replace("__PERF_PENDING_LIMIT__", &pending_limit.to_string())
        .replace("__PERF_WORKLOAD__", workload.name());
    source.write_all(script.as_bytes()).unwrap();
    source.flush().unwrap();

    let (status, mut observed) = watch::channel(StrategyStatus {
        name: "on_quote_perf".into(),
        instrument_id: Some(instrument_id),
        run_id: "on-quote-perf".into(),
        version: "fixture".into(),
        state: StrategyState::Starting,
        quotes_processed: 0,
        trades_processed: 0,
        book_updates_processed: 0,
        bars_processed: 0,
        candle_interval: None,
        recent_logs: Vec::new(),
        last_error: None,
    });
    let (_commands, receiver) = mpsc::channel(1);
    let (shutdown, stopping) = oneshot::channel();
    let host = host.to_path_buf();
    let market =
        MarketTransport::create(instrument_id, market_source, None, &mut HashMap::new()).unwrap();
    let mut supervisor = tokio::spawn(async move {
        supervise(
            host,
            StagedStrategy {
                source,
                indicators: None,
            },
            instrument_id,
            market,
            queries,
            &status,
            receiver,
            stopping,
        )
        .await
    });
    timeout(
        HOST_START_TIMEOUT + CALLBACK_TIMEOUT,
        observed.wait_for(|run| run.state == StrategyState::Running),
    )
    .await
    .expect("benchmark host startup timed out")
    .expect("benchmark host exited during startup");

    let profile = latency_probe::Profile::start();
    let mut emitted = 0_u64;
    let started = Instant::now();
    let mut clock = tokio::time::interval(QUOTE_INTERVAL);
    clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let summary: Value = timeout(RUN_TIMEOUT, async {
        loop {
            tokio::select! {
                biased;
                changed = observed.changed() => {
                    changed.expect("benchmark host exited before reporting results");
                    let status = observed.borrow_and_update();
                    if let Some(summary) = status
                        .recent_logs.iter().find_map(|line| line.strip_prefix("perf "))
                    {
                        let mut summary: Value =
                            serde_json::from_str(summary).expect("invalid benchmark summary");
                        if let Some(failure) = status
                            .recent_logs.iter().find_map(|line| line.strip_prefix("perf_error "))
                        {
                            summary["failure"] = json!(failure);
                        }
                        return summary;
                    }
                }
                _ = clock.tick() => {
                    emitted += 1;
                    let quote = QuoteTick::new(
                        instrument_id,
                        Price::from("44999.9"),
                        Price::from("45000.0"),
                        Quantity::from("1.000"),
                        Quantity::from("1.000"),
                        emitted.into(),
                        emitted.into(),
                    );
                    latency_probe::quote_published(emitted);
                    market_data::publish_fixture(&publisher, &instrument, quote);
                }
            }
        }
    })
    .await
    .expect("benchmark did not finish");
    let wall_elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

    shutdown.send(()).unwrap();
    timeout(CONTROL_TIMEOUT, &mut supervisor)
        .await
        .expect("benchmark host did not exit")
        .unwrap()
        .unwrap();
    live.flush_acknowledgments().await.unwrap();
    let stages = profile.finish();
    let read_order_keys = |path: &Path, sql: &str| {
        let connection =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut statement = connection.prepare(sql).unwrap();
        statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let intents = read_order_keys(
        &journal_path,
        "SELECT account, lower(cloid) AS cloid FROM order_intents ORDER BY account, cloid",
    );
    let acknowledgments = read_order_keys(
        &receipt_path(&journal_path),
        "SELECT account, lower(cloid) AS cloid FROM order_acknowledgments ORDER BY account, cloid",
    );
    let committed_intents = intents.len();
    let linked_acknowledgments = acknowledgments.len();
    let intent_transactions = stages
        .get("sqlite_intent_commit")
        .map_or(0, |stage| stage.count);
    let ack_transactions = stages
        .get("sqlite_ack_batch_commit")
        .map_or(0, |stage| stage.count);
    let total_transactions = intent_transactions + ack_transactions;
    let intents_per_transaction =
        (intent_transactions > 0).then(|| committed_intents as f64 / intent_transactions as f64);
    let (opens, closes, has_position) = venue.counts();
    let peak_unacknowledged = venue.peak_unacknowledged();
    println!(
        "on_quote_perf {}",
        json!({
            "workload": workload.name(),
            "ackDelayMs": ack_delay_ms,
            "ackWaitMs": venue.ack_wait_ms(),
            "peakUnacknowledged": peak_unacknowledged,
            "exposureLimit": exposure_limit,
            "pendingLimit": pending_limit,
            "quoteIntervalMs": QUOTE_INTERVAL.as_millis(),
            "quotesSent": emitted,
            "wallElapsedMs": wall_elapsed_ms,
            "opens": opens,
            "closes": closes,
            "persistence": {
                "committedIntents": committed_intents,
                "linkedAcknowledgments": linked_acknowledgments,
                "intentTransactions": intent_transactions,
                "ackTransactions": ack_transactions,
                "totalTransactions": total_transactions,
                "intentsPerTransaction": intents_per_transaction,
            },
            "strategy": summary,
            "stages": stages,
        })
    );
    let expected_orders = cycles * 2;
    assert_eq!(summary["done"], expected_orders, "{summary}");
    assert_eq!(summary["errors"], 0, "{summary}");
    match workload {
        Workload::OpenClose => {
            assert_eq!((opens, closes, has_position), (cycles, cycles, false));
        }
        Workload::LinkedLimits => {
            assert_eq!((opens, closes, has_position), (expected_orders, 0, false));
            assert_eq!(peak_unacknowledged, 1);
        }
        Workload::IndependentLimits => {
            assert_eq!((opens, closes, has_position), (expected_orders, 0, false));
            assert!((2..=pending_limit).contains(&peak_unacknowledged));
        }
    }
    assert_eq!(stages["adapter_to_mock_receive"].count, expected_orders);
    assert_eq!(stages["mock_receive_to_reply"].count, expected_orders);
    assert_eq!(
        stages["mock_reply_to_adapter_return"].count,
        expected_orders
    );
    assert_eq!(stages["risk_and_journal"].count, expected_orders);
    assert_eq!(stages["risk_journal_admission"].count, expected_orders);
    assert_eq!(stages["journal_admission_queue"].count, expected_orders);
    assert_eq!(committed_intents, expected_orders);
    assert_eq!(linked_acknowledgments, expected_orders);
    assert!(
        intents == acknowledgments,
        "Durable acknowledgments do not match committed order intents"
    );
    assert!((1..=committed_intents).contains(&intent_transactions));
    assert!((1..=linked_acknowledgments).contains(&ack_transactions));
    if exposure_limit {
        assert_eq!(stages["risk_exchange_snapshot"].count, cycles);
    }
}
