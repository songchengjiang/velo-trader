use std::{
    env, fs,
    net::SocketAddr,
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use engine_dylib::hyperliquid::{
    DEFAULT_WS_ACTION_LIMIT, HyperliquidEnvironment, TestnetExecution, TestnetExecutionEvents,
    TestnetMarketCatalog,
};
use futures_util::{SinkExt, StreamExt, stream::FuturesUnordered};
use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    events::AccountState,
    instruments::{Instrument, InstrumentAny},
    reports::PositionStatusReport,
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    sync::{Notify, broadcast},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{
    ipc::{Endpoint, LocalListener, connect, read_frame, write_frame},
    protocol::{Environment, Reply, Request, RiskStatus},
    strategy::StrategyTrade,
};

use super::LiveExecution;
use crate::{
    journal::{Journal, RiskLimits},
    local::StrategyQueries,
    reporting::{Reporter, Reports},
    strategy::latency_probe,
};

mod acknowledgments;
mod disconnection;
mod execution_callbacks;
mod protection_recovery;
mod shared_action_budget;
mod trade_concurrency;

pub(crate) struct ReplayQueryFixture {
    pub(crate) queries: StrategyQueries,
    venue: MockVenue,
    _journal_directory: TempDir,
}

impl ReplayQueryFixture {
    pub(crate) async fn start(reports: Reports) -> Self {
        let venue = MockVenue::with_state(VenueState {
            replay_queries: Some(ReplayQueryResponses::default()),
            ..VenueState::default()
        })
        .await;
        let (execution, events, markets) =
            TestnetExecution::connect_recovery_fixture(venue.websocket, venue.info)
                .await
                .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("query.sqlite3"), "fixture").unwrap();
        let markets = Arc::new(markets);
        let execution = LiveExecution::start(execution, events, journal, reports, markets.clone());
        let queries =
            StrategyQueries::new(Environment::Testnet, None, Some(execution), Some(markets));
        Self {
            queries,
            venue,
            _journal_directory: directory,
        }
    }

    pub(crate) fn set_account(
        &self,
        equity: &str,
        margin: &str,
        position: Option<(&str, &str, &str)>,
    ) {
        let position = position.map(|(entry, size, pnl)| {
            let mut position = fixture_position("BTC", entry, size, margin, margin);
            position["position"]["unrealizedPnl"] = json!(pnl);
            position["position"]["leverage"]["value"] = json!(1);
            position
        });
        let free = equity.parse::<Decimal>().unwrap() - margin.parse::<Decimal>().unwrap();
        let mut state = self.venue.state.lock().unwrap();
        state.replay_queries.as_mut().unwrap().clearinghouse = json!({
            "assetPositions": position.into_iter().collect::<Vec<_>>(),
            "withdrawable": free.to_string(),
            "crossMarginSummary": {"accountValue": equity, "totalRawUsd": equity,
                "totalNtlPos": margin, "totalMarginUsed": margin}
        });
    }

    pub(crate) fn set_canceled_order(
        &self,
        oid: u64,
        cloid: &str,
        accepted_ms: u64,
        canceled_ms: u64,
    ) {
        let mut order = fixture_order("BTC", oid, "90", "0.010");
        order["cloid"] = json!(cloid);
        order["timestamp"] = json!(accepted_ms);
        let mut status = fixture_order_status(order, "canceled");
        status["statusTimestamp"] = json!(canceled_ms);
        self.venue
            .state
            .lock()
            .unwrap()
            .replay_queries
            .as_mut()
            .unwrap()
            .order = Some(status);
    }
}

const WAIT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(25);
const JOURNAL_ENV: &str = "VELO_RECOVERY_FIXTURE_JOURNAL";
const NAMESPACE_ENV: &str = "VELO_RECOVERY_FIXTURE_NAMESPACE";
const ENVIRONMENT_ENV: &str = "VELO_RECOVERY_FIXTURE_ENVIRONMENT";
const WS_ENV: &str = "VELO_RECOVERY_FIXTURE_WS";
const INFO_ENV: &str = "VELO_RECOVERY_FIXTURE_INFO";
const RISK_ENV: &str = "VELO_RECOVERY_FIXTURE_RISK";
const QUOTE_ENV: &str = "VELO_RECOVERY_FIXTURE_QUOTE";
const MARKET_WS_ENV: &str = "VELO_RECOVERY_FIXTURE_MARKET_WS";
const ACTION_LIMIT_ENV: &str = "VELO_RECOVERY_FIXTURE_ACTION_LIMIT";
const POST_TIMEOUT_ENV: &str = "VELO_RECOVERY_FIXTURE_POST_TIMEOUT_MS";
const ORDER_ID: u64 = 59;
const OPEN_ORDER_ID: u64 = 60;
const REDUCE_ORDER_ID: u64 = 61;
const ETH_OPEN_ORDER_ID: u64 = 62;
const BTC_HISTORY_ORDER_ID: u64 = 63;
const ETH_HISTORY_ORDER_ID: u64 = 64;
const PREVIEW_ORDER_ID: u64 = 9_007_199_254_740_993;
const TRADE_ID: u64 = 91;
const BTC_INSTRUMENT: &str = "BTC-USD-PERP.HYPERLIQUID";
const ETH_INSTRUMENT: &str = "ETH-USD-PERP.HYPERLIQUID";
const ORDER: &str = "limit buy 0.004 at 45000";

#[tokio::test]
#[ignore = "loopback strategy test; build the standalone TS host first"]
async fn order_preview_cancels_its_exact_order_before_stop_completes() {
    for stop_while_placing in [false, true] {
        let preview = StrategyPreviewVenueState::default();
        let placement = Arc::clone(&preview.placement);
        let cancellation = Arc::clone(&preview.cancellation);
        let venue = MockVenue::with_state(VenueState {
            strategy_preview: Some(preview),
            ..VenueState::default()
        })
        .await;
        let directory = TempDir::new().unwrap();
        let namespace = format!("order-preview-{}-{stop_while_placing}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
        let mut service = FixtureService::start(
            Environment::Testnet,
            &directory.path().join("orders.sqlite3"),
            &namespace,
            &venue,
        );
        service.event("fixture_ready").await;
        wait_for_state(&endpoint, "ready").await;
        let started = query(
            &endpoint,
            "strat start order_preview for btc",
            "strategy_runs",
        )
        .await;
        assert_eq!(started[0]["instrument_id"], BTC_INSTRUMENT);
        let run_id = started[0]["run_id"].as_str().unwrap();
        timeout(WAIT, placement.sent.notified())
            .await
            .expect("order_preview never submitted its stop-limit order");

        if !stop_while_placing {
            placement.acknowledge.notify_one();
            timeout(WAIT, async {
                let status_command = format!("strat status {run_id}");
                let confirmed_order = format!("order_id={PREVIEW_ORDER_ID}");
                loop {
                    let status = query(&endpoint, &status_command, "strategy_runs").await;
                    assert_ne!(status[0]["state"], "faulted", "{status}");
                    let logs = status[0]["recent_logs"].as_array().unwrap();
                    if logs
                        .iter()
                        .any(|line| line.as_str().unwrap().ends_with(&confirmed_order))
                    {
                        break;
                    }
                    sleep(POLL).await;
                }
            })
            .await
            .expect("order_preview never received its confirmed order ID");
        }

        let stop_command = format!("strat stop {run_id}");
        let stop = query(&endpoint, &stop_command, "strategy_runs");
        tokio::pin!(stop);
        if stop_while_placing {
            tokio::select! {
                result = &mut stop => panic!("stop completed before placement acknowledgment: {result}"),
                _ = sleep(POLL) => {}
            }
            placement.acknowledge.notify_one();
        }

        timeout(WAIT, async {
            tokio::select! {
                result = &mut stop => panic!("stop completed before requesting cancellation: {result}"),
                _ = cancellation.sent.notified() => {}
            }
        })
        .await
        .expect("order_preview did not cancel its order");
        tokio::select! {
            result = &mut stop => panic!("stop completed without the cancellation acknowledgment: {result}"),
            _ = sleep(POLL) => {}
        }
        cancellation.acknowledge.notify_one();

        let stopped = stop.await;
        assert_eq!(stopped[0]["run_id"], run_id);
        assert_eq!(stopped[0]["state"], "stopped");
        let logs = stopped[0]["recent_logs"].as_array().unwrap();
        assert!(
            logs.contains(&json!(format!(
                "Exchange canceled stop-limit order: order_id={PREVIEW_ORDER_ID}"
            ))),
            "{stopped}"
        );
        assert_eq!(
            query(&endpoint, "strat status", "strategy_runs").await,
            json!([])
        );

        drop(service.child.stdin.take());
        assert!(
            timeout(WAIT, service.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        venue.wait_disconnected().await;
        let state = venue.state.lock().unwrap();
        let preview = state.strategy_preview.as_ref().unwrap();
        assert_eq!(preview.cancellations, [PREVIEW_ORDER_ID]);
    }
}

#[tokio::test]
async fn strategy_trades_share_risk_limits_and_order_journal() {
    let venue = MockVenue::with_risk_exposure().await;
    let directory = TempDir::new().unwrap();
    let (execution, events, markets) =
        TestnetExecution::connect_recovery_fixture(venue.websocket, venue.info)
            .await
            .unwrap();
    let instrument = execution.instrument().id();
    let journal = Journal::open(
        &directory.path().join("orders.sqlite3"),
        execution.account_address(),
    )
    .unwrap();
    journal
        .configure_risk_limits(RiskLimits {
            max_order_notional: Some(250.into()),
            max_market_exposure: Some(300.into()),
        })
        .await
        .unwrap();
    let reporter = Reporter::start().unwrap();
    let markets = Arc::new(markets);
    let live = LiveExecution::start(
        execution,
        events,
        journal,
        reporter.sender(),
        markets.clone(),
    );
    let queries = StrategyQueries::new(
        Environment::Testnet,
        None,
        Some(live.clone()),
        Some(markets),
    );
    let limit = |side, amount: &str, reduce_only| StrategyTrade::Limit {
        side,
        amount: amount.into(),
        price: "45000".into(),
        tif: None,
        sl: None,
        tp: None,
        reduce_only,
    };
    wait_live_ready(&live).await;

    let denied = queries
        .trade(
            instrument,
            "fixture-run",
            limit(OrderSide::Buy, "0.006", false),
        )
        .await
        .unwrap_err();
    assert_eq!(denied.code, "risk_order_limit");
    assert!(venue.state.lock().unwrap().writes.is_empty());

    let unknown = queries
        .trade(
            instrument,
            "fixture-run",
            limit(OrderSide::Buy, "0.004", false),
        )
        .await
        .unwrap_err();
    assert_eq!(unknown.code, "order_outcome_unknown");
    let cloid = {
        let state = venue.state.lock().unwrap();
        assert_eq!(state.writes.len(), 1);
        state.writes[0].clone()
    };
    let pending = live.pending_orders().await.unwrap();
    assert_eq!(pending.total, 1);
    assert_eq!(pending.orders[0].cloid.as_deref(), Some(cloid.as_str()));
    assert_eq!(
        pending.orders[0].intent,
        format!("strategy fixture-run: {ORDER}")
    );

    let blocked = queries
        .trade(
            instrument,
            "fixture-run",
            limit(OrderSide::Sell, "0.001", true),
        )
        .await
        .unwrap_err();
    assert_eq!(blocked.code, "execution_recovering");
    venue.state.lock().unwrap().lookup_visible = true;
    live.request_recovery();
    wait_live_ready(&live).await;

    let accepted = queries
        .trade(
            instrument,
            "fixture-run",
            limit(OrderSide::Sell, "0.001", true),
        )
        .await
        .unwrap();
    assert_eq!(accepted["simulated"], false);
    assert_eq!(accepted["exchange"]["kind"], "order");
    let order = &accepted["exchange"]["data"];
    assert_eq!(order["instrument_id"], BTC_INSTRUMENT);
    assert_eq!(order["venue_order_id"], REDUCE_ORDER_ID.to_string());
    assert_eq!(order["order_status"], "FILLED");
    assert!(order["ts_last"].is_string());
}

#[tokio::test]
async fn venue_accepts_then_lost_ack_is_reconciled_after_process_restart() {
    let venue = MockVenue::start().await;
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let namespace = format!("stage06-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut first = FixtureService::start(Environment::Testnet, &journal, &namespace, &venue);
    first.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;
    assert_eq!(
        query(&endpoint, "query pending", "pending_orders").await["total"],
        0
    );

    let reply = command(&endpoint, ORDER, Some("BTC")).await;
    assert_eq!(reply["event"], "command_error");
    assert_eq!(reply["error"]["code"], "order_outcome_unknown");
    let cloid = {
        let state = venue.state.lock().unwrap();
        assert_eq!(state.writes.len(), 1);
        state.writes[0].clone()
    };
    venue.wait_lookup(&cloid).await;
    let pending = query(&endpoint, "query pending", "pending_orders").await;
    assert_eq!(pending["total"], 1);
    assert_eq!(pending["orders"][0]["cloid"], cloid);
    assert_eq!(pending["orders"][0]["intent"], ORDER);
    wait_for_state(&endpoint, "waiting_for_reconciliation").await;

    // Freeze a venue-side order/fill while the first process terminates without an acknowledgment.
    first.child.kill().await.unwrap();
    assert!(!first.child.wait().await.unwrap().success());
    {
        let mut state = venue.state.lock().unwrap();
        state.lookups.clear();
        state.lookup_visible = true;
    }

    let mut second = FixtureService::start(Environment::Testnet, &journal, &namespace, &venue);
    second.event("fixture_ready").await;
    let recovered = second.event("order_recovered").await;
    assert_eq!(recovered["cloid"], cloid);
    assert_eq!(recovered["status"]["order"]["oid"], ORDER_ID);
    assert_eq!(recovered["status"]["status"], "filled");
    let ready = wait_for_state(&endpoint, "ready").await;
    assert_eq!(ready["execution_connected"], true);
    assert_eq!(ready["pending_count"], 0);
    let pending = query(&endpoint, "query pending", "pending_orders").await;
    assert_eq!(pending["total"], 0);
    assert_eq!(pending["orders"], json!([]));
    let verified = command(&endpoint, &format!("query order {cloid}"), Some("BTC")).await;
    assert_eq!(verified["event"], "command_result", "{verified}");
    let verified = &verified["result"]["exchange"]["data"];
    assert_eq!(verified["venue_order_id"], ORDER_ID.to_string());
    assert_eq!(verified["order_status"], "FILLED");

    drop(second.child.stdin.take());
    assert!(
        timeout(WAIT, second.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    venue.wait_disconnected().await;
    let state = venue.state.lock().unwrap();
    assert_eq!(state.writes.as_slice(), [cloid.as_str()]);
    assert!(state.connections >= 2, "expected both processes to connect");
    assert!(state.lookups.iter().all(|key| key == &cloid));
    assert!(
        state.lookups.len() >= 2,
        "expected recovery and explicit query"
    );
    drop(state);

    let journal = rusqlite::Connection::open(journal).unwrap();
    let facts: (u32, u32, u32) = journal
        .query_row(
            "SELECT (SELECT COUNT(*) FROM order_intents),
                    (SELECT COUNT(*) FROM order_events WHERE terminal = 1),
                    (SELECT COUNT(*) FROM fills)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(facts, (1, 0, 0));
}

#[tokio::test]
async fn risk_controls_serialize_clients_and_keep_unknown_exposure_across_restart() {
    let namespace = format!("stage06-risk-{}", std::process::id());
    // Use one namespace for both running daemons to exercise environment routing.
    tokio::join!(
        exercise_risk_controls(Environment::Testnet, &namespace),
        exercise_risk_controls(Environment::Mainnet, &namespace),
    );
}

#[tokio::test]
async fn market_order_percent_uses_side_capacity_and_existing_risk_limits() {
    let venue = MockVenue::with_state(VenueState {
        risk: Some(RiskVenueState::with_exposure()),
        percentage_orders: Some(Vec::new()),
        ..VenueState::default()
    })
    .await;
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let namespace = format!("stage06-percent-{}", std::process::id());
    let environment = Environment::Mainnet;
    let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
    let mut service = FixtureService::start(environment, &journal, &namespace, &venue);
    service.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;

    assert_order_error(&endpoint, "buy 50%", "risk_order_limit").await;
    assert!(
        venue
            .state
            .lock()
            .unwrap()
            .percentage_orders
            .as_ref()
            .unwrap()
            .is_empty()
    );

    // Hyperliquid returns a different maximum size for each side; both quantities floor.
    for (expression, selection, quantity) in [
        ("buy 7% for bTc", None, "0.001"),
        ("sell 7% for BTC", Some("ETH"), "0.002"),
    ] {
        let reply = command(&endpoint, expression, selection).await;
        assert_eq!(reply["event"], "command_result", "{expression}: {reply}");
        assert_eq!(reply["simulated"], false);
        let exchange = &reply["result"]["exchange"];
        assert_eq!(exchange["kind"], "order");
        assert_eq!(
            exchange["data"]["instrument_id"],
            "BTC-USD-PERP.HYPERLIQUID"
        );
        assert_eq!(exchange["data"]["quantity"], quantity);
    }
    {
        let state = venue.state.lock().unwrap();
        assert_eq!(
            state.percentage_orders.as_deref(),
            Some(&[(true, "0.001".to_owned()), (false, "0.002".to_owned())][..]),
        );
    }
    drop(service.child.stdin.take());
    assert!(
        timeout(WAIT, service.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    venue.wait_disconnected().await;
}

#[tokio::test]
async fn close_all_reduces_only_perpetuals_in_the_requested_scope() {
    let venue = MockVenue::with_state(VenueState {
        close_batch: Some(CloseBatchVenueState {
            open: [true, true],
            writes: Vec::new(),
            spot_requests: 0,
        }),
        ..VenueState::default()
    })
    .await;
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let namespace = format!("stage06-close-all-{}", std::process::id());
    let environment = Environment::Mainnet;
    let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
    let mut service = FixtureService::start(environment, &journal, &namespace, &venue);
    service.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;

    let recovery_spot_requests = venue
        .state
        .lock()
        .unwrap()
        .close_batch
        .as_ref()
        .unwrap()
        .spot_requests;
    assert_eq!(recovery_spot_requests, 1);
    let btc = query_at(&endpoint, "close all for bTc", "close_batch", Some("ETH")).await;
    assert_close_batch_instruments(&btc, &[BTC_INSTRUMENT]);
    let eth = query_at(&endpoint, "close all", "close_batch", Some("ETH")).await;
    assert_close_batch_instruments(&eth, &[ETH_INSTRUMENT]);

    {
        let mut state = venue.state.lock().unwrap();
        let close = state.close_batch.as_mut().unwrap();
        assert_eq!(close.writes, [0, 1]);
        close.open = [true, true];
    }
    let both = query(&endpoint, "close all", "close_batch").await;
    assert_close_batch_instruments(&both, &[BTC_INSTRUMENT, ETH_INSTRUMENT]);
    let already_flat = query(&endpoint, "close all", "close_batch").await;
    assert_close_batch_instruments(&already_flat, &[]);
    assert_eq!(
        venue
            .state
            .lock()
            .unwrap()
            .close_batch
            .as_ref()
            .unwrap()
            .spot_requests,
        recovery_spot_requests,
        "perpetual close commands must not perform extra spot balance reads"
    );

    let positions = query(&endpoint, "query positions", "positions").await;
    let positions = positions.as_array().unwrap();
    assert_eq!(positions.len(), 1, "{positions:?}");
    assert_eq!(
        positions[0]["instrument_id"],
        "vntls:fixture-USDC-SPOT.HYPERLIQUID"
    );
    let mut writes = venue
        .state
        .lock()
        .unwrap()
        .close_batch
        .as_ref()
        .unwrap()
        .writes
        .clone();
    assert_eq!(writes.len(), 4);
    writes[2..].sort_unstable();
    assert_eq!(writes, [0, 1, 0, 1]);

    drop(service.child.stdin.take());
    assert!(
        timeout(WAIT, service.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    venue.wait_disconnected().await;
}

fn assert_close_batch_instruments(batch: &Value, expected: &[&str]) {
    let mut instruments = batch["items"]
        .as_array()
        .unwrap_or_else(|| panic!("missing close batch items: {batch}"))
        .iter()
        .map(|item| {
            assert_eq!(item["outcome"]["status"], "submitted", "{item}");
            assert_eq!(item["outcome"]["data"]["reduce_only"], true, "{item}");
            assert_eq!(item["outcome"]["data"]["order_status"], "FILLED", "{item}");
            item["instrument"].as_str().unwrap()
        })
        .collect::<Vec<_>>();
    instruments.sort_unstable();
    assert_eq!(instruments, expected);
}

async fn exercise_risk_controls(environment: Environment, namespace: &str) {
    let venue = MockVenue::with_risk_exposure().await;
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let endpoint = Endpoint::with_namespace(environment, namespace).unwrap();

    let mut first = FixtureService::start(environment, &journal, namespace, &venue);
    assert_eq!(
        first.event("fixture_ready").await["environment"],
        environment.as_str()
    );
    wait_for_state(&endpoint, "ready").await;
    assert_account_queries(&endpoint).await;
    assert_risk_status(&endpoint, "query risk", false).await;
    assert_order_error(&endpoint, "limit buy 0.006 at 45000", "risk_order_limit").await;
    assert_order_error(&endpoint, "twap buy 0.004 over 5", "risk_price_unbounded").await;
    // The $225 candidate exceeds the $300 cap only with both $45 venue components.
    assert_order_error(&endpoint, "limit buy 0.005 at 45000", "risk_market_limit").await;
    assert_order_error(
        &endpoint,
        &format!("amend {OPEN_ORDER_ID} size 0.005"),
        "risk_market_limit",
    )
    .await;
    assert!(venue.state.lock().unwrap().writes.is_empty());

    let (one, two) = tokio::join!(
        command(&endpoint, ORDER, Some("BTC")),
        command(&endpoint, ORDER, Some("BTC"))
    );
    assert_eq!(one["event"], "command_error", "{one}");
    assert_eq!(two["event"], "command_error", "{two}");
    let mut codes = [
        one["error"]["code"].as_str().unwrap(),
        two["error"]["code"].as_str().unwrap(),
    ];
    codes.sort_unstable();
    assert_eq!(codes, ["order_outcome_unknown", "risk_market_limit"]);
    let cloid = {
        let state = venue.state.lock().unwrap();
        assert_eq!(state.writes.len(), 1);
        state.writes[0].clone()
    };
    venue.wait_lookup(&cloid).await;
    assert_risk_status(&endpoint, "halt", true).await;
    first.child.kill().await.unwrap();
    assert!(!first.child.wait().await.unwrap().success());

    let mut second = FixtureService::start(environment, &journal, namespace, &venue);
    assert_eq!(
        second.event("fixture_ready").await["environment"],
        environment.as_str()
    );
    assert_risk_status(&endpoint, "query risk", true).await;
    assert_order_error(&endpoint, ORDER, "execution_recovering").await;
    assert_order_error(
        &endpoint,
        "scale buy 0.004 into 2 from 44000 to 45000",
        "execution_recovering",
    )
    .await;
    assert_order_error(&endpoint, "stop buy 0.004 at 46000", "execution_recovering").await;
    assert_order_error(&endpoint, "twap buy 0.004 over 5", "execution_recovering").await;

    let pending = query(&endpoint, "query pending", "pending_orders").await;
    assert_eq!(pending["total"], 1);
    assert_eq!(pending["orders"][0]["cloid"], cloid);
    let recovery = wait_for_state(&endpoint, "waiting_for_reconciliation").await;
    assert_eq!(recovery["pending_count"], 1);
    let orders = command(&endpoint, "query orders", Some("BTC")).await;
    assert_eq!(orders["event"], "command_result", "{orders}");
    let exchange = &orders["result"]["exchange"];
    assert_eq!(exchange["kind"], "orders", "{orders}");
    assert_eq!(exchange["data"].as_array().unwrap().len(), 1);

    assert_order_error(
        &endpoint,
        "limit sell 0.001 at 45000 reduce",
        "execution_recovering",
    )
    .await;
    venue.state.lock().unwrap().lookup_visible = true;
    let cancel = command(&endpoint, &format!("cancel {OPEN_ORDER_ID}"), Some("BTC")).await;
    assert_eq!(cancel["event"], "command_result", "{cancel}");
    assert_eq!(cancel["simulated"], false);
    assert_eq!(cancel["result"]["exchange"]["kind"], "cancel");
    assert_eq!(
        cancel["result"]["exchange"]["data"]["order_id"],
        OPEN_ORDER_ID.to_string()
    );
    wait_for_state(&endpoint, "ready").await;
    assert_order_error(&endpoint, ORDER, "risk_paused").await;
    let reduce = command(&endpoint, "limit sell 0.001 at 45000 reduce", Some("BTC")).await;
    assert_eq!(reduce["event"], "command_result", "{reduce}");
    assert_eq!(reduce["simulated"], false);
    assert_eq!(reduce["result"]["exchange"]["kind"], "order");
    assert_eq!(
        reduce["result"]["exchange"]["data"]["venue_order_id"],
        REDUCE_ORDER_ID.to_string()
    );

    assert_risk_status(&endpoint, "resume", false).await;
    assert_order_error(&endpoint, "limit buy 0.006 at 45000", "risk_order_limit").await;

    drop(second.child.stdin.take());
    assert!(
        timeout(WAIT, second.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    venue.wait_disconnected().await;
    let state = venue.state.lock().unwrap();
    let risk = state.risk.as_ref().unwrap();
    assert_eq!(state.writes, [cloid]);
    assert_eq!(risk.cancellations, [OPEN_ORDER_ID]);
    assert_eq!(risk.reductions, 1);
}

async fn assert_account_queries(endpoint: &Endpoint) {
    for selected in [None, Some("BTC")] {
        let balance: AccountState =
            serde_json::from_value(query_at(endpoint, "query balance", "account", selected).await)
                .unwrap();
        let usdc = balance
            .balances
            .iter()
            .find(|balance| balance.currency == Currency::USDC())
            .unwrap();
        assert_eq!(usdc.total.as_decimal(), Decimal::from(1000));
        assert_eq!(usdc.free.as_decimal(), Decimal::from(975));
    }
    let positions: Vec<PositionStatusReport> =
        serde_json::from_value(query(endpoint, "query positions", "positions").await).unwrap();
    assert_eq!(positions.len(), 2);
    for (instrument, quantity) in [(BTC_INSTRUMENT, "0.001"), (ETH_INSTRUMENT, "0.010")] {
        let position = positions
            .iter()
            .find(|row| row.instrument_id.to_string() == instrument)
            .unwrap();
        assert_eq!(
            position.quantity.as_decimal(),
            quantity.parse::<Decimal>().unwrap()
        );
    }
    for (expression, kind, btc, eth) in [
        ("query orders", "orders", OPEN_ORDER_ID, ETH_OPEN_ORDER_ID),
        (
            "query history",
            "order_history",
            BTC_HISTORY_ORDER_ID,
            ETH_HISTORY_ORDER_ID,
        ),
        (
            "query fills",
            "fills",
            BTC_HISTORY_ORDER_ID,
            ETH_HISTORY_ORDER_ID,
        ),
    ] {
        let all = query(endpoint, expression, kind).await;
        let all = all.as_array().unwrap();
        assert_eq!(all.len(), 2, "{expression}: {all:?}");
        for (instrument, oid) in [(BTC_INSTRUMENT, btc), (ETH_INSTRUMENT, eth)] {
            assert!(
                all.iter().any(|row| row["instrument_id"] == instrument
                    && row["venue_order_id"] == oid.to_string()),
                "{expression}: {all:?}"
            );
        }
        let selected = query_at(endpoint, expression, kind, Some("BTC")).await;
        assert_eq!(
            selected.as_array().unwrap().len(),
            1,
            "{expression}: {selected}"
        );
        assert_eq!(selected[0]["instrument_id"], BTC_INSTRUMENT);
        assert_eq!(selected[0]["venue_order_id"], btc.to_string());

        let explicit = query_at(
            endpoint,
            &format!("{expression} for ETH"),
            kind,
            Some("BTC"),
        )
        .await;
        assert_eq!(
            explicit.as_array().unwrap().len(),
            1,
            "{expression}: {explicit}"
        );
        assert_eq!(explicit[0]["instrument_id"], ETH_INSTRUMENT);
        assert_eq!(explicit[0]["venue_order_id"], eth.to_string());
    }

    let expression = format!("query order {ETH_OPEN_ORDER_ID}");
    let order = query(endpoint, &expression, "order_status").await;
    assert_eq!(order["venue_order_id"], ETH_OPEN_ORDER_ID.to_string());
    assert_eq!(order["instrument_id"], ETH_INSTRUMENT);
    let outside = command(endpoint, &expression, Some("BTC")).await;
    assert_eq!(outside["event"], "command_error", "{outside}");
    assert!(
        outside["error"]["message"]
            .as_str()
            .unwrap()
            .contains("outside the selected instrument")
    );
    let explicit = query_at(
        endpoint,
        &format!("{expression} for ETH"),
        "order_status",
        Some("BTC"),
    )
    .await;
    assert_eq!(explicit["venue_order_id"], ETH_OPEN_ORDER_ID.to_string());

    let rejected = command(endpoint, ORDER, None).await;
    assert_eq!(rejected["event"], "command_error", "{rejected}");
    assert_eq!(rejected["error"]["code"], "instrument_required");
}

async fn assert_risk_status(endpoint: &Endpoint, expression: &str, paused: bool) {
    let status: RiskStatus =
        serde_json::from_value(query(endpoint, expression, "risk_status").await).unwrap();
    assert_eq!(
        status,
        RiskStatus {
            paused,
            max_order_notional: Some(250.into()),
            max_market_exposure: Some(300.into()),
        }
    );
}

async fn assert_order_error(endpoint: &Endpoint, expression: &str, code: &str) {
    let reply = command(endpoint, expression, Some("BTC")).await;
    assert_eq!(reply["event"], "command_error", "{expression}: {reply}");
    assert_eq!(reply["error"]["code"], code, "{expression}: {reply}");
}

#[tokio::test]
#[ignore = "started as a subprocess by the stage 06 recovery and risk tests"]
async fn fixture_process() {
    let journal_file = env::var_os(JOURNAL_ENV).expect("fixture journal path");
    let namespace = env::var(NAMESPACE_ENV).unwrap();
    let environment: Environment = env::var(ENVIRONMENT_ENV).unwrap().parse().unwrap();
    let network = match environment {
        Environment::Testnet => HyperliquidEnvironment::Testnet,
        Environment::Mainnet => HyperliquidEnvironment::Mainnet,
        Environment::Paper | Environment::Replay => panic!("expected a signed fixture environment"),
    };
    let ws = env::var(WS_ENV).unwrap().parse().unwrap();
    let info = env::var(INFO_ENV).unwrap().parse().unwrap();
    let action_limit = env::var(ACTION_LIMIT_ENV).unwrap().parse().unwrap();
    let post_timeout = Duration::from_millis(env::var(POST_TIMEOUT_ENV).unwrap().parse().unwrap());
    let (execution, events, markets) =
        TestnetExecution::connect_recovery_fixture_with_action_limit(
            network,
            ws,
            info,
            action_limit,
            post_timeout,
        )
        .await
        .unwrap();
    assert_eq!(execution.network(), network);
    let (market_lifetime, mut market_data) = if let Some(endpoint) = env::var_os(MARKET_WS_ENV) {
        let endpoint = endpoint.into_string().unwrap().parse().unwrap();
        let (publisher, feed) = crate::market_data::channel();
        let (lifetime, stop) = tokio::sync::oneshot::channel();
        tokio::spawn(crate::market_data::run_market_fixture(
            network,
            publisher,
            stop,
            Arc::new(execution.instrument().clone()),
            endpoint,
        ));
        (Some(lifetime), Some(feed))
    } else {
        (
            None,
            env::var_os(QUOTE_ENV).map(|_| {
                let InstrumentAny::CryptoPerpetual(instrument) = execution.instrument() else {
                    panic!("expected a fixture perpetual");
                };
                let quote = QuoteTick::new(
                    instrument.id(),
                    Price::from("44999.9"),
                    Price::from("45000.0"),
                    Quantity::from("1.000"),
                    Quantity::from("1.000"),
                    1.into(),
                    1.into(),
                );
                crate::market_data::fixture_quote(quote)
            }),
        )
    };
    if market_lifetime.is_some() {
        timeout(
            WAIT,
            market_data
                .as_mut()
                .unwrap()
                .latest
                .wait_for(Option::is_some),
        )
        .await
        .unwrap()
        .unwrap();
    }
    let journal = Journal::open(Path::new(&journal_file), execution.account_address()).unwrap();
    if env::var_os(RISK_ENV).is_some() {
        journal
            .configure_risk_limits(RiskLimits {
                max_order_notional: Some(250.into()),
                max_market_exposure: Some(300.into()),
            })
            .await
            .unwrap();
    }
    let markets = Arc::new(markets);
    let reporter = Reporter::start().unwrap();
    let reports = reporter.sender();
    let execution =
        LiveExecution::start(execution, events, journal, reports.clone(), markets.clone());
    let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let shutdown = crate::watch_stdin_eof().unwrap();
    crate::reporting::report(&json!({"event":"fixture_ready", "environment": environment}))
        .unwrap();
    crate::local::run(
        listener,
        environment,
        async { shutdown.await.map_err(std::io::Error::other)? },
        market_data,
        Some(execution),
        Some(markets),
        reports,
        None,
    )
    .await
    .unwrap();
    drop(market_lifetime);
}

async fn command(endpoint: &Endpoint, expression: &str, instrument: Option<&str>) -> Value {
    timeout(WAIT, async {
        let mut stream = connect(endpoint).await.unwrap();
        write_frame(
            &mut stream,
            &Request {
                expression: expression.to_string(),
                instrument: instrument.map(str::to_owned),
                workdir: None,
            },
        )
        .await
        .unwrap();
        let reply: Reply = read_frame(&mut stream).await.unwrap().unwrap();
        serde_json::to_value(reply).unwrap()
    })
    .await
    .unwrap()
}

async fn query(endpoint: &Endpoint, expression: &str, kind: &str) -> Value {
    query_at(endpoint, expression, kind, None).await
}

async fn query_at(
    endpoint: &Endpoint,
    expression: &str,
    kind: &str,
    instrument: Option<&str>,
) -> Value {
    let mut value = command(endpoint, expression, instrument).await;
    assert_eq!(value["event"], "command_result", "{expression}: {value}");
    assert_eq!(value["simulated"], false, "{expression}: {value}");
    assert_eq!(value["result"]["exchange"]["kind"], kind);
    value["result"]["exchange"]["data"].take()
}

async fn wait_for_state(endpoint: &Endpoint, expected: &str) -> Value {
    timeout(WAIT, async {
        loop {
            let status = query(endpoint, "query status", "recovery_status").await;
            if status["state"] == expected {
                return status;
            }
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("recovery never entered {expected}"))
}

async fn wait_live_ready(live: &LiveExecution) {
    timeout(WAIT, async {
        while live.order_guard(None).is_err() {
            sleep(POLL).await;
        }
    })
    .await
    .expect("Execution did not finish reconciliation");
}

struct FixtureService {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

impl FixtureService {
    fn start(environment: Environment, journal: &Path, namespace: &str, venue: &MockVenue) -> Self {
        Self::start_with_market(environment, journal, namespace, venue, None)
    }

    fn start_with_market(
        environment: Environment,
        journal: &Path,
        namespace: &str,
        venue: &MockVenue,
        market: Option<SocketAddr>,
    ) -> Self {
        Self::start_with_action_window(
            environment,
            journal,
            namespace,
            venue,
            market,
            DEFAULT_WS_ACTION_LIMIT,
            Duration::from_secs(1),
        )
    }

    fn start_with_action_window(
        environment: Environment,
        journal: &Path,
        namespace: &str,
        venue: &MockVenue,
        market: Option<SocketAddr>,
        action_limit: u16,
        post_timeout: Duration,
    ) -> Self {
        let (risk, needs_quote, needs_host) = {
            let state = venue.state.lock().unwrap();
            let needs_host = state.strategy_preview.is_some()
                || state.strategy_execution
                || state.trade_concurrency.is_some()
                || state
                    .shared_action_budget
                    .as_ref()
                    .is_some_and(|fixture| fixture.load_host);
            (
                state.risk.is_some(),
                state.percentage_orders.is_some() || needs_host,
                needs_host,
            )
        };
        let test_executable = env::current_exe().unwrap();
        let mut process = if needs_host || market.is_some() {
            let host_name = format!("ts-strategy-host{}", env::consts::EXE_SUFFIX);
            let host = env::var_os("CARGO_TARGET_DIR")
                .and_then(|target| {
                    test_executable
                        .ancestors()
                        .skip(1)
                        .filter_map(Path::file_name)
                        .map(|profile| Path::new(&target).join(profile).join(&host_name))
                        .find(|path| path.is_file())
                })
                .or_else(|| {
                    test_executable
                        .ancestors()
                        .skip(1)
                        .map(|directory| directory.join(&host_name))
                        .find(|path| path.is_file())
                })
                .expect("build ts-strategy-host in the test's Cargo target directory and profile");
            // The daemon resolves the host beside its own binary. The unit-test
            // executable normally lives in deps/, where the standalone host is absent.
            let directory = journal.parent().unwrap();
            let daemon = directory.join(test_executable.file_name().unwrap());
            let staged_host = directory.join(host_name);
            for (source, destination) in [(&test_executable, &daemon), (&host, &staged_host)] {
                if !destination.is_file() && fs::hard_link(source, destination).is_err() {
                    fs::copy(source, destination).unwrap();
                }
            }
            let mut process = Command::new(daemon);
            process.env(
                "VELO_STRATEGY_DIR",
                Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/strategies"),
            );
            process
        } else {
            Command::new(test_executable)
        };
        if let Some(market) = market {
            process.env(MARKET_WS_ENV, market.to_string());
        }
        if risk {
            process.env(RISK_ENV, "1");
        } else {
            process.env_remove(RISK_ENV);
        }
        if needs_quote {
            process.env(QUOTE_ENV, "1");
        } else {
            process.env_remove(QUOTE_ENV);
        }
        let mut child = process
            .args([
                "--exact",
                "live::tests::fixture_process",
                "--ignored",
                "--nocapture",
            ])
            .env(JOURNAL_ENV, journal)
            .env(NAMESPACE_ENV, namespace)
            .env(ENVIRONMENT_ENV, environment.as_str())
            .env(WS_ENV, venue.websocket.to_string())
            .env(INFO_ENV, venue.info.to_string())
            .env(ACTION_LIMIT_ENV, action_limit.to_string())
            .env(POST_TIMEOUT_ENV, post_timeout.as_millis().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Self { child, lines }
    }

    async fn event(&mut self, event: &str) -> Value {
        let mut observed = Vec::new();
        timeout(WAIT, async {
            while let Some(line) = self.lines.next_line().await.unwrap() {
                // libtest may prefix the first event with its own text.
                if let Some(start) = line.find('{')
                    && let Ok(value) = serde_json::from_str::<Value>(&line[start..])
                    && value["event"] == event
                {
                    return value;
                }
                observed.push(line);
            }
            panic!("expected {event}; child exited. Output: {observed:?}");
        })
        .await
        .unwrap_or_else(|_| panic!("expected {event}; observed {observed:?}"))
    }
}

#[derive(Default)]
struct VenueState {
    connections: usize,
    disconnected: usize,
    writes: Vec<String>,
    lookups: Vec<String>,
    lookup_visible: bool,
    risk: Option<RiskVenueState>,
    percentage_orders: Option<Vec<(bool, String)>>,
    close_batch: Option<CloseBatchVenueState>,
    strategy_perf: Option<StrategyPerfState>,
    strategy_preview: Option<StrategyPreviewVenueState>,
    order_acknowledgment: Option<Arc<PostGate>>,
    strategy_execution: bool,
    replay_queries: Option<ReplayQueryResponses>,
    trade_concurrency: Option<trade_concurrency::ConcurrentTradeVenue>,
    private_subscriptions: usize,
    hold_reconnect: bool,
    disconnect_scenario: bool,
    recovery_open: Option<Vec<Value>>,
    recovery_position: Option<Value>,
    missing_balances: bool,
    native_twap: Option<NativeTwapFixture>,
    protection_recovery: Option<protection_recovery::VenueFixture>,
    shared_action_budget: Option<shared_action_budget::VenueFixture>,
    withheld_post: Option<u64>,
}

struct NativeTwapFixture {
    acknowledge: bool,
    writes: usize,
    history_id: Option<u64>,
    status: &'static str,
}

const NATIVE_TWAP_ID: u64 = 9_007_199_254_741_033;

#[derive(Default)]
struct ReplayQueryResponses {
    clearinghouse: Value,
    order: Option<Value>,
}

#[derive(Default)]
struct PostGate {
    sent: Notify,
    acknowledge: Notify,
}

#[derive(Default)]
struct StrategyPreviewVenueState {
    placement: Arc<PostGate>,
    cancellation: Arc<PostGate>,
    cloid: Option<String>,
    cancellations: Vec<u64>,
}

impl StrategyPreviewVenueState {
    fn reply(&mut self, action: &Value) -> (Value, Arc<PostGate>) {
        match action["type"].as_str() {
            Some("order") => {
                let mut orders = action["orders"].as_array().unwrap().clone();
                assert_eq!(orders.len(), 1);
                let order = orders[0].as_object_mut().unwrap();
                let cloid = order.remove("c").unwrap();
                assert!(self.cloid.replace(cloid.as_str().unwrap().into()).is_none());
                assert_eq!(
                    orders[0],
                    json!({
                        "a": 0, "b": true, "p": "51100", "s": "0.001", "r": false,
                        "t": {"trigger": {"isMarket": false, "triggerPx": "51000", "tpsl": "sl"}}
                    })
                );
                (
                    json!({"type": "order", "data": {"statuses": [{"resting": {"oid": PREVIEW_ORDER_ID}}]}}),
                    Arc::clone(&self.placement),
                )
            }
            Some("cancel") => {
                assert!(self.cloid.is_some());
                assert!(self.cancellations.is_empty(), "duplicate preview cancel");
                assert_eq!(action["cancels"], json!([{"a": 0, "o": PREVIEW_ORDER_ID}]));
                self.cancellations.push(PREVIEW_ORDER_ID);
                (
                    json!({"type": "cancel", "data": {"statuses": ["success"]}}),
                    Arc::clone(&self.cancellation),
                )
            }
            _ => panic!("unexpected order_preview action: {action}"),
        }
    }

    fn order_status(&self, order_id: &Value) -> Value {
        if self.cloid.as_deref().is_some_and(|cloid| {
            order_id.as_u64() == Some(PREVIEW_ORDER_ID) || order_id.as_str() == Some(cloid)
        }) {
            let mut order = fixture_order("BTC", PREVIEW_ORDER_ID, "51100", "0.001");
            order["cloid"] = json!(self.cloid);
            order["orderType"] = json!("Stop Limit");
            order["triggerPx"] = json!("51000");
            order["isTrigger"] = json!(true);
            let status = if self.cancellations.is_empty() {
                "open"
            } else {
                "canceled"
            };
            json!({"status": "order", "order": fixture_order_status(order, status)})
        } else {
            json!({"status": "unknownOid"})
        }
    }
}

#[derive(Default)]
struct StrategyPerfState {
    delay: Duration,
    limit_orders: bool,
    ack_waits: Vec<Duration>,
    peak_unacknowledged: usize,
    opens: usize,
    closes: usize,
    position: bool,
}

impl StrategyPerfState {
    fn order_reply(&mut self, order: &Value) -> Value {
        assert_eq!(order["a"], 0, "expected BTC order: {order}");
        assert_eq!(order["s"], "0.001");
        let buy = order["b"].as_bool().unwrap();
        assert_eq!(order["r"], !buy);
        if self.limit_orders {
            assert!(buy, "expected a BUY limit order: {order}");
            assert_eq!(order["p"], "45000");
            assert_eq!(order["t"], json!({"limit": {"tif": "Gtc"}}));
            self.opens += 1;
            return json!({"type": "order", "data": {"statuses": [{
                "resting": {"oid": 10_000 + self.opens}
            }]}});
        }
        assert_eq!(order["t"], json!({"limit": {"tif": "Ioc"}}));
        assert_ne!(self.position, buy, "expected alternating opens and closes");
        self.position = buy;
        if buy {
            self.opens += 1;
        } else {
            self.closes += 1;
        }
        json!({"type": "order", "data": {"statuses": [{
            "filled": {"totalSz": "0.001", "avgPx": "45000", "oid": 10_000 + self.opens + self.closes}
        }]}})
    }
}

struct CloseBatchVenueState {
    open: [bool; 2],
    writes: Vec<usize>,
    spot_requests: usize,
}

struct RiskVenueState {
    open_order: bool,
    position: bool,
    cancellations: Vec<u64>,
    reductions: usize,
}

impl RiskVenueState {
    fn with_exposure() -> Self {
        Self {
            open_order: true,
            position: true,
            cancellations: Vec::new(),
            reductions: 0,
        }
    }
}

struct MockVenue {
    websocket: SocketAddr,
    info: SocketAddr,
    state: Arc<Mutex<VenueState>>,
    private_frames: broadcast::Sender<Message>,
    tasks: [JoinHandle<()>; 2],
}

pub(crate) struct StrategyPerfVenue(MockVenue);

impl StrategyPerfVenue {
    pub(crate) async fn start(delay: Duration) -> Self {
        Self::with_workload(delay, false).await
    }

    pub(crate) async fn start_limit(delay: Duration) -> Self {
        Self::with_workload(delay, true).await
    }

    async fn with_workload(delay: Duration, limit_orders: bool) -> Self {
        Self(
            MockVenue::with_state(VenueState {
                strategy_perf: Some(StrategyPerfState {
                    delay,
                    limit_orders,
                    ..StrategyPerfState::default()
                }),
                ..VenueState::default()
            })
            .await,
        )
    }

    pub(crate) async fn connect(
        &self,
    ) -> (
        TestnetExecution,
        TestnetExecutionEvents,
        TestnetMarketCatalog,
    ) {
        TestnetExecution::connect_recovery_fixture(self.0.websocket, self.0.info)
            .await
            .unwrap()
    }

    pub(crate) fn counts(&self) -> (usize, usize, bool) {
        let state = self.0.state.lock().unwrap();
        let perf = state.strategy_perf.as_ref().unwrap();
        (perf.opens, perf.closes, perf.position)
    }

    pub(crate) fn peak_unacknowledged(&self) -> usize {
        let state = self.0.state.lock().unwrap();
        state.strategy_perf.as_ref().unwrap().peak_unacknowledged
    }

    pub(crate) fn ack_wait_ms(&self) -> [u64; 3] {
        let mut waits = self
            .0
            .state
            .lock()
            .unwrap()
            .strategy_perf
            .as_ref()
            .unwrap()
            .ack_waits
            .clone();
        if waits.is_empty() {
            return [0; 3];
        }
        waits.sort_unstable();
        [50, 95, 100].map(|percentile| {
            let rank = (percentile * waits.len()).div_ceil(100);
            waits[rank - 1].as_millis() as u64
        })
    }
}

impl MockVenue {
    async fn start() -> Self {
        Self::with_state(VenueState::default()).await
    }

    async fn with_risk_exposure() -> Self {
        Self::with_state(VenueState {
            risk: Some(RiskVenueState::with_exposure()),
            ..VenueState::default()
        })
        .await
    }

    async fn with_state(state: VenueState) -> Self {
        let websocket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let info = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let state = Arc::new(Mutex::new(state));
        let (private_frames, _) = broadcast::channel(32);
        Self {
            websocket: websocket.local_addr().unwrap(),
            info: info.local_addr().unwrap(),
            private_frames: private_frames.clone(),
            tasks: [
                tokio::spawn(serve_websocket(websocket, state.clone(), private_frames)),
                tokio::spawn(serve_info(info, state.clone())),
            ],
            state,
        }
    }

    async fn wait_lookup(&self, cloid: &str) {
        timeout(WAIT, async {
            while !self
                .state
                .lock()
                .unwrap()
                .lookups
                .iter()
                .any(|id| id == cloid)
            {
                sleep(POLL).await;
            }
        })
        .await
        .expect("venue was never queried for the lost acknowledgment");
    }

    async fn wait_disconnected(&self) {
        timeout(WAIT, async {
            loop {
                {
                    let state = self.state.lock().unwrap();
                    if state.connections == state.disconnected {
                        break;
                    }
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("fixture connections did not close");
    }
}

impl Drop for MockVenue {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn serve_websocket(
    listener: TcpListener,
    state: Arc<Mutex<VenueState>>,
    private_frames: broadcast::Sender<Message>,
) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        while state.lock().unwrap().hold_reconnect {
            sleep(POLL).await;
        }
        let mut socket = accept_async(stream).await.unwrap();
        let mut private_frames = private_frames.subscribe();
        let mut delayed_replies = FuturesUnordered::new();
        state.lock().unwrap().connections += 1;
        loop {
            let message = tokio::select! {
                incoming = socket.next() => match incoming {
                    Some(Ok(message)) => message,
                    _ => break,
                },
                outgoing = private_frames.recv() => {
                    let message = outgoing.unwrap();
                    let closing = message.is_close();
                    socket.send(message).await.unwrap();
                    if closing { break; }
                    continue;
                }
                ready = delayed_replies.next(), if !delayed_replies.is_empty() => {
                    let (reply, cloid, started): (Message, String, Instant) = ready.unwrap();
                    record_perf_ack_wait(&state, started.elapsed());
                    latency_probe::mock_reply_ready(&cloid);
                    socket.send(reply).await.unwrap();
                    continue;
                }
            };
            let Message::Text(text) = message else {
                continue;
            };
            let received = latency_probe::now();
            let request: Value = serde_json::from_str(text.as_str()).unwrap();
            if request["method"] == "ping" {
                socket
                    .send(Message::Text(json!({"channel":"pong"}).to_string().into()))
                    .await
                    .unwrap();
                continue;
            }
            if request["method"] == "subscribe" {
                let subscription = &request["subscription"];
                if subscription["type"] == "userEvents" {
                    state.lock().unwrap().private_subscriptions += 1;
                }
                socket
                    .send(Message::Text(
                        json!({
                            "channel": "subscriptionResponse",
                            "data": {"method": "subscribe", "subscription": subscription},
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                continue;
            }
            assert_eq!(request["method"], "post");
            let payload = &request["request"]["payload"];
            let signature = &payload["signature"];
            for component in ["r", "s"] {
                let digits = signature[component]
                    .as_str()
                    .unwrap()
                    .strip_prefix("0x")
                    .unwrap();
                assert_eq!(digits.len(), 64);
                assert!(digits.bytes().all(|digit| digit.is_ascii_hexdigit()));
            }
            assert!(matches!(signature["v"].as_u64(), Some(27 | 28)));
            assert!(payload["nonce"].as_u64().is_some_and(|nonce| nonce > 0));
            let action = &payload["action"];
            let (response, delay, held_post, perf_cloid, overlap_acks) = {
                let mut state = state.lock().unwrap();
                if let Some(preview) = &mut state.strategy_preview {
                    let (response, acknowledgment) = preview.reply(action);
                    (
                        Some(response),
                        Duration::ZERO,
                        Some(acknowledgment),
                        None,
                        false,
                    )
                } else if let Some(budget) = &mut state.shared_action_budget {
                    (
                        budget.post(action, request["id"].as_u64().unwrap()),
                        Duration::ZERO,
                        None,
                        None,
                        false,
                    )
                } else if let Some(concurrency) = &mut state.trade_concurrency {
                    let response = concurrency.reply(action, request["id"].as_u64().unwrap());
                    (response, Duration::ZERO, None, None, false)
                } else {
                    let (delay, cloid, overlap_acks) = state.strategy_perf.as_mut().map_or(
                        (Duration::ZERO, None, false),
                        |perf| {
                            perf.peak_unacknowledged =
                                perf.peak_unacknowledged.max(delayed_replies.len() + 1);
                            (
                                perf.delay,
                                action["orders"][0]["c"].as_str(),
                                perf.limit_orders,
                            )
                        },
                    );
                    let held_post = state.order_acknowledgment.clone();
                    (
                        handle_action(&mut state, action),
                        delay,
                        held_post,
                        cloid,
                        overlap_acks,
                    )
                }
            };
            if let (Some(cloid), Some(received)) = (perf_cloid, received) {
                latency_probe::mock_received(cloid, received);
            }
            if let Some(response) = response {
                if let Some(held_post) = held_post {
                    held_post.sent.notify_one();
                    held_post.acknowledge.notified().await;
                }
                let reply = json!({
                    "channel": "post",
                    "data": {"id": request["id"], "response": {"type": "action", "payload": {
                        "status": "ok", "response": response
                    }}}
                });
                let reply = Message::Text(reply.to_string().into());
                if !delay.is_zero() {
                    let started = Instant::now();
                    let timer = sleep(delay);
                    if overlap_acks {
                        let cloid = perf_cloid.unwrap().to_owned();
                        delayed_replies.push(async move {
                            timer.await;
                            (reply, cloid, started)
                        });
                        continue;
                    }
                    timer.await;
                    record_perf_ack_wait(&state, started.elapsed());
                }
                if let Some(cloid) = perf_cloid {
                    latency_probe::mock_reply_ready(cloid);
                }
                socket.send(reply).await.unwrap();
            } else {
                let mut state = state.lock().unwrap();
                if state.strategy_execution {
                    state.withheld_post = request["id"].as_u64();
                }
            }
        }
        state.lock().unwrap().disconnected += 1;
    }
}

fn record_perf_ack_wait(state: &Mutex<VenueState>, waited: Duration) {
    state
        .lock()
        .unwrap()
        .strategy_perf
        .as_mut()
        .unwrap()
        .ack_waits
        .push(waited);
}

fn handle_action(state: &mut VenueState, action: &Value) -> Option<Value> {
    if state.protection_recovery.is_some() {
        return protection_recovery::post(state, action);
    }
    if action["type"] == "cancel" {
        assert_eq!(action["cancels"], json!([{"a": 0, "o": OPEN_ORDER_ID}]));
        let risk = state.risk.as_mut().unwrap();
        assert!(risk.open_order);
        risk.open_order = false;
        risk.cancellations.push(OPEN_ORDER_ID);
        return Some(json!({"type": "cancel", "data": {"statuses": ["success"]}}));
    }
    if action["type"] == "twapOrder"
        && let Some(native) = &mut state.native_twap
    {
        native.writes += 1;
        return native.acknowledge.then(|| {
            json!({
                "type": "twapOrder", "data": {"status": {"running": {"twapId": NATIVE_TWAP_ID}}}
            })
        });
    }
    assert_eq!(action["type"], "order");
    let orders = action["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 1);
    let order = &orders[0];
    if state.disconnect_scenario {
        state.writes.push(order["c"].as_str().unwrap().to_owned());
        if state.writes.len() == 1 {
            return None;
        }
        let oid = ORDER_ID + state.writes.len() as u64;
        return Some(json!({"type": "order", "data": {"statuses": [{"resting": {"oid": oid}}]}}));
    }
    if state.strategy_execution {
        state.writes.push(order["c"].as_str().unwrap().to_owned());
        let status = match state.writes.len() {
            // The event stream will confirm this order after an ambiguous POST.
            1 => return None,
            2 => json!({"resting": {"oid": PREVIEW_ORDER_ID + 1}}),
            3 => json!({"error": "fixture venue rejection"}),
            4 | 5 => json!({"resting": {"oid": PREVIEW_ORDER_ID + state.writes.len() as u64}}),
            _ => panic!("unexpected fixture order: {action}"),
        };
        return Some(json!({"type": "order", "data": {"statuses": [status]}}));
    }
    if let Some(perf) = &mut state.strategy_perf {
        return Some(perf.order_reply(order));
    }
    if let Some(close) = &mut state.close_batch {
        let index = order["a"].as_u64().unwrap() as usize;
        let (buy, size, price) = [(false, "0.001", "45000"), (true, "0.010", "3000")][index];
        assert_eq!(order["b"], buy);
        assert_eq!(order["r"], true);
        assert_eq!(order["t"], json!({"limit":{"tif":"Ioc"}}));
        assert_eq!(
            order["s"].as_str().unwrap().parse::<Decimal>().unwrap(),
            size.parse::<Decimal>().unwrap()
        );
        assert!(close.open[index], "repeat close request for asset {index}");
        close.open[index] = false;
        close.writes.push(index);
        return Some(json!({"type": "order", "data": {"statuses": [{
            "filled": {"totalSz": size, "avgPx": price, "oid": 1000 + close.writes.len()}
        }]}}));
    }
    assert_eq!(order["a"], 0);
    if let Some(orders) = &mut state.percentage_orders {
        assert_eq!(order["r"], false);
        assert_eq!(order["t"], json!({"limit":{"tif":"Ioc"}}));
        let quantity = order["s"].as_str().unwrap();
        orders.push((order["b"].as_bool().unwrap(), quantity.to_owned()));
        return Some(json!({"type": "order", "data": {"statuses": [{
            "filled": {"totalSz": quantity, "avgPx": "45000", "oid": ETH_HISTORY_ORDER_ID + orders.len() as u64}
        }]}}));
    }
    assert_eq!(order["p"], "45000");
    if order["r"] == true {
        assert_eq!(order["b"], false);
        assert_eq!(order["s"], "0.001");
        let risk = state.risk.as_mut().unwrap();
        assert!(risk.position);
        risk.position = false;
        risk.reductions += 1;
        return Some(json!({"type": "order", "data": {"statuses": [{
            "filled": {"totalSz": "0.001", "avgPx": "45000", "oid": REDUCE_ORDER_ID}
        }]}}));
    }
    assert_eq!(order["b"], true);
    assert_eq!(order["s"], "0.004");
    state.writes.push(order["c"].as_str().unwrap().to_owned());
    state
        .order_acknowledgment
        .as_ref()
        .map(|_| json!({"type": "order", "data": {"statuses": [{"resting": {"oid": ORDER_ID}}]}}))
}

fn fixture_order(coin: &str, oid: u64, price: &str, size: &str) -> Value {
    json!({"coin": coin, "side": "B", "oid": oid, "limitPx": price, "sz": size,
        "origSz": size, "timestamp": 1700000000000_u64, "cloid": null, "tif": "Gtc",
        "reduceOnly": false, "orderType": "Limit"})
}

fn fixture_order_status(order: Value, status: &str) -> Value {
    json!({"order": order, "status": status, "statusTimestamp": 1700000001000_u64})
}

fn fixture_history_order(coin: &str, oid: u64, price: &str, size: &str) -> Value {
    let mut order = fixture_order(coin, oid, price, size);
    order["sz"] = json!("0");
    fixture_order_status(order, "filled")
}

fn fixture_fill(coin: &str, oid: u64, tid: u64, price: &str, size: &str) -> Value {
    json!({"coin": coin, "time": 1700000001000_u64, "oid": oid, "tid": tid,
        "side": "B", "px": price, "sz": size, "startPosition": "0", "dir": "Open Long",
        "closedPnl": "0", "fee": "0.01", "feeToken": "USDC", "crossed": false,
        "hash": "0x0000000000000000000000000000000000000000000000000000000000000000"})
}

fn fixture_clearinghouse(positions: Vec<Value>) -> Value {
    json!({"assetPositions": positions, "withdrawable": "1000",
        "crossMarginSummary": {"accountValue": "1000", "totalRawUsd": "1000",
            "totalNtlPos": "0", "totalMarginUsed": "0"}})
}

fn fixture_position(coin: &str, price: &str, size: &str, value: &str, margin: &str) -> Value {
    json!({"type": "oneWay", "position": {
        "coin": coin, "szi": size, "entryPx": price, "positionValue": value,
        "leverage": {"type": "cross", "value": 3},
        "cumFunding": {"allTime": "0", "sinceOpen": "0", "sinceChange": "0"},
        "marginUsed": margin, "returnOnEquity": "0", "unrealizedPnl": "0"
    }})
}

fn risk_open_orders(risk: &RiskVenueState) -> Vec<Value> {
    let mut orders = vec![fixture_order("ETH", ETH_OPEN_ORDER_ID, "3000", "0.010")];
    if risk.open_order {
        orders.push(fixture_order("BTC", OPEN_ORDER_ID, "45000", "0.001"));
    }
    orders
}

async fn serve_info(listener: TcpListener, state: Arc<Mutex<VenueState>>) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let Some((mut stream, request)) = read_request(stream).await else {
            continue;
        };
        let reply = {
            let mut state = state.lock().unwrap();
            if let Some(fixture) = &mut state.protection_recovery {
                fixture.requests.push(request.clone());
            }
            match request["type"].as_str() {
                Some("l2Book") if state.close_batch.is_some() || state.strategy_perf.is_some() => {
                    let coin = request["coin"].as_str().unwrap();
                    let (bid, ask) = match coin {
                        "BTC" => ("44999.9", "45000"),
                        "ETH" => ("2999.9", "3000"),
                        _ => panic!("unexpected quote market {coin}"),
                    };
                    json!({"coin": coin, "time": 1_700_000_000_000_u64, "levels": [
                        [{"px": bid, "sz": "1", "n": 1}],
                        [{"px": ask, "sz": "1", "n": 1}],
                    ]})
                }
                Some("clearinghouseState")
                    if state
                        .replay_queries
                        .as_ref()
                        .is_some_and(|replay| !replay.clearinghouse.is_null()) =>
                {
                    state.replay_queries.as_ref().unwrap().clearinghouse.clone()
                }
                Some("spotClearinghouseState") if state.replay_queries.is_some() => {
                    json!({"balances": []})
                }
                Some("userAbstraction") if state.replay_queries.is_some() => json!("disabled"),
                Some("activeAssetData") if state.replay_queries.is_some() => json!({
                    "user": request["user"], "coin": "BTC", "leverage": {"type": "cross", "value": 1},
                    "maxTradeSzs": ["10", "10"], "availableToTrade": ["0", "0"], "markPx": "99.5",
                }),
                Some("orderStatus") if let Some(replay) = &state.replay_queries => replay
                    .order
                    .as_ref()
                    .filter(|order| {
                        request["oid"] == order["order"]["oid"]
                            || request["oid"] == order["order"]["cloid"]
                    })
                    .map_or_else(
                        || json!({"status": "unknownOid"}),
                        |order| json!({"status": "order", "order": order}),
                    ),
                Some("clearinghouseState") if let Some(position) = &state.recovery_position => {
                    fixture_clearinghouse(vec![position.clone()])
                }
                Some("frontendOpenOrders" | "openOrders")
                    if let Some(orders) = &state.recovery_open =>
                {
                    json!(orders)
                }
                Some("spotClearinghouseState") if state.missing_balances => json!({}),
                Some("twapHistory") if let Some(native) = &state.native_twap => {
                    json!([{"twapId": native.history_id, "state": {
                        "coin": "BTC", "user": request["user"], "side": "B", "sz": "0.004",
                        "executedSz": "0.004", "executedNtl": "180", "minutes": 5,
                        "reduceOnly": false, "randomize": false, "timestamp": 1700000000000_u64
                    }, "status": {"status": native.status}, "time": 1700000001000_u64}])
                }
                Some("clearinghouseState") if state.strategy_perf.is_some() => {
                    let perf = state.strategy_perf.as_ref().unwrap();
                    let positions = if perf.position {
                        vec![fixture_position("BTC", "45000", "0.001", "45", "15")]
                    } else {
                        Vec::new()
                    };
                    fixture_clearinghouse(positions)
                }
                Some("frontendOpenOrders" | "twapHistory") if state.strategy_perf.is_some() => {
                    json!([])
                }
                Some("clearinghouseState") if state.close_batch.is_some() => {
                    let close = state.close_batch.as_ref().unwrap();
                    let mut positions = Vec::new();
                    if close.open[0] {
                        positions.push(fixture_position("BTC", "45000", "0.001", "45", "15"));
                    }
                    if close.open[1] {
                        positions.push(fixture_position("ETH", "3000", "-0.010", "30", "10"));
                    }
                    fixture_clearinghouse(positions)
                }
                Some("spotClearinghouseState") if state.close_batch.is_some() => {
                    state.close_batch.as_mut().unwrap().spot_requests += 1;
                    json!({"balances": [{"coin": "vntls:fixture", "token": 1,
                        "total": "1", "hold": "0", "entryNtl": "1"}]})
                }
                Some("activeAssetData") if state.percentage_orders.is_some() => {
                    assert_eq!(request["coin"], "BTC");
                    let user = request["user"].as_str().unwrap();
                    json!({"user": user, "coin": "BTC", "leverage": {"type": "cross", "value": 3},
                        "maxTradeSzs": ["0.02", "0.03"], "availableToTrade": ["300", "450"],
                        "markPx": "45000"})
                }
                Some("orderStatus") if state.strategy_preview.is_some() => state
                    .strategy_preview
                    .as_ref()
                    .unwrap()
                    .order_status(&request["oid"]),
                Some("orderStatus") if state.strategy_execution && state.lookup_visible => {
                    let by_client = state
                        .writes
                        .iter()
                        .position(|cloid| request["oid"] == *cloid);
                    let by_venue = request["oid"].as_u64().and_then(|oid| {
                        (PREVIEW_ORDER_ID..=PREVIEW_ORDER_ID + 1)
                            .contains(&oid)
                            .then(|| (oid - PREVIEW_ORDER_ID) as usize)
                    });
                    match by_client.or(by_venue) {
                        Some(index @ 0..=1) => {
                            let cloid = state.writes[index].clone();
                            let (status, size, remaining) = if index == 0 {
                                ("canceled", "0.004", "0.001")
                            } else {
                                ("filled", "0.003", "0.000")
                            };
                            let mut order = fixture_order(
                                "BTC",
                                PREVIEW_ORDER_ID + index as u64,
                                "45000",
                                size,
                            );
                            order["cloid"] = json!(cloid);
                            order["sz"] = json!(remaining);
                            json!({"status": "order", "order": fixture_order_status(order, status)})
                        }
                        _ => json!({"status": "unknownOid"}),
                    }
                }
                Some("orderStatus") if let Some(fixture) = &state.protection_recovery => {
                    fixture.order_status(&request["oid"])
                }
                Some("orderStatus") if let Some(fixture) = &mut state.shared_action_budget => {
                    fixture.order_status(&request["oid"])
                }
                Some("orderStatus") if request["oid"].is_u64() => {
                    let order = state.risk.as_ref().and_then(|risk| {
                        risk_open_orders(risk)
                            .into_iter()
                            .find(|order| order["oid"] == request["oid"])
                    });
                    order.map_or_else(
                        || json!({"status":"unknownOid"}),
                        |order| json!({"status":"order", "order": fixture_order_status(order, "open")}),
                    )
                }
                Some("orderStatus") => {
                    let cloid = request["oid"].as_str().unwrap().to_owned();
                    let found = state.lookup_visible && state.writes.contains(&cloid);
                    state.lookups.push(cloid.clone());
                    if found {
                        let mut order = fixture_history_order("BTC", ORDER_ID, "45000", "0.004");
                        order["order"]["cloid"] = json!(cloid);
                        json!({"status": "order", "order": order})
                    } else {
                        json!({"status":"unknownOid"})
                    }
                }
                Some("userFills") if state.lookup_visible => {
                    json!([fixture_fill("BTC", ORDER_ID, TRADE_ID, "45000", "0.004")])
                }
                Some("userFills") if state.risk.is_some() => json!([
                    fixture_fill("BTC", BTC_HISTORY_ORDER_ID, TRADE_ID + 1, "45000", "0.001"),
                    fixture_fill("ETH", ETH_HISTORY_ORDER_ID, TRADE_ID + 2, "3000", "0.010"),
                ]),
                Some("userFills") => json!([]),
                Some("historicalOrders") if state.risk.is_some() => json!([
                    fixture_history_order("BTC", BTC_HISTORY_ORDER_ID, "45000", "0.001"),
                    fixture_history_order("ETH", ETH_HISTORY_ORDER_ID, "3000", "0.010"),
                ]),
                Some("spotClearinghouseState") if state.risk.is_some() => json!({"balances": []}),
                Some("userAbstraction") if state.risk.is_some() => json!("disabled"),
                Some("clearinghouseState") if state.risk.is_some() => {
                    let mut positions = vec![fixture_position("ETH", "3000", "0.010", "30", "10")];
                    let (notional, margin, withdrawable) = if state.risk.as_ref().unwrap().position
                    {
                        positions.push(fixture_position("BTC", "45000", "0.001", "45", "15"));
                        ("75", "25", "975")
                    } else {
                        ("30", "10", "990")
                    };
                    json!({"assetPositions": positions, "withdrawable": withdrawable,
                        "crossMarginSummary": {"accountValue": "1000", "totalRawUsd": "1000",
                            "totalNtlPos": notional, "totalMarginUsed": margin}})
                }
                Some("frontendOpenOrders" | "openOrders") if state.risk.is_some() => {
                    json!(risk_open_orders(state.risk.as_ref().unwrap()))
                }
                Some("allMids") if state.risk.is_some() => json!({"BTC": "45000"}),
                Some("twapHistory") if state.risk.is_some() => json!([]),
                Some("frontendOpenOrders" | "openOrders" | "twapHistory") => json!([]),
                Some("spotClearinghouseState") => json!({"balances": []}),
                Some("userAbstraction") => json!("disabled"),
                Some("clearinghouseState") => fixture_clearinghouse(Vec::new()),
                _ => panic!("unexpected fixture request: {request}"),
            }
        };
        let body = reply.to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
    }
}

async fn read_request(stream: TcpStream) -> Option<(TcpStream, Value)> {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    if stream.read_line(&mut line).await.unwrap() == 0 {
        return None;
    }
    assert_eq!(line, "POST /info HTTP/1.1\r\n");
    let mut length = 0;
    loop {
        line.clear();
        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.unwrap();
    Some((stream.into_inner(), serde_json::from_slice(&body).unwrap()))
}
