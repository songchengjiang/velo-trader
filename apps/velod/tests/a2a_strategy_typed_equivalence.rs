//! Post-Phase-1 PR A2a cross-mode equivalence and structured unsupported-operation tests.
//!
//! Verifies that removing TS strategy DSL formatting/re-parsing (`trade_expression` round-trip)
//! produces equivalent order plans, exact decimal quantization, identical validation rejection
//! codes, and identical `VeloRiskGuard` outcomes across all 3 modes:
//! - Live (loopback mock Hyperliquid HTTP + WS server)
//! - Paper (`LiveNode` + `VeloPaperExecClientFactory`)
//! - Backtest (`velo strat bt run` in-process V8 `BacktestEngine`)
//!
//! Also verifies that live-only operations (`ctx.trade.twap`, `ctx.trade.cancelTwap`,
//! `ctx.query.funding`, `ctx.query.leverage`, `ctx.query.twap`) fail closed with explicit
//! structured error codes across Paper, and Backtest without panicking.

#[path = "support/execution_probe.rs"]
mod execution_probe;

#[path = "support/cli_session.rs"]
mod cli_session;

use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc::{self as std_mpsc, Receiver},
    },
    time::{Duration, Instant},
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use futures_util::{SinkExt, StreamExt};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderType, TimeInForce},
    identifiers::{AccountId, InstrumentId, StrategyId, Symbol, TraderId, Venue},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    orders::Order,
    types::{Currency, Money, Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_backtest::execution::strategy::plan_backtest_trade;
use velo_command::{protocol::Environment, strategy::StrategyTimeInForce};
use velo_engine_core::{execution::BufferedStrategyCommand, risk_guard::VeloRiskGuard};
use velo_strategy_step::{StrategyBatchOrder, StrategyExecutionEvent, StrategyTrade};
use velo_venues::{BookFeedMode, HyperliquidLiveOptions, VenueCredentials, VenueEnvironment};
use velod::{
    bridge::{BridgeSubscriptions, BridgeTelemetry, MailboxDriver, VeloStrategyBridge},
    live_host::{LiveNodeHost, LiveNodeHostConfig},
};

#[path = "a2a_strategy_typed_equivalence/amend_overfill.rs"]
mod amend_overfill;
#[path = "a2a_strategy_typed_equivalence/book_only.rs"]
mod book_only;
#[path = "a2a_strategy_typed_equivalence/live_valuation.rs"]
mod live_valuation;
#[path = "a2a_strategy_typed_equivalence/manual_close.rs"]
mod manual_close;
#[path = "a2a_strategy_typed_equivalence/market_guard.rs"]
mod market_guard;
#[path = "a2a_strategy_typed_equivalence/native_twap.rs"]
mod native_twap;
#[path = "a2a_strategy_typed_equivalence/reduce_scope.rs"]
mod reduce_scope;
#[path = "phase4/settlement_parity.rs"]
mod settlement_parity;
static TEST_PRIVATE_KEY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    loop {
        let mut bytes = [0u8; 32];
        aws_lc_rs::rand::fill(&mut bytes).unwrap();
        let secret = format!("0x{}", hex::encode(bytes));
        if velo_venues::credentials::derive_evm_signer_address(&secret).is_ok() {
            break secret;
        }
    }
});
const WAIT: Duration = Duration::from_secs(20);
static NEXT_NS: AtomicUsize = AtomicUsize::new(0);
static NODE_TEST_LOCK: Mutex<()> = Mutex::new(());

#[derive(Debug, Clone, PartialEq, Eq)]
struct PlanSignature {
    order_type: OrderType,
    side: OrderSide,
    quantity: String,
    price: Option<String>,
    trigger_price: Option<String>,
    tif: TimeInForce,
    post_only: bool,
    reduce_only: bool,
}

// Only the serialized live-node fixtures change the venue clock. Switch modes
// outside the runtime so startup, WS ACKs and history all see the same clock.
struct VenueClock;

impl VenueClock {
    fn freeze() -> Self {
        nautilus_core::time::get_atomic_clock_realtime().make_static();
        Self
    }

    fn advance(ms: u64) {
        let clock = nautilus_core::time::get_atomic_clock_realtime();
        clock.set_time(nautilus_core::UnixNanos::from_millis(
            clock.get_time_ms() + ms,
        ));
    }
}

impl Drop for VenueClock {
    fn drop(&mut self) {
        nautilus_core::time::get_atomic_clock_realtime().make_realtime();
    }
}

fn run_isolated_local_test<F, Fut>(f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    run_node_fixture(false, f);
}

fn run_node_fixture<F, Fut>(controlled_time: bool, f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    let _guard = NODE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::thread::spawn(move || {
        let _clock = controlled_time.then(VenueClock::freeze);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        // LocalSet and Runtime both move their input before the first poll.
        local.block_on(&rt, Box::pin(f()));
    })
    .join()
    .expect("isolated local test thread panicked");
}

fn velo_cli_bin() -> PathBuf {
    let bin = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
    assert!(bin.is_file(), "build velo-cli before running tests");
    bin
}

fn write_l2_parquet(path: &Path, rows: &[(i64, &str, &str)]) {
    let times: Vec<i64> = rows.iter().map(|(t, _, _)| *t).collect();
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        rows.len() * 2,
    )));
    for &(_, bid, ask) in rows {
        for px in [bid, ask] {
            let sides = levels.values();
            let level = sides.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(px);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("2.00000");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(1);
            level.append(true);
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
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

struct E2eDaemon {
    child: Child,
    namespace: String,
    environment: Environment,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
}

impl E2eDaemon {
    fn spawn(
        environment: Environment,
        extra_args: &[&str],
        workdir: Option<&Path>,
        envs: &[(&str, &str)],
    ) -> Self {
        let id = NEXT_NS.fetch_add(1, Ordering::Relaxed);
        let namespace = format!("a2a-{}-{id}", std::process::id());
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_velod"));
        cmd.env("VELO_IPC_NAMESPACE", &namespace)
            .args([
                "--environment",
                environment.as_str(),
                "--shutdown-on-stdin-eof",
            ])
            .args(extra_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(dir) = workdir {
            cmd.current_dir(dir);
        }
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn velod");
        let stdout = Self::pump(child.stdout.take().unwrap());
        let stderr = Self::pump(child.stderr.take().unwrap());
        let daemon = Self {
            child,
            namespace,
            environment,
            stdout,
            stderr,
        };
        let ready = daemon.event("process_ready");
        assert_eq!(ready["environment"], environment.as_str());
        assert_eq!(ready["kernel_initialized"], true);
        daemon
    }

    fn pump<R: std::io::Read + Send + 'static>(reader: R) -> Receiver<String> {
        let (tx, rx) = std_mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(reader).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        rx
    }

    fn event(&self, expected: &str) -> Value {
        let deadline = Instant::now() + WAIT;
        let mut seen = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.stdout.recv_timeout(remaining) {
                Ok(line) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&line)
                        && v["event"] == expected
                    {
                        return v;
                    }
                    seen.push(line);
                }
                Err(err) => {
                    let stderr: Vec<_> = self.stderr.try_iter().collect();
                    panic!(
                        "timed out waiting for `{expected}` ({err}); stdout={seen:?}; stderr={stderr:?}"
                    );
                }
            }
        }
    }

    fn cli(&self, expression: &str) -> Value {
        let out = cli_session::run(
            Command::new(velo_cli_bin())
                .env("VELO_IPC_NAMESPACE", &self.namespace)
                .env(
                    "VELO_ALIASES_FILE",
                    std::env::temp_dir().join(format!("{}-aliases.json", self.namespace)),
                )
                .args(["--environment", self.environment.as_str()]),
            expression,
        );
        assert!(
            out.status.success(),
            "CLI `{expression}` failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        self.event("command_result")
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if self.child.try_wait().ok().flatten().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for E2eDaemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn run_headless_backtest_json(args: &[&str]) -> Value {
    let out = Command::new(velo_cli_bin())
        .args(["strat", "bt"])
        .arg("run")
        .args(args)
        .arg("--json")
        .output()
        .expect("spawn velo strat bt run");
    assert!(
        out.status.success(),
        "velo strat bt run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    velo_command::test_project::bt_report(&out)
}

fn order_changes() -> (Arc<tokio::sync::Notify>, impl Drop) {
    use nautilus_common::msgbus::{self, TypedHandler};
    use nautilus_model::events::OrderEventAny;
    struct Subscription(TypedHandler<OrderEventAny>);
    impl Drop for Subscription {
        fn drop(&mut self) {
            msgbus::unsubscribe_order_events("events.order.*".into(), &self.0);
        }
    }
    let changed = Arc::new(tokio::sync::Notify::new());
    let wake = changed.clone();
    let handler = TypedHandler::from(move |_: &OrderEventAny| wake.notify_one());
    msgbus::subscribe_order_events("events.order.*".into(), handler.clone(), None);
    (changed, Subscription(handler))
}

#[derive(Default)]
struct MockDexSweep {
    listing: std::sync::atomic::AtomicBool,
    twap_stream: std::sync::atomic::AtomicBool,
    subscribed: std::sync::Mutex<Vec<String>>,
    canceled: std::sync::Mutex<Vec<Value>>,
    external_position: std::sync::atomic::AtomicBool,
    named_market: std::sync::atomic::AtomicBool,
    connections: AtomicUsize,
    fault: AtomicUsize,
    requests: std::sync::Mutex<Vec<(String, String)>>,
    scoped_pause: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    builders: AtomicUsize,
    rounds: AtomicUsize,
    round_started: tokio::sync::Notify,
    messages: AtomicUsize,
    residual_round: AtomicUsize,
    stall_builder: std::sync::atomic::AtomicBool,
}

struct MockLiveState {
    unified: std::sync::atomic::AtomicBool,
    mark_cents: AtomicUsize,
    spot_reads: AtomicUsize,
    settlement: tokio::sync::watch::Sender<Value>,
    btc_quote: tokio::sync::watch::Sender<(u64, u64)>,
    btc_book: tokio::sync::watch::Sender<(u64, u64)>,
    btc_l2_subscriptions: AtomicUsize,
    resubscribed: tokio::sync::Notify,
    exit_seen: tokio::sync::Notify,
    btc_mark: tokio::sync::watch::Sender<u64>,
    book_reads: AtomicUsize,
    rest_book_override: Mutex<Option<Value>>,
    charge_taker: std::sync::atomic::AtomicBool,
    fill_both_legs: std::sync::atomic::AtomicBool,
    clearinghouse_time_ms: Mutex<Option<u64>>,
    ioc_time_ms: AtomicU64,
    next_oid: AtomicU64,
    dex: MockDexSweep,
    order_snapshots: AtomicUsize,
    missing_order: AtomicUsize,
    status_reads: AtomicUsize,
    history_reads: AtomicUsize,
    native_twap: Mutex<native_twap::MockPlans>,
    twap_reads: Mutex<Option<Vec<Value>>>,
    current_qty: std::sync::Mutex<Option<&'static str>>,
    report_flat: tokio::sync::Notify,
    spread: AtomicU64,
    entry_price: Mutex<&'static str>,
    claimed_fill: tokio::sync::watch::Sender<Value>,
}

impl MockLiveState {
    // Keep the WS startPosition, but expose the post-fill quantity to REST
    // before sending the order ACK or either private event.
    fn apply_limit_fill(&self) -> &'static str {
        let after = self.native_twap.lock().unwrap().position_after_limit.take();
        let mut qty = self.current_qty.lock().unwrap();
        match after {
            Some(next) => qty.replace(next),
            None => *qty,
        }
        .unwrap_or("0.0")
    }

    fn spot(total: &str) -> Value {
        json!({"balances":[{"coin":"USDC","total":total,"hold":"0","entryNtl":"0"}]})
    }

    fn clearinghouse(&self, qty: Option<&str>) -> Value {
        json!({
            "assetPositions": match qty {
                None | Some("0") => json!([]),
                Some(qty) => json!([{"type":"oneWay", "position":{
                    "coin":"BTC", "szi":qty, "entryPx":*self.entry_price.lock().unwrap(),
                    "positionValue": match qty.trim_start_matches('-') {
                        "0.001" => "50",
                        "0.0015" => "75",
                        "0.004" => "200",
                        "0.006" => "300",
                        "0.008" => "400",
                        "0.010" => "500",
                        "0.01165" => "582.5",
                        _ => "100",
                    },
                    "unrealizedPnl":"0", "returnOnEquity":"0", "marginUsed":"20",
                    "leverage":{"type":"cross","value":5},
                    "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
                }}]),
            },
            "crossMaintenanceMarginUsed": "0.0",
            "crossMarginSummary": {
                "accountValue": "100000.0",
                "totalMarginUsed": "0.0",
                "totalNtlPos": "0.0",
                "totalRawUsd": "100000.0"
            },
            "marginSummary": {
                "accountValue": "100000.0",
                "totalMarginUsed": "0.0",
                "totalNtlPos": "0.0",
                "totalRawUsd": "100000.0"
            },
            "time": self.clearinghouse_time_ms.lock().unwrap().unwrap_or_else(|| {
                if self.fill_both_legs.load(Ordering::Acquire) {
                    nautilus_core::time::get_atomic_clock_realtime().get_time_ms()
                } else {
                    1_700_000_000_000u64
                }
            }),
            "withdrawable": "100000.0"
        })
    }

    fn rest_book(time_ms: u64) -> Value {
        json!({
            "coin": "BTC",
            "time": time_ms,
            "levels": [
                [{"px": "49999.0", "sz": "5.00000", "n": 1}],
                [{"px": "50000.0", "sz": "5.00000", "n": 1}]
            ]
        })
    }

    fn btc_tick(&self, ask: u64, send_bbo: bool) {
        let frame = (
            ask,
            nautilus_core::time::get_atomic_clock_realtime().get_time_ms(),
        );
        if send_bbo {
            self.btc_quote.send_replace(frame);
        }
        self.btc_book.send_replace(frame);
    }
}

fn builder_image(state: &MockLiveState, dex: &str) -> Value {
    if dex == "d0" && state.dex.external_position.load(Ordering::Acquire) {
        json!({"assetPositions":[{"type":"oneWay","position":{
            "coin":"d0:ETH","szi":"-1","entryPx":"100","positionValue":"100","marginUsed":"10",
            "unrealizedPnl":"0","returnOnEquity":"0","leverage":{"type":"cross","value":10},
            "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
        }}]})
    } else {
        json!({"assetPositions":[]})
    }
}

async fn spawn_minimal_mock_http(
    btc_position: Option<&'static str>,
    partial_order: bool,
    state: Arc<MockLiveState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&buf[..pos]);
                        for line in headers.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let end = header_end.unwrap_or(0);
                let body_bytes = &buf[end..buf.len().min(end + content_len)];
                let req_json: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
                let req_type = req_json.get("type").and_then(Value::as_str).unwrap_or("");
                let stall = {
                    let mut plans = state.native_twap.lock().unwrap();
                    if req_type == "allPerpMetas" {
                        plans.metas += 1;
                    }
                    if plans.startup_stall == Some(req_type) {
                        plans.startup_entered.notify_one();
                        true
                    } else {
                        false
                    }
                };
                if stall {
                    let _ = stream.read(&mut tmp).await;
                    return;
                }
                state.dex.requests.lock().unwrap().push((
                    req_type.to_owned(),
                    req_json["dex"].as_str().unwrap_or_default().to_owned(),
                ));
                if req_type == "clearinghouseState" {
                    let pause = state.dex.scoped_pause.lock().unwrap().take();
                    if let Some((started, release)) = pause {
                        started.send(()).unwrap();
                        let _ = release.await;
                    }
                }
                if state.dex.stall_builder.load(Ordering::Acquire)
                    && req_json["dex"] == "d1"
                    && req_type == "frontendOpenOrders"
                {
                    let _ = stream.read(&mut tmp).await;
                    return;
                }
                match req_type {
                    "l2Book" => {
                        state.book_reads.fetch_add(1, Ordering::Relaxed);
                    }
                    "frontendOpenOrders" | "openOrders" => {
                        state.order_snapshots.fetch_add(1, Ordering::Relaxed);
                    }
                    "historicalOrders" | "userFills" | "userFillsByTime" => {
                        state.history_reads.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                }
                let resp_json = if req_json.get("action").is_some() {
                    json!({ "status": "ok", "response": { "type": "default" } })
                } else {
                    match req_type {
                        "allPerpMetas" if state.dex.listing.load(Ordering::Acquire) => {
                            let mut rows = vec![
                                json!({"universe":[{"name":"BTC","szDecimals":5,"maxLeverage":50,"onlyIsolated":false}]}),
                            ];
                            rows.resize(299, json!({"universe":[]}));
                            rows.push(json!({"universe":[{"name":"d298:ETH","szDecimals":4,"maxLeverage":10,"onlyIsolated":false}]}));
                            Value::Array(rows)
                        }
                        "allPerpMetas" if state.dex.named_market.load(Ordering::Acquire) => json!([
                            {"universe":[{"name":"BTC","szDecimals":5,"maxLeverage":50,"onlyIsolated":false}]},
                            {"universe":[{"name":"d0:ETH","szDecimals":4,"maxLeverage":10,"onlyIsolated":false}]}
                        ]),
                        "allPerpMetas" => json!([{
                            "universe": [{
                                "name": "BTC",
                                "szDecimals": 5,
                                "maxLeverage": 50,
                                "onlyIsolated": false
                            }]
                        }]),
                        "meta" => json!({
                            "universe": [{
                                "name": "BTC",
                                "szDecimals": 5,
                                "maxLeverage": 50,
                                "onlyIsolated": false
                            }]
                        }),
                        "metaAndAssetCtxs" => json!([
                            {
                                "universe": [{
                                    "name": "BTC",
                                    "szDecimals": 5,
                                    "maxLeverage": 50,
                                    "onlyIsolated": false
                                }]
                            },
                            [{
                                "funding": "0.0001",
                                "openInterest": "1000.0",
                                "prevDayPx": "50000.0",
                                "dayNtlVlm": "10000000.0",
                                "premium": "0.0001",
                                "oraclePx": "50000.0",
                                "markPx": "50000.0",
                                "midPx": "50000.0",
                                "impactPxs": ["49999.0", "50000.0"]
                            }]
                        ]),
                        "spotMeta" => json!({
                            "tokens": [
                                {
                                    "name": "USDC",
                                    "szDecimals": 8,
                                    "weiDecimals": 8,
                                    "index": 0,
                                    "tokenId": "0x00000000000000000000000000000000",
                                    "isCanonical": true
                                }
                            ],
                            "universe": []
                        }),
                        "spotMetaAndAssetCtxs" => json!([{ "universe": [], "tokens": [] }, []]),
                        "perpDexs" => Value::Array(
                            std::iter::once(Value::Null)
                                .chain(
                                    (0..state.dex.builders.load(Ordering::Acquire))
                                        .map(|i| json!({"name":format!("d{i}")})),
                                )
                                .collect(),
                        ),
                        "clearinghouseState"
                            if req_json["dex"].as_str().is_some_and(|d| !d.is_empty()) =>
                        {
                            builder_image(&state, req_json["dex"].as_str().unwrap())
                        }
                        "clearinghouseState" => {
                            let round = state.dex.rounds.load(Ordering::Acquire);
                            let qty = if round > 0
                                && round == state.dex.residual_round.load(Ordering::Acquire)
                            {
                                Some("0.001")
                            } else if state.dex.builders.load(Ordering::Acquire) > 0
                                && !state.native_twap.lock().unwrap().exits.is_empty()
                            {
                                None
                            } else {
                                *state.current_qty.lock().unwrap()
                            };
                            let mut state_image = state.clearinghouse(qty);
                            let tick = state.mark_cents.load(Ordering::Acquire);
                            if tick > 0
                                && let Some(position) = state_image["assetPositions"].get_mut(0)
                            {
                                position["position"]["unrealizedPnl"] =
                                    json!(format!("0.{tick:02}"));
                            }
                            if let Some(index) = state.native_twap.lock().unwrap().mark_jump
                                && let Some(position) = state_image["assetPositions"].get_mut(0)
                            {
                                position["position"]["unrealizedPnl"] =
                                    json!(if index > 1 { "-0.000960" } else { "-0.001920" });
                            }
                            state_image
                        }
                        "activeAssetData" => json!({
                            "user": "0x0000000000000000000000000000000000000001",
                            "coin": "BTC",
                            "leverage": { "type": "cross", "value": 5 },
                            "maxTradeSzs": ["10.0", "10.0"],
                            "availableToTrade": ["100000.0", "100000.0"],
                            "markPx": "50000.0"
                        }),
                        "l2Book" => state
                            .rest_book_override
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or_else(|| {
                                MockLiveState::rest_book(
                                    nautilus_core::time::get_atomic_clock_realtime().get_time_ms(),
                                )
                            }),
                        "spotClearinghouseState" if state.unified.load(Ordering::Acquire) => {
                            state.spot_reads.fetch_add(1, Ordering::Relaxed);
                            let mut plans = state.native_twap.lock().unwrap();
                            if let Some(index) = plans.mark_jump.as_mut() {
                                *index += 1;
                                MockLiveState::spot(if *index <= 2 {
                                    "684.809949"
                                } else if plans.transfer {
                                    "684.810910"
                                } else {
                                    "684.810909"
                                })
                            } else {
                                MockLiveState::spot(&format!(
                                    "100000.{:02}",
                                    state.mark_cents.load(Ordering::Acquire)
                                ))
                            }
                        }
                        "spotClearinghouseState" => json!({ "balances": [] }),
                        "userAbstraction" => {
                            // AccountSnapshot has collected both orders and positions by now.
                            let pause = {
                                let mut plans = state.native_twap.lock().unwrap();
                                plans.account_reads += 1;
                                plans.snapshot_slices = plans.after_snapshot.take();
                                plans.pause.take()
                            };
                            if let Some((ready, resume)) = pause {
                                ready.send(()).unwrap();
                                resume.await.unwrap();
                            }
                            json!(if state.unified.load(Ordering::Acquire) {
                                "unifiedAccount"
                            } else {
                                "disabled"
                            })
                        }
                        // Only the closing fill survives in a bounded history window.
                        "historicalOrders" if btc_position.is_some() => json!([{
                            "order":{"coin":"BTC","side":"A","limitPx":"50000","sz":"0.001",
                                "oid":42,"timestamp":1700000000000u64,"origSz":"0.002","tif":"Gtc"},
                            "status":"canceled","statusTimestamp":1700000001000u64
                        }]),
                        "userFills" if btc_position.is_some() => json!([{
                            "coin":"BTC","side":"A","px":"50000","sz":"0.001","oid":42,"tid":123,
                            "time":state.native_twap.lock().unwrap().rest_fill_time_ms.unwrap_or(1700000001000u64),
                            "startPosition":state.native_twap.lock().unwrap().rest_fill_start_position.unwrap_or("0.001"),"dir":"Close Long",
                            "closedPnl":"0","hash":"0xabc","crossed":true,"fee":"0.01","feeToken":"USDC"
                        }]),
                        "orderStatus" => {
                            assert_eq!(req_json["oid"], 43);
                            state.status_reads.fetch_add(1, Ordering::Relaxed);
                            if state.missing_order.load(Ordering::Acquire) == 2 {
                                json!({"status":"order","order":{
                                    "order":{"coin":"BTC","side":"B","limitPx":"49000","sz":"0.001",
                                        "oid":43,"timestamp":1700000002000u64,"origSz":"0.002","tif":"Gtc","orderType":"Limit"},
                                    "status":"canceled","statusTimestamp":1700000003000u64
                                }})
                            } else {
                                json!({"status":"unknownOid"})
                            }
                        }
                        "frontendOpenOrders"
                            if state.missing_order.load(Ordering::Acquire) != 0 =>
                        {
                            json!([])
                        }
                        "frontendOpenOrders" if partial_order || btc_position == Some("0.002") => {
                            json!([{
                                "coin":"BTC","side":"B","limitPx":"49000","sz":"0.001",
                                "origSz": if partial_order { "0.002" } else { "0.001" },
                                "timestamp":1700000002000u64,"oid":43,"orderType":"Limit","tif":"Gtc"
                            }])
                        }
                        "frontendOpenOrders"
                            if state.dex.listing.load(Ordering::Acquire)
                                && req_json["dex"] != "d298" =>
                        {
                            json!([])
                        }
                        "frontendOpenOrders" | "openOrders" => {
                            json!(state.native_twap.lock().unwrap().orders)
                        }
                        "userTwapSliceFills" => {
                            state.native_twap.lock().unwrap().slice_reads += 1;
                            let pause = state.native_twap.lock().unwrap().slice_pause.take();
                            if let Some((entered, resume)) = pause {
                                entered.send(()).unwrap();
                                let _ = resume.await;
                            }
                            let mut plans = state.native_twap.lock().unwrap();
                            let rows = plans
                                .snapshot_slices
                                .take()
                                .unwrap_or_else(|| plans.slices.clone());
                            Value::Array(rows)
                        }
                        "userFillsByTime" => {
                            let mut plans = state.native_twap.lock().unwrap();
                            plans.fill_requests.push(req_json.clone());
                            let start = req_json["startTime"].as_u64().unwrap();
                            let end = req_json["endTime"].as_u64().unwrap_or(u64::MAX);
                            Value::Array(
                                plans
                                    .historical_fills
                                    .iter()
                                    .filter(|f| {
                                        (start..=end).contains(&f["time"].as_u64().unwrap())
                                    })
                                    .take(2000)
                                    .cloned()
                                    .collect(),
                            )
                        }
                        "userFills" | "historicalOrders" | "userFunding" => {
                            json!([])
                        }
                        "twapHistory" => {
                            let rows = native_twap::history(&state, &req_json["user"]);
                            let barrier = {
                                let mut plans = state.native_twap.lock().unwrap();
                                plans.history_reads += 1;
                                plans.history_barrier.take()
                            };
                            if let Some((entered, resume)) = barrier {
                                entered.notify_one();
                                resume.notified().await;
                            }
                            rows
                        }
                        _ => json!({}),
                    }
                };
                if matches!(req_type, "twapHistory" | "userTwapSliceFills")
                    && let Some(reads) = state.twap_reads.lock().unwrap().as_mut()
                {
                    reads.push(json!([req_type, resp_json]));
                }
                let body = serde_json::to_vec(&resp_json).unwrap();
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&body).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (addr, handle)
}

async fn spawn_minimal_mock_ws(
    state: Arc<MockLiveState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let hang_ws = {
                    let plans = state.native_twap.lock().unwrap();
                    if plans.startup_stall == Some("ws") {
                        plans.startup_entered.notify_one();
                        true
                    } else {
                        false
                    }
                };
                if hang_ws {
                    let mut stream = stream;
                    let mut buf = [0; 1024];
                    while matches!(stream.read(&mut buf).await,Ok(n) if n>0) {}
                    return;
                }
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                let mut settlement = state.settlement.subscribe();
                let mut claimed_fill = state.claimed_fill.subscribe();
                let mut quotes = state.btc_quote.subscribe();
                let mut books = state.btc_book.subscribe();
                let level = |px: u64| json!({"px":px.to_string(),"sz":"0.50000","n":1});
                let mut marks = state.btc_mark.subscribe();
                let mut btc_streams = std::collections::HashSet::<String>::new();
                let mut resting_order = None;
                let mut account_user = None;
                let mut mirror_user = None;
                loop {
                    let msg = tokio::select! {
                        msg = ws.next() => match msg {
                            Some(Ok(msg)) => msg,
                            _ => break,
                        },
                        Ok(()) = quotes.changed(), if btc_streams.contains("bbo") => {
                            let (ask, time) = *quotes.borrow_and_update();
                            let bbo = json!({"channel":"bbo","data":{
                                "coin":"BTC","time":time,"bbo":[level(ask - state.spread.load(Ordering::Acquire)),level(ask)]
                            }});
                            ws.send(Message::Text(bbo.to_string().into())).await.unwrap();
                            continue;
                        }
                        Ok(()) = books.changed(), if btc_streams.contains("l2Book") || btc_streams.contains("l2") => {
                            let (ask, time) = *books.borrow_and_update();
                            let book = if ask == 0 {
                                // An out-of-order incremental update invalidates the compact book.
                                json!({"channel":"l2","data":{"u":{"c":"BTC","t":time,"r":[[],[]],"l":[[],[]]}}})
                            } else {
                                let bid = if ask == 50_033 { 50_012 } else { ask - state.spread.load(Ordering::Acquire) };
                                let snapshot = json!({"coin":"BTC","time":time,"levels":[
                                    [level(bid),level(bid - 1)],[level(ask),level(ask + 1)]
                                ]});
                                if btc_streams.contains("l2") {
                                    json!({"channel":"l2","data":{"s":snapshot}})
                                } else {
                                    json!({"channel":"l2Book","data":snapshot})
                                }
                            };
                            ws.send(Message::Text(book.to_string().into())).await.unwrap();
                            continue;
                        }
                        Ok(()) = marks.changed(), if btc_streams.contains("activeAssetCtx") => {
                            let px = marks.borrow_and_update().to_string();
                            let frame = json!({"channel":"activeAssetCtx","data":{
                                "coin":"BTC","ctx":{
                                    "dayNtlVlm":"500000","prevDayPx":"50000","markPx":px,
                                    "midPx":px,"funding":"0","openInterest":"1000","oraclePx":px
                                }
                            }});
                            ws.send(Message::Text(frame.to_string().into())).await.unwrap();
                            continue;
                        }
                        Ok(()) = claimed_fill.changed(), if account_user.is_some() => {
                            let fill = claimed_fill.borrow_and_update().clone();
                            let parent = state.native_twap.lock().unwrap().slices.iter()
                                .find(|s| s["fill"] == fill).map(|s| s["twapId"].clone());
                            let data = if fill.is_array() {
                                json!({"twapSliceFills":fill})
                            } else if let Some(id) = parent {
                                let mut fill = fill;
                                fill["twapId"] = Value::Null;
                                json!({"twapSliceFills":[{"twapId":id,"fill":fill}]})
                            } else {
                                json!({"fills":[fill]})
                            };
                            let frame = json!({"channel":"user","data":data});
                            ws.send(Message::Text(frame.to_string().into())).await.unwrap();
                            continue;
                        }
                        Ok(()) = settlement.changed(), if account_user.is_some() => {
                            let update = settlement.borrow_and_update().clone();
                            let frames = match update {
                                Value::Array(frames) => frames,
                                _ => vec![json!({
                                    "channel":"clearinghouseState",
                                    "data":{"user":account_user,"dex":"","clearinghouseState":update}
                                })],
                            };
                            for frame in frames {
                                ws.send(Message::Text(frame.to_string().into())).await.unwrap();
                            }
                            continue;
                        }
                        () = state.report_flat.notified(), if account_user.is_some() => {
                            let frame = json!({
                                "channel":"clearinghouseState",
                                "data":{"user":account_user, "dex":"", "clearinghouseState":{
                                    "assetPositions":[], "withdrawable":"100000",
                                    "crossMarginSummary":{"accountValue":"100000","totalRawUsd":"100000",
                                        "totalNtlPos":"0","totalMarginUsed":"0"}
                                }}
                            });
                            ws.send(Message::Text(frame.to_string().into())).await.unwrap();
                            continue;
                        }
                    };
                    let Message::Text(text) = msg else {
                        if let Message::Ping(p) = msg {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        continue;
                    };
                    let Ok(val) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    match val.get("method").and_then(Value::as_str).unwrap_or("") {
                        "ping" => {
                            if let Some(user) = &mirror_user {
                                if state.dex.fault.load(Ordering::Acquire) == 5 {
                                    ws.send(Message::text(json!({"channel":"userTwapHistory","data":{"user":user,"history":[]}}).to_string())).await.unwrap();
                                }
                                let builders = state.dex.builders.load(Ordering::Acquire);
                                if builders > 0 {
                                    state.dex.messages.fetch_add(1, Ordering::Relaxed);
                                    state.dex.rounds.fetch_add(1, Ordering::SeqCst);
                                    state.dex.round_started.notify_one();
                                    match state.dex.fault.load(Ordering::Acquire) {
                                        1 => {
                                            let _ = ws.close(None).await;
                                            break;
                                        }
                                        2 => {
                                            let _ = ws
                                                .send(Message::text(
                                                    json!({"channel":"error","data":"injected"})
                                                        .to_string(),
                                                ))
                                                .await;
                                            continue;
                                        }
                                        3 => {
                                            let _ = ws.send(Message::text("malformed")).await;
                                            continue;
                                        }
                                        4 => {
                                            for _ in 0..=4096 {
                                                ws.feed(Message::text(
                                                    r#"{"channel":"subscriptionResponse"}"#,
                                                ))
                                                .await
                                                .unwrap();
                                            }
                                            ws.flush().await.unwrap();
                                            continue;
                                        }
                                        _ => {}
                                    }
                                    let mut rows = vec![json!(["",{"assetPositions":[]}])];
                                    rows.extend((0..builders).map(|i| {
                                        let dex = format!("d{i}");
                                        json!([dex, builder_image(&state, &dex)])
                                    }));
                                    let frame = json!({"channel":"allDexsClearinghouseState","data":{"user":user,"clearinghouseStates":rows}});
                                    if ws.send(Message::text(frame.to_string())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            let _ = ws
                                .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                                .await;
                        }
                        "subscribe" | "unsubscribe" => {
                            let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                            let sub_type = sub.get("type").and_then(Value::as_str).unwrap_or("");
                            let builders = state.dex.builders.load(Ordering::Acquire);
                            if builders > 0
                                && matches!(
                                    sub_type,
                                    "openOrders"
                                        | "allDexsClearinghouseState"
                                        | "userTwapHistory"
                                        | "userTwapSliceFills"
                                )
                            {
                                state.dex.messages.fetch_add(1, Ordering::Relaxed);
                            }
                            if sub_type == "spotState" {
                                let pause = state.native_twap.lock().unwrap().private_ack.take();
                                if let Some((entered, release)) = pause {
                                    let fill = state.native_twap.lock().unwrap().slices.clone();
                                    entered.notify_one();
                                    ws.send(Message::text(
                                        json!({"channel":"user","data":{"twapSliceFills":fill}})
                                            .to_string(),
                                    ))
                                    .await
                                    .unwrap();
                                    release.notified().await;
                                }
                            }
                            let ack = json!({
                                "channel": "subscriptionResponse",
                                "data": { "method": val["method"], "subscription": sub }
                            });
                            let _ = ws.send(Message::Text(ack.to_string().into())).await;
                            if val["method"] == "unsubscribe" {
                                if sub["coin"] == "BTC" || sub["c"] == "BTC" {
                                    btc_streams.remove(sub_type);
                                }
                                continue;
                            }
                            if sub["coin"] == "BTC" || sub["c"] == "BTC" {
                                btc_streams.insert(sub_type.to_owned());
                                if sub_type == "l2" {
                                    state.btc_l2_subscriptions.fetch_add(1, Ordering::SeqCst);
                                    state.resubscribed.notify_one();
                                }
                            }
                            if sub_type == "clearinghouseState" {
                                account_user = sub.get("user").cloned();
                            }
                            if state.dex.twap_stream.load(Ordering::Acquire)
                                && matches!(sub_type, "userTwapHistory" | "userTwapSliceFills")
                            {
                                let frame = json!({"channel":sub_type,"data":{"user":sub["user"],"isSnapshot":true,"history":[],"twapSliceFills":[]}});
                                ws.send(Message::text(frame.to_string())).await.unwrap();
                            }
                            if builders > 0 && sub_type == "openOrders" {
                                state
                                    .dex
                                    .subscribed
                                    .lock()
                                    .unwrap()
                                    .push(sub["dex"].as_str().unwrap().into());
                                if state.dex.stall_builder.load(Ordering::Acquire)
                                    && sub["dex"] == "d1"
                                {
                                    continue; // Subscription ACK alone cannot establish emptiness.
                                }
                                let snap = json!({"channel":"openOrders","data":{
                                    "user":sub["user"],"dex":sub["dex"],"orders":if sub["dex"]=="d298" && state.dex.listing.load(Ordering::Acquire) { json!(state.native_twap.lock().unwrap().orders) } else {json!([])} }});
                                if let Err(error) = ws.send(Message::text(snap.to_string())).await {
                                    // Cancellation deliberately drops the sweep socket.
                                    assert!(
                                        state.dex.stall_builder.load(Ordering::Acquire),
                                        "{error}"
                                    );
                                    break;
                                }
                            }
                            if sub_type == "allDexsClearinghouseState" {
                                state.dex.connections.fetch_add(1, Ordering::Relaxed);
                                mirror_user = Some(sub["user"].clone());
                                let user = sub
                                    .get("user")
                                    .and_then(Value::as_str)
                                    .unwrap_or("0x0000000000000000000000000000000000000001");
                                let snap = json!({
                                    "channel": "allDexsClearinghouseState",
                                    "data": {
                                        "user": user,
                                        "clearinghouseStates": [["", {
                                            "assetPositions": [],
                                            "crossMaintenanceMarginUsed": "0.0",
                                            "crossMarginSummary": {
                                                "accountValue": "100000.0",
                                                "totalMarginUsed": "0.0",
                                                "totalNtlPos": "0.0",
                                                "totalRawUsd": "100000.0"
                                            },
                                            "marginSummary": {
                                                "accountValue": "100000.0",
                                                "totalMarginUsed": "0.0",
                                                "totalNtlPos": "0.0",
                                                "totalRawUsd": "100000.0"
                                            },
                                            "time": 1_700_000_000_000u64,
                                            "withdrawable": "100000.0"
                                        }]]
                                    }
                                });
                                let _ = ws.send(Message::Text(snap.to_string().into())).await;
                            }
                        }
                        "post" => {
                            let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                            let action = val
                                .pointer("/request/payload/action")
                                .cloned()
                                .unwrap_or(Value::Null);
                            let action_type =
                                action.get("type").and_then(Value::as_str).unwrap_or("");
                            if matches!(action_type, "cancel" | "cancelByCloid") {
                                state.native_twap.lock().unwrap().ordinary_cancels += 1;
                            }
                            let mut updates = Vec::new();
                            let mut ws_pushes = Vec::new();
                            let response_payload = match action_type {
                                "twapOrder" => {
                                    let (twap_id, pause) = {
                                        let mut plans = state.native_twap.lock().unwrap();
                                        let now = nautilus_core::time::get_atomic_clock_realtime()
                                            .get_time_ms();
                                        plans.start = Some(now);
                                        let twap_id = 42 + plans.submits as u64;
                                        plans.starts.insert(twap_id, now);
                                        plans.submits += 1;
                                        if !plans.ack {
                                            continue;
                                        }
                                        (twap_id, plans.ack_pause.take())
                                    };
                                    if let Some((entered, resume)) = pause
                                        && entered.send(()).is_ok()
                                    {
                                        // A cancelled test drops its sender and releases the ACK.
                                        let _ = resume.await;
                                    }
                                    json!({"type":"twapOrder","data":{"status":{"running":{"twapId":twap_id}}}})
                                }
                                "twapCancel" => {
                                    let frame =
                                        state.native_twap.lock().unwrap().cancel_frame.take();
                                    if let Some((frames, received)) = frame {
                                        for frame in frames {
                                            ws.send(Message::Text(frame.to_string().into()))
                                                .await
                                                .unwrap();
                                        }
                                        // Prove delivery before replying, even if the terminal
                                        // notification has been consumed before the ACK.
                                        received.notified().await;
                                    }
                                    let mut plans = state.native_twap.lock().unwrap();
                                    plans.cancels += 1;
                                    if let Some(pause) = plans.post_cancel_pause.take() {
                                        plans.slice_pause = Some(pause);
                                    }
                                    if let Some(rows) = plans.rows_after_cancel.take() {
                                        plans.rows = Some(rows);
                                    } else if plans.terminate_on_cancel {
                                        plans.rows = Some(vec![(42, "terminated")]);
                                    }
                                    json!({"type":"twapCancel", "data":{"status":"success"}})
                                }
                                "cancel" if state.dex.builders.load(Ordering::Acquire) != 0 => {
                                    state.dex.canceled.lock().unwrap().push(action.clone());
                                    state.native_twap.lock().unwrap().orders.clear();
                                    json!({"type":"cancel","data":{"statuses":["success"]}})
                                }
                                "modify" if state.fill_both_legs.load(Ordering::Acquire) => {
                                    let (first, reply, last) = amend_overfill::replace(
                                        &state,
                                        &action,
                                        resting_order.take().unwrap(),
                                        &mut updates,
                                    );
                                    ws.send(Message::Text(first.to_string().into()))
                                        .await
                                        .unwrap();
                                    ws_pushes.push(last);
                                    reply
                                }
                                "modify" | "cancel" | "cancelByCloid"
                                    if state.charge_taker.load(Ordering::Acquire) =>
                                {
                                    settlement_parity::order_action(
                                        &state,
                                        &action,
                                        &mut resting_order,
                                        &mut updates,
                                    )
                                }
                                "order" => {
                                    let orders = action
                                        .get("orders")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    let mut statuses = Vec::with_capacity(orders.len());
                                    for o in &orders {
                                        let oid = state.next_oid.fetch_add(1, Ordering::Relaxed);
                                        let cloid = o
                                            .get("c")
                                            .and_then(Value::as_str)
                                            .map(ToOwned::to_owned);
                                        let side_str = if o
                                            .get("b")
                                            .and_then(Value::as_bool)
                                            .unwrap_or(true)
                                        {
                                            "B"
                                        } else {
                                            "A"
                                        };
                                        let limit_px = o
                                            .get("p")
                                            .and_then(Value::as_str)
                                            .unwrap_or("50000.0")
                                            .to_owned();
                                        let sz = o
                                            .get("s")
                                            .and_then(Value::as_str)
                                            .unwrap_or("0.01")
                                            .to_owned();
                                        let is_ioc =
                                            o.pointer("/t/limit/tif").and_then(Value::as_str)
                                                == Some("Ioc");
                                        let fill_limit = {
                                            let mut p = state.native_twap.lock().unwrap();
                                            if o["r"].as_bool() == Some(true) && is_ioc {
                                                p.exits.push(Decimal::from_str_exact(&sz).unwrap());
                                                state.exit_seen.notify_one();
                                            }
                                            !is_ioc && std::mem::take(&mut p.fill_next_limit)
                                        };
                                        if is_ioc || fill_limit {
                                            let fill_ms = state.ioc_time_ms.load(Ordering::Acquire);
                                            // Match the account snapshot's entry price for close recovery.
                                            let fill_px =
                                                if state.native_twap.lock().unwrap().echo_orders {
                                                    "50000"
                                                } else {
                                                    &limit_px
                                                };
                                            let mut filled = json!({
                                                "totalSz": sz,
                                                "avgPx": fill_px,
                                                "oid": oid,
                                            });
                                            if let Some(ref c) = cloid {
                                                filled["cloid"] = json!(c);
                                            }
                                            statuses.push(json!({ "filled": filled }));
                                            let mut order_obj = json!({
                                                "coin": "BTC",
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": "0.0",
                                                "oid": oid,
                                                "timestamp": fill_ms,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": order_obj,
                                                "status": "filled",
                                                "statusTimestamp": fill_ms,
                                            }));
                                            let fee = if state.charge_taker.load(Ordering::Acquire)
                                            {
                                                (limit_px.parse::<Decimal>().unwrap()
                                                    * sz.parse::<Decimal>().unwrap()
                                                    * Decimal::new(5, 4))
                                                .normalize()
                                                .to_string()
                                            } else {
                                                "0.0".into()
                                            };
                                            let start_position = if fill_limit {
                                                state.apply_limit_fill()
                                            } else {
                                                "0.0"
                                            };
                                            let mut fill_obj = json!({
                                                "coin": "BTC",
                                                "px": fill_px,
                                                "sz": sz,
                                                "side": side_str,
                                                "time": fill_ms,
                                                "startPosition": start_position,
                                                "dir": "Open Long",
                                                "closedPnl": "0.0",
                                                "hash": "0x01",
                                                "oid": oid,
                                                "crossed": true,
                                            "fee":fee,
                                                "tid": oid,
                                                "feeToken": "USDC",
                                            });
                                            if let Some(ref c) = cloid {
                                                fill_obj["cloid"] = json!(c);
                                            }
                                            ws_pushes.push(json!({
                                                "channel": "userEvents",
                                                "data": { "fills": [fill_obj] }
                                            }));
                                            continue;
                                        }
                                        let mut resting = json!({ "oid": oid });
                                        if let Some(ref c) = cloid {
                                            resting["cloid"] = json!(c);
                                        }
                                        statuses.push(json!({ "resting": resting }));
                                        let mut order_obj = json!({
                                            "coin": "BTC",
                                            "side": side_str,
                                            "limitPx": limit_px,
                                            "sz": sz,
                                            "oid": oid,
                                            "timestamp": 1_700_000_000_000u64,
                                            "origSz": sz,
                                        });
                                        if let Some(ref c) = cloid {
                                            order_obj["cloid"] = json!(c);
                                        }
                                        if state.charge_taker.load(Ordering::Acquire) {
                                            resting_order = Some(order_obj.clone());
                                        }
                                        {
                                            let mut plans = state.native_twap.lock().unwrap();
                                            if plans.echo_orders {
                                                let mut report = order_obj.clone();
                                                report["reduceOnly"] = o["r"].clone();
                                                report["tif"] = json!("Gtc");
                                                report["orderType"] = json!("Limit");
                                                plans.orders.push(report);
                                            }
                                        }
                                        updates.push(json!({
                                            "order": order_obj,
                                            "status": "open",
                                            "statusTimestamp": 1_700_000_000_000u64,
                                        }));
                                    }
                                    json!({
                                        "type": "order",
                                        "data": { "statuses": statuses }
                                    })
                                }
                                _ => json!({ "type": "default" }),
                            };
                            let post_reply = json!({
                                "channel": "post",
                                "data": {
                                    "id": req_id,
                                    "response": {
                                        "type": "action",
                                        "payload": {
                                            "status": "ok",
                                            "response": response_payload
                                        }
                                    }
                                }
                            });
                            let _ = ws.send(Message::Text(post_reply.to_string().into())).await;
                            if !updates.is_empty() {
                                let upd = json!({
                                    "channel": "orderUpdates",
                                    "data": updates
                                });
                                let _ = ws.send(Message::Text(upd.to_string().into())).await;
                            }
                            for push in ws_pushes {
                                let _ = ws.send(Message::Text(push.to_string().into())).await;
                            }
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    (addr, handle)
}

fn invalid_trade_suite() -> Vec<(&'static str, StrategyTrade, &'static str)> {
    vec![
        (
            "zero_qty",
            StrategyTrade::Market {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0".into(),
                slippage_bps: None,
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            "invalid_input",
        ),
        (
            "dsl_injection",
            StrategyTrade::Limit {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01; cancel all".into(),
                price: "49000".into(),
                tif: None,
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            "invalid_input",
        ),
        (
            "price_dollar_suffix",
            StrategyTrade::Limit {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                price: "49000$".into(),
                tif: None,
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            "invalid_input",
        ),
        (
            "bad_slippage",
            StrategyTrade::Market {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                slippage_bps: Some(10_001),
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            "invalid_slippage",
        ),
        (
            "empty_batch",
            StrategyTrade::Batch {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                orders: vec![],
                ttl_ms: None,
                client_order_id: None,
            },
            "invalid_input",
        ),
        (
            "empty_amend",
            StrategyTrade::Amend {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                order_id: "VELO-LMT-1".into(),
                price: None,
                amount: None,
                ttl_ms: None,
            },
            "invalid_argument",
        ),
        (
            "bad_cancel_id",
            StrategyTrade::Cancel {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                order_id: "bad id".into(),
            },
            "invalid_argument",
        ),
    ]
}

fn historical_btc() -> InstrumentAny {
    InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
            .raw_symbol(Symbol::from("BTC"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(1)
            .size_precision(5)
            .price_increment(Price::from("0.1"))
            .size_increment(Quantity::from("0.00001"))
            .margin_init(Decimal::ONE)
            .ts_event(0.into())
            .ts_init(0.into())
            .build()
            .unwrap(),
    )
}

fn valid_equivalence_trades() -> Vec<StrategyTrade> {
    vec![
        // 1. High-precision ALO limit order (tests exact Decimal quantization, post_only, TIF)
        StrategyTrade::Limit {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            side: OrderSide::Buy,
            amount: "0.01234999".into(),
            price: "49123.456789".into(),
            tif: Some(StrategyTimeInForce::Alo),
            sl: None,
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        },
        // 2. High-precision Stop-Limit order (tests trigger + limit quantization)
        StrategyTrade::Stop {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            side: OrderSide::Buy,
            amount: Some("0.010009".into()),
            trigger: "51123.4567".into(),
            limit_price: Some("51150.1234".into()),
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        },
        // 3. Batch order with high-precision Limit + Stop legs
        StrategyTrade::Batch {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            orders: vec![
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.011119".into(),
                    price: "48500.5678".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Stop {
                    side: OrderSide::Buy,
                    amount: "0.010009".into(),
                    trigger: "51500.4321".into(),
                    limit_price: Some("51600.9876".into()),
                    reduce_only: false,
                },
            ],
            ttl_ms: None,
            client_order_id: None,
        },
    ]
}

fn signature_from_order(o: &nautilus_model::orders::OrderAny) -> PlanSignature {
    PlanSignature {
        order_type: o.order_type(),
        side: o.order_side(),
        quantity: o.quantity().to_string(),
        price: o.price().map(|p| p.to_string()),
        trigger_price: o.trigger_price().map(|p| p.to_string()),
        tif: o.time_in_force(),
        post_only: o.is_post_only(),
        reduce_only: o.is_reduce_only(),
    }
}

async fn recv_accepted_signatures(
    ctx: &velod::live_host::LiveNodeContext,
    exec_rx: &mut mpsc::Receiver<StrategyExecutionEvent>,
    expected: usize,
) -> Vec<PlanSignature> {
    let mut sigs = Vec::with_capacity(expected);
    timeout(Duration::from_secs(5), async {
        while sigs.len() < expected {
            match exec_rx.recv().await {
                Some(StrategyExecutionEvent::OrderAccepted(ev)) => {
                    let order = ctx
                        .node
                        .cache
                        .borrow()
                        .order(&ev.client_order_id)
                        .expect("accepted order missing from cache")
                        .clone();
                    sigs.push(signature_from_order(&order));
                }
                Some(StrategyExecutionEvent::OrderDenied(ev)) => {
                    panic!("unexpected OrderDenied: {ev:?}");
                }
                Some(StrategyExecutionEvent::OrderRejected(ev)) => {
                    panic!("unexpected OrderRejected: {ev:?}");
                }
                Some(_) => {}
                None => panic!("exec_rx closed while awaiting {expected} accepted orders"),
            }
        }
    })
    .await
    .expect("timed out waiting for OrderAccepted events");
    sigs
}

type MockHost = (
    LiveNodeHost,
    TempDir,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
    Arc<MockLiveState>,
);

async fn mock_live_host(
    btc_position: Option<&'static str>,
    partial_order: bool,
    max_order_notional: Option<Decimal>,
    max_market_exposure: Option<Decimal>,
) -> MockHost {
    mock_host(
        btc_position,
        partial_order,
        max_order_notional,
        max_market_exposure,
        false,
        BookFeedMode::Snapshot,
    )
    .await
}

async fn mock_host(
    btc_position: Option<&'static str>,
    partial_order: bool,
    max_order_notional: Option<Decimal>,
    max_market_exposure: Option<Decimal>,
    paper: bool,
    book_feed: BookFeedMode,
) -> MockHost {
    mock_host_with_options(
        btc_position,
        partial_order,
        max_order_notional,
        max_market_exposure,
        paper,
        book_feed,
        Default::default(),
    )
    .await
}

async fn mock_host_with_options(
    btc_position: Option<&'static str>,
    partial_order: bool,
    max_order_notional: Option<Decimal>,
    max_market_exposure: Option<Decimal>,
    paper: bool,
    book_feed: BookFeedMode,
    options: HyperliquidLiveOptions,
) -> MockHost {
    let state = Arc::new(MockLiveState {
        unified: Default::default(),
        mark_cents: Default::default(),
        spot_reads: Default::default(),
        settlement: tokio::sync::watch::channel(Value::Null).0,
        btc_quote: tokio::sync::watch::channel((50_000, 0)).0,
        btc_book: tokio::sync::watch::channel((50_000, 0)).0,
        btc_l2_subscriptions: AtomicUsize::new(0),
        resubscribed: Default::default(),
        exit_seen: Default::default(),
        btc_mark: tokio::sync::watch::channel(50_000).0,
        book_reads: AtomicUsize::new(0),
        rest_book_override: Mutex::default(),
        charge_taker: std::sync::atomic::AtomicBool::new(false),
        fill_both_legs: std::sync::atomic::AtomicBool::new(false),
        clearinghouse_time_ms: Mutex::default(),
        ioc_time_ms: AtomicU64::new(1_700_000_000_000),
        next_oid: AtomicU64::new(90_000),
        dex: MockDexSweep::default(),
        order_snapshots: AtomicUsize::new(0),
        missing_order: AtomicUsize::new(0),
        status_reads: AtomicUsize::new(0),
        history_reads: AtomicUsize::new(0),
        native_twap: Mutex::default(),
        twap_reads: Mutex::default(),
        current_qty: std::sync::Mutex::new(btc_position),
        report_flat: tokio::sync::Notify::new(),
        spread: AtomicU64::new(1),
        entry_price: Mutex::new("50000"),
        claimed_fill: tokio::sync::watch::channel(Value::Null).0,
    });
    let (http_addr, http_task) =
        spawn_minimal_mock_http(btc_position, partial_order, state.clone()).await;
    let (ws_addr, ws_task) = spawn_minimal_mock_ws(Arc::clone(&state)).await;
    let dir = TempDir::new().unwrap();
    let venue = Venue::from("HYPERLIQUID");

    let options = HyperliquidLiveOptions {
        book_feed,
        normalize_prices: true,
        base_url_http: Some(format!("http://{http_addr}/info")),
        base_url_ws: Some(format!("ws://{ws_addr}/ws")),
        base_url_exchange: Some(format!("http://{http_addr}/exchange")),
        ..options
    };
    if paper {
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-A2A-PAPER"),
            venue,
            Money::new(100_000.0, Currency::USDC()),
            false,
            Some(HyperliquidLiveOptions {
                environment: VenueEnvironment::Paper,
                connect_execution: false,
                ..options
            }),
            max_order_notional,
            max_market_exposure,
        )
        .unwrap();
        return (host, dir, http_task, ws_task, state);
    }
    let host = LiveNodeHost::build_async(LiveNodeHostConfig {
        trader_id: TraderId::from("TRADER-A2A-LIVE"),
        venue,
        venue_env: VenueEnvironment::Testnet,
        account_id: AccountId::from("HYPERLIQUID-001"),
        live_options: HyperliquidLiveOptions {
            environment: VenueEnvironment::Testnet,
            connect_execution: true,
            account_id: Some(AccountId::from("HYPERLIQUID-001")),
            include_builder_attribution: false,
            ws_post_timeout_secs: 5,
            ..options
        },
        credentials: Some(VenueCredentials {
            api_secret: TEST_PRIVATE_KEY.to_owned(),
            api_key: None,
            account_address: None,
            vault_address: None,
        }),
        risk_config_store: Some(velo_storage::RiskConfigStore::new(
            dir.path().join("risk.json"),
        )),
        audit_log: None,
        max_order_notional,
        max_market_exposure,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: false,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
    })
    .await
    .unwrap();
    (host, dir, http_task, ws_task, state)
}

#[test]
fn live_ts_books_survive_manual_unsubscribe() {
    for deltas in [false, true] {
        check_ts_depth(false, deltas, BookFeedMode::Snapshot);
    }
}

#[test]
fn paper_ts_books_and_ioc_follow_bbo_when_depth_stalls() {
    for deltas in [false, true] {
        check_ts_depth(true, deltas, BookFeedMode::Snapshot);
    }
}

#[test]
fn compact_ts_books_clear_on_gap_and_use_the_newest_top_for_admission() {
    for paper in [true, false] {
        for deltas in [false, true] {
            check_ts_depth(paper, deltas, BookFeedMode::Compact);
        }
    }
}

fn check_ts_depth(paper: bool, deltas: bool, feed: BookFeedMode) {
    use nautilus_model::enums::OrderStatus;
    use velo_strategy_step::{Session, StepBatch, StepReply, StepRequest, StrategyMarketSnapshot};
    use velod::bridge::MarketMailbox;

    run_isolated_local_test(move || async move {
        let compact = feed == BookFeedMode::Compact;
        let (host, dir, http, ws, state) = mock_host(None, false, None, None, paper, feed).await;
        // Shutdown still flushes risk.state.json after the hosted future
        // returns. Keep the TempDir alive through stop_and_dispose.
        let path = dir.path().join("depth");
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            timeout(Duration::from_secs(5), async {
                if let Some(gate) = &ctx.venue.recovery_gate {
                    gate.subscribe().wait_for(|s| s.ready).await.unwrap();
                }
            })
            .await?;
            let instrument = ctx.resolve_instrument("BTC").unwrap();
            let id = instrument.id();
            let source = r#"
                function sample(ctx, tag) {
                    const b = ctx.book(undefined, 2), query = ctx.query.book(undefined, 2);
                    ctx.log(JSON.stringify([tag, b.bids.length, b.asks.length,
                        b.bids[0][0], b.asks[0][0], query.asks[0][0], query.asks.length]));
                }
                export default {
                    timer_ms: 1000,
                    on_timer(ctx) { sample(ctx, "timer"); },
                    on_quote(ctx, q) {
                        if (ctx.book().asks[0][0] !== q.ask_price) throw Error("stale ask");
                        sample(ctx, "quote");
                    },
                    DELTA_HANDLER
                };
            "#;
            velo_command::test_project::write_test_strategy_project(
                &path,
                source.replace(
                    "DELTA_HANDLER",
                    if deltas {
                        r#"on_book_deltas(ctx) { sample(ctx, "depth"); }"#
                    } else {
                        ""
                    },
                ),
            )
            .unwrap();
            let ready = velo_ts_runtime::driver::spawn_strategy(
                &velo_command::test_project::bundle(&path).path,
                None,
                128,
            )
            .await
            .unwrap();
            let mut driver = ready.driver;
            let mailbox = MarketMailbox::strict_ordered(
                vec![id],
                Arc::new(AtomicU64::new(1)),
                1,
                Arc::new(AtomicU64::new(1)),
                false,
            );
            let sid = StrategyId::from("VELO-DEPTH-TSB");
            assert_eq!(ready.callbacks.book_deltas, deltas);
            ctx.attach_strategy(VeloStrategyBridge::new(
                sid,
                BridgeSubscriptions {
                    instrument_id: id,
                    extra_instruments: vec![],
                    quotes: ready.callbacks.quote,
                    trades: false,
                    book_deltas: ready.callbacks.book_deltas,
                    bar_types: vec![],
                    mark_funding: false,
                    timer_ms: ready.callbacks.timer_ms,
                    role_gate: None,
                }
                .with_quote_depth(),
                MailboxDriver::new(mailbox.clone()),
                ctx.risk_gate().into_guard(),
                BridgeTelemetry::default(),
            ))
            .unwrap();
            driver
                .send(
                    StepRequest::Start {
                        market: Box::new(StrategyMarketSnapshot {
                            freshness: Some(Duration::from_secs(10)),
                            ..Default::default()
                        }),
                        session: Session::single(id, ready.callbacks),
                        bar_type: None,
                        indicator_bars: Default::default(),
                        bar_type_table: vec![],
                        initial_params: Default::default(),
                    },
                    1,
                    0,
                )
                .unwrap();
            let reply = driver.receive().await.unwrap();
            assert!(matches!(reply, StepReply::StepDone { .. }), "{reply:?}");

            let mut owner = None;
            // Six ordered fixture timestamps, all in the past and within
            // the configured freshness budget even on a zero-latency loopback.
            let mut previous_ms =
                nautilus_core::time::get_atomic_clock_realtime().get_time_ms() - 6;
            // Gate each WS send on receipt of the prior frame. Both arrival
            // orders and a final BBO with no corresponding L2 are intentional.
            for (ask, events) in [
                (50_001, &["depth", "quote"][..]),
                (50_013, &["quote", "depth", "timer"][..]),
                (50_014, &["depth", "quote"][..]),
                (50_023, &["quote"][..]),
            ] {
                if compact && ask == 50_023 {
                    break;
                }
                match ask {
                    50_013 => owner = Some(ctx.subscribe_manual_market(id).unwrap()),
                    50_014 => drop(owner.take()),
                    _ => {}
                }
                // Keep equal timestamps within one BBO/L2 pair only. On a
                // fast loopback two different pairs can otherwise share a
                // millisecond, where the BBO deliberately takes precedence.
                let time = previous_ms + 1;
                previous_ms = time;
                for &event in events {
                    match event {
                        "quote" => {
                            state.btc_quote.send_replace((ask, time));
                        }
                        "depth" => {
                            state.btc_book.send_replace((ask, time));
                        }
                        _ => assert!(!mailbox.push_timer(time)),
                    }
                    let mut batch = StepBatch::default();
                    timeout(Duration::from_secs(4), async {
                        while !mailbox.drain_into_batch(&mut batch) {
                            mailbox.notified().await;
                        }
                    })
                    .await
                    .unwrap_or_else(|_| {
                        panic!("missing {event} for {ask}, paper={paper}, deltas={deltas}")
                    });
                    assert_eq!(batch.quotes.len(), usize::from(event == "quote"));
                    assert_eq!(
                        batch.book_deltas.len(),
                        usize::from(event == "depth" && deltas)
                    );
                    driver
                        .send(StepRequest::StepBatch(Box::new(batch)), 1, 0)
                        .unwrap();
                    let reply = driver.receive().await.unwrap();
                    let StepReply::StepDone { logs, .. } = reply else {
                        panic!("{reply:?}")
                    };
                    if event == "depth" && !deltas {
                        assert!(logs.is_empty(), "{logs:?}");
                        continue;
                    }
                    let n = if event == "quote" && events[0] == "quote" {
                        1
                    } else {
                        2
                    };
                    assert_eq!(
                        logs,
                        [json!([event, n, n, ask - 1, ask, ask, n]).to_string()]
                    );
                }
            }
            if compact {
                let subs = state.btc_l2_subscriptions.load(Ordering::SeqCst);
                state.btc_book.send_replace((0, previous_ms - 1));
                timeout(Duration::from_secs(4), async {
                    while state.btc_l2_subscriptions.load(Ordering::SeqCst) <= subs {
                        state.resubscribed.notified().await;
                    }
                    while mailbox.depth() == 0 {
                        mailbox.notified().await;
                    }
                })
                .await
                .expect("compact invalidation must trigger both a reset and resubscription");
                let mut gap = StepBatch::default();
                assert!(mailbox.drain_into_batch(&mut gap));
                assert_eq!(gap.gaps, [(id, velo_strategy_step::InputGap::BookDeltas)]);
                assert!(gap.book_deltas.is_empty());
                driver
                    .send(StepRequest::StepBatch(Box::new(gap)), 1, 0)
                    .unwrap();
                assert!(matches!(
                    driver.receive().await.unwrap(),
                    StepReply::StepDone { .. }
                ));
                assert_eq!(
                    ctx.query_book_from_cache(&instrument, 2)
                        .unwrap()
                        .asks
                        .len(),
                    1
                );
                assert!(!mailbox.push_timer(previous_ms + 1));
                let mut timer = StepBatch::default();
                assert!(mailbox.drain_into_batch(&mut timer));
                driver
                    .send(StepRequest::StepBatch(Box::new(timer)), 1, 0)
                    .unwrap();
                let StepReply::StepDone { logs, .. } = driver.receive().await.unwrap() else {
                    panic!("timer failed after compact invalidation")
                };
                assert_eq!(
                    logs,
                    [json!(["timer", 1, 1, 50013, 50014, 50014, 1]).to_string()]
                );
            }
            let ioc = |price: &str, amount: &str| StrategyTrade::Limit {
                instrument_id: id,
                side: OrderSide::Buy,
                amount: amount.into(),
                price: price.into(),
                tif: Some(StrategyTimeInForce::Ioc),
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            };
            if paper {
                // Compact recovery may consume the BBO, never the retired second level.
                // For snapshots, a newer BBO must replace the prior 50014 ask.
                let cases: &[(usize, &str)] = if compact {
                    &[(1, "50016")]
                } else {
                    &[(1, "50016"), (2, "50023")]
                };
                for &(count, price) in cases {
                    let order = ioc(price, if compact { "0.60000" } else { "0.01000" });
                    let (changed, _sub) = order_changes();
                    ctx.dispatch_strategy_trade_fire_and_forget(sid, &order, &instrument)
                        .unwrap();
                    timeout(Duration::from_secs(4), async {
                        loop {
                            let done = ctx
                                .node
                                .cache
                                .borrow()
                                .orders(None, Some(&id), None, None, None)
                                .iter()
                                .filter(|o| o.is_closed())
                                .count();
                            if done == count {
                                break;
                            }
                            changed.notified().await;
                        }
                    })
                    .await?;
                    let cache = ctx.node.cache.borrow();
                    let orders = cache.orders(None, Some(&id), None, None, None);
                    let order = orders
                        .iter()
                        .find(|o| o.price().unwrap().as_f64() == price.parse::<f64>().unwrap())
                        .unwrap();
                    if compact {
                        assert_eq!(order.status(), OrderStatus::Canceled);
                        assert_eq!(order.filled_qty().as_f64(), 0.5);
                    } else if count == 1 {
                        assert_eq!(order.status(), OrderStatus::Canceled);
                        assert_eq!(order.filled_qty().as_f64(), 0.0);
                        assert!(
                            cache
                                .positions_open_refs(None, Some(&id), None, None, None)
                                .is_empty()
                        );
                    } else {
                        assert_eq!(order.status(), OrderStatus::Filled);
                        assert_eq!(order.avg_px(), Some(Decimal::from(50_023)));
                    }
                }
            }
            if compact {
                // A recovered, wider L2 outranks the narrow BBO until the next quote.
                let time = previous_ms + 1;
                state.btc_book.send_replace((50_033, time));
                let mut batch = StepBatch::default();
                timeout(Duration::from_secs(4), async {
                    while !mailbox.drain_into_batch(&mut batch) {
                        mailbox.notified().await;
                    }
                })
                .await?;
                driver
                    .send(StepRequest::StepBatch(Box::new(batch)), 1, 0)
                    .unwrap();
                assert!(matches!(
                    driver.receive().await.unwrap(),
                    StepReply::StepDone { .. }
                ));
                assert!(!mailbox.push_timer(time));
                let mut timer = StepBatch::default();
                assert!(mailbox.drain_into_batch(&mut timer));
                driver
                    .send(StepRequest::StepBatch(Box::new(timer)), 1, 0)
                    .unwrap();
                let StepReply::StepDone { logs, .. } = driver.receive().await.unwrap() else {
                    panic!("timer failed after compact recovery")
                };
                assert_eq!(
                    logs,
                    [json!(["timer", 2, 2, 50012, 50033, 50033, 2]).to_string()]
                );
                let book = ctx.query_book_from_cache(&instrument, 2).unwrap();
                let q = ctx.cached_quote(&instrument).unwrap();
                assert_eq!(q.ts_event.as_u64(), time * 1_000_000);
                assert_eq!(q.ask_price.as_decimal(), book.asks[0].price);
                assert_eq!(q.bid_price.as_decimal(), book.bids[0].price);
                assert_eq!(ctx.query_quote(&instrument).await.unwrap(), q);
                ctx.risk_gate()
                    .configure(
                        velo_live_core::risk_supervisor::RiskLimitUpdate {
                            max_spread_bps: Some(2),
                            ..Default::default()
                        },
                        None,
                    )
                    .unwrap();
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(
                        sid,
                        &ioc("50033", "0.01000"),
                        &instrument,
                    )
                    .unwrap_err();
                assert_eq!(err.code, "spread_too_wide");
                // A conflicting BBO at the very same millisecond takes precedence.
                // A subsequent BBO must keep advancing the selected top as well.
                let reads = state.book_reads.load(Ordering::Relaxed);
                for (ask, at) in [(50_034, time), (50_035, time + 1)] {
                    state.btc_quote.send_replace((ask, at));
                    let mut batch = StepBatch::default();
                    timeout(Duration::from_secs(4), async {
                        while !mailbox.drain_into_batch(&mut batch) {
                            mailbox.notified().await;
                        }
                    })
                    .await?;
                    let quote = batch.quotes[0];
                    assert_eq!(ctx.cached_quote(&instrument).unwrap(), quote);
                    assert_eq!(ctx.query_quote(&instrument).await.unwrap(), quote);
                    assert_eq!(state.book_reads.load(Ordering::Relaxed), reads);
                    assert_eq!(
                        ctx.query_book_from_cache(&instrument, 2)
                            .unwrap()
                            .asks
                            .len(),
                        1
                    );
                    driver
                        .send(StepRequest::StepBatch(Box::new(batch)), 1, 0)
                        .unwrap();
                    let StepReply::StepDone { logs, .. } = driver.receive().await.unwrap() else {
                        panic!("new BBO failed after compact recovery")
                    };
                    assert_eq!(
                        logs,
                        [json!(["quote", 1, 1, ask - 1, ask, ask, 1]).to_string()]
                    );
                }
            }
            for request in [StepRequest::Stop, StepRequest::FinishStop] {
                driver.send(request, 1, 0).unwrap();
                driver.receive().await.unwrap();
            }
            driver.exit.await.unwrap().unwrap();
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn live_strategy_pauses_revoke_pending_openings_without_affecting_siblings() {
    use nautilus_model::identifiers::ClientOrderId;
    use velo_live_core::risk_supervisor::{ProposedRiskOrder, RiskLimitUpdate};

    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, _) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            timeout(Duration::from_secs(4), async {
                gates
                    .recovery
                    .subscribe()
                    .wait_for(|s| s.ready)
                    .await
                    .unwrap();
            })
            .await?;
            let sid = StrategyId::from("VELO-STRAT-PAUSE");
            let sibling = StrategyId::from("VELO-STRAT-OTHER");
            let risk = ctx.risk_gate();
            let now = || nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
            let acquire = || gates.acquire_strategy_order_guard([(sid, now())]);
            let other = gates
                .acquire_strategy_order_guard([(sibling, now())])
                .unwrap();
            let before_config = acquire().unwrap();
            risk.set_strategy_paused(sid.as_str(), true).unwrap();
            assert!(before_config.check().is_err());
            assert!(acquire().is_err());
            risk.clear_strategy_limits(sid.as_str()).unwrap();
            assert!(before_config.check().is_err());
            let queued = acquire().unwrap();
            risk.configure(
                RiskLimitUpdate {
                    strategy: Some(sid.to_string()),
                    max_consecutive_rejections: Some(1),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            let cid = ClientOrderId::from("O-PAUSE-1");
            risk.admit(&[ProposedRiskOrder {
                client_order_id: cid,
                instrument_id: ctx.resolve_instrument("BTC").unwrap().id(),
                strategy_id: Some(sid),
                side: OrderSide::Buy,
                price: Price::from("50000"),
                quantity: Decimal::ONE,
                notional: Some(50000.into()),
                reduce_only: false,
                is_resting_limit: true,
            }])
            .unwrap();
            risk.on_order_rejected(&cid);
            assert!(queued.check().is_err());
            assert!(acquire().is_err());
            assert!(other.check().is_ok());
            assert!(gates.acquire_strategy_order_guard([]).is_ok());
            assert!(gates.acquire_cancel_guard().is_ok());
            risk.set_strategy_paused(sid.as_str(), false).unwrap();
            assert!(queued.check().is_err());
            assert!(acquire().is_ok());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn manual_quote_after_reconnect_hedges_once_without_seeding_order_prices() {
    use velo_command::command::Command;
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.risk_gate()
                .set_price_freshness_budget(Some(Duration::from_secs(10)));
            let btc = ctx.resolve_instrument("BTC").unwrap();
            let _stream = ctx.subscribe_manual_market(btc.id()).unwrap();
            let query = Command::parse_repl("query quote -s BTC").unwrap();
            let updated = Arc::new(tokio::sync::Notify::new());
            let quote = updated.clone();
            let book = updated.clone();
            use nautilus_common::msgbus::{self, TypedHandler};
            let on_quote = TypedHandler::from(move |_: &QuoteTick| quote.notify_one());
            let on_book = TypedHandler::from(move |_: &nautilus_model::data::OrderBookDeltas| {
                book.notify_one()
            });
            msgbus::subscribe_quotes("data.quotes.*".into(), on_quote.clone(), None);
            msgbus::subscribe_book_deltas("data.book.deltas.*".into(), on_book.clone(), None);
            state.btc_tick(50_012, true);
            timeout(Duration::from_secs(3), async {
                loop {
                    let ready = {
                        let cache = ctx.node.cache.borrow();
                        cache
                            .quote(&btc.id())
                            .is_some_and(|q| q.ask_price.as_decimal() == Decimal::from(50_012))
                            && cache
                                .order_book(&btc.id())
                                .and_then(|b| b.best_ask_price())
                                .is_some_and(|px| px.as_decimal() == Decimal::from(50_012))
                    };
                    if ready {
                        break;
                    }
                    updated.notified().await;
                }
            })
            .await?;
            msgbus::unsubscribe_quotes("data.quotes.*".into(), &on_quote);
            msgbus::unsubscribe_book_deltas("data.book.deltas.*".into(), &on_book);
            let gate = ctx.venue.market_gate.as_ref().unwrap();
            gate.close();

            assert!(ctx.cached_quote(&btc).is_err());
            let before = state.book_reads.load(Ordering::SeqCst);
            let top = ctx
                .execute_manual_command(&query, None)
                .await
                .unwrap()
                .quote
                .unwrap();
            assert_eq!(top.ask_price, Decimal::from(50_000));
            assert_eq!(state.book_reads.load(Ordering::SeqCst), before + 1);
            assert!(ctx.cached_quote(&btc).is_err());
            assert_eq!(
                ctx.node
                    .cache
                    .borrow()
                    .quote(&btc.id())
                    .unwrap()
                    .ask_price
                    .as_decimal(),
                Decimal::from(50_012)
            );

            *state.rest_book_override.lock().unwrap() =
                Some(MockLiveState::rest_book(1_700_000_000_000));
            let err = ctx.execute_manual_command(&query, None).await.unwrap_err();
            assert_eq!(err.code, "market_data_unavailable");
            assert_eq!(state.book_reads.load(Ordering::SeqCst), before + 2);
            assert!(ctx.cached_quote(&btc).is_err());
            gate.open(gate.state().generation);
            state.btc_tick(50_013, true);
            let fresh = ctx
                .execute_manual_command(&query, None)
                .await
                .unwrap()
                .quote
                .unwrap();
            assert_eq!(fresh.ask_price, Decimal::from(50_013));
            assert_eq!(state.book_reads.load(Ordering::SeqCst), before + 2);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn live_manual_market_queries_follow_websocket_cache_without_http() {
    use velo_command::{command::Command, protocol::ExchangeResult};

    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.001"), false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            timeout(Duration::from_secs(4), async {
                while ctx.query_positions_from_cache(None).is_err() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            let btc = ctx.resolve_instrument("BTC").unwrap().id();
            let first = ctx.subscribe_manual_market(btc).unwrap();
            let second = ctx.subscribe_manual_market(btc).unwrap();
            drop(first);
            let quote = Command::parse_repl("query quote -s BTC").unwrap();
            let book = Command::parse_repl("query book --depth 2").unwrap();
            let positions = Command::parse_repl("query positions -s BTC").unwrap();
            for (ask, mark, pnl) in [(50_001, 51_000, 1), (50_004, 49_000, -1)] {
                state.btc_tick(ask, true);
                state.btc_mark.send_replace(mark);
                timeout(Duration::from_secs(3), async {
                    loop {
                        let ready = {
                            let cache = ctx.node.cache.borrow();
                            cache
                                .quote(&btc)
                                .is_some_and(|q| q.ask_price.as_decimal() == Decimal::from(ask))
                                && cache
                                    .order_book(&btc)
                                    .and_then(|b| b.best_ask_price())
                                    .is_some_and(|px| px.as_decimal() == Decimal::from(ask))
                                && cache
                                    .mark_price(&btc)
                                    .is_some_and(|m| m.value.as_decimal() == Decimal::from(mark))
                        };
                        if ready {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("missing BTC quote, book or mark update");

                // Mark and PnL must update independently of the quote command.
                let pos = ctx.execute_manual_command(&positions, None).await.unwrap();
                let Some(ExchangeResult::PositionDetails(rows)) = pos.exchange else {
                    panic!("expected position details")
                };
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].mark_price.unwrap(), Decimal::from(mark));
                assert_eq!(rows[0].unrealized_pnl.unwrap(), Decimal::from(pnl));
                let q = ctx
                    .execute_manual_command(&quote, None)
                    .await
                    .unwrap()
                    .quote
                    .unwrap();
                assert_eq!(q.ask_price, Decimal::from(ask));
                let result = ctx
                    .execute_manual_command(&book, Some("BTC"))
                    .await
                    .unwrap();
                let Some(ExchangeResult::Book(depth)) = result.exchange else {
                    panic!("expected order book")
                };
                assert_eq!(depth.asks.len(), 2);
                assert_eq!(depth.asks[1].price, Decimal::from(ask + 1));
            }
            // Simulate the market connection changing with the previous ticks
            // still in cache. A mark may precede BBO, or BBO may stay silent.
            let gate = ctx.venue.adapter.as_ref().unwrap().market_gate().unwrap();
            gate.close();
            gate.open(gate.state().generation);
            assert!(
                timeout(
                    Duration::from_millis(50),
                    ctx.execute_manual_command(&quote, None)
                )
                .await
                .is_err()
            );
            let pos = ctx.execute_manual_command(&positions, None).await.unwrap();
            let Some(ExchangeResult::PositionDetails(rows)) = pos.exchange else {
                panic!("expected positions")
            };
            assert!(rows[0].mark_price.is_none() && rows[0].unrealized_pnl.is_none());
            state.btc_mark.send_replace(52_000);
            timeout(Duration::from_secs(3), async {
                loop {
                    let pos = ctx.execute_manual_command(&positions, None).await.unwrap();
                    let Some(ExchangeResult::PositionDetails(rows)) = pos.exchange else {
                        panic!("expected positions")
                    };
                    if let Some(mark) = rows[0].mark_price {
                        assert_eq!(mark, Decimal::from(52_000));
                        assert_eq!(rows[0].unrealized_pnl.unwrap(), Decimal::from(2));
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("mark must not depend on a prior BBO");
            state.btc_tick(50_012, false);
            let top = ctx
                .execute_manual_command(&quote, None)
                .await
                .unwrap()
                .quote
                .unwrap();
            assert_eq!(top.ask_price, Decimal::from(50_012));
            assert_eq!(top.bid_price, Decimal::from(50_011));
            assert_eq!(
                top.ts_event_ms,
                ctx.node
                    .cache
                    .borrow()
                    .order_book(&btc)
                    .unwrap()
                    .ts_last
                    .as_millis()
            );
            assert_eq!(state.book_reads.load(Ordering::Relaxed), 0);
            drop(second);
            timeout(Duration::from_secs(3), async {
                while ctx
                    .node
                    .data_engine
                    .borrow()
                    .subscribed_quotes()
                    .contains(&btc)
                    || ctx
                        .node
                        .data_engine
                        .borrow()
                        .subscribed_mark_prices()
                        .contains(&btc)
                    || ctx
                        .node
                        .data_engine
                        .borrow()
                        .subscribed_book_deltas()
                        .contains(&btc)
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("last manual client must release BBO, marks and L2");
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn live_startup_uses_current_positions_even_with_one_sided_fill_history() {
    use nautilus_model::identifiers::VenueOrderId;

    for (qty, partial) in [("0", false), ("0", true), ("0.001", true), ("0.002", false)] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) =
                mock_live_host(Some(qty), partial, None, None).await;
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                let ready = timeout(Duration::from_secs(4), ctx.wait_for_reconciliation()).await;
                assert!(ready.is_ok(), "{:?}", ctx.recovery_status().last_error);
                let btc = ctx.resolve_instrument("BTC").unwrap().id();
                let rows = ctx.query_positions_from_cache(Some(btc)).unwrap();
                let expected = Decimal::from_str_exact(qty).unwrap();
                assert_eq!(rows.len(), usize::from(!expected.is_zero()));
                if let Some(position) = rows.first() {
                    assert_eq!(position.avg_px_open, Some(Decimal::from(50_000)));
                }
                assert_eq!(
                    rows.iter().map(|r| r.signed_decimal_qty).sum::<Decimal>(),
                    expected
                );
                let cache = ctx.node.cache.borrow();
                assert!(cache.client_order_id(&VenueOrderId::from("42")).is_none());
                let orders =
                    cache.orders_open_refs(None, Some(&btc), None, Some(&ctx.account_id), None);
                assert_eq!(orders.len(), usize::from(partial || !expected.is_zero()));
                if let Some(order) = orders.first() {
                    assert_eq!(order.venue_order_id(), Some(VenueOrderId::from("43")));
                    assert_eq!(order.leaves_qty().as_decimal(), Decimal::new(1, 3));
                    assert_eq!(!order.filled_qty().is_zero(), partial);
                    // The same native order can be discovered by a private ACK
                    // before the next recovery. Reserve leaves only, exactly once.
                    let observer = velo_live_core::LiveRiskSupervisor::in_memory();
                    observer.observe_accepted_order(order).unwrap();
                    observer.observe_accepted_order(order).unwrap();
                    assert_eq!(observer.status().open_orders_count, 1);
                    assert_eq!(observer.status().total_open_notional, Decimal::from(49));
                    observer.on_order_canceled(&order.client_order_id());
                    assert_eq!(observer.status().open_orders_count, 0);
                    assert_eq!(observer.status().total_open_notional, Decimal::ZERO);
                }
                // Non-flat inventory plus resting leaves requires a second image.
                let refresh = !expected.is_zero() && !orders.is_empty();
                assert_eq!(
                    state.order_snapshots.load(Ordering::Relaxed),
                    1 + usize::from(refresh)
                );
                assert_eq!(state.history_reads.load(Ordering::Relaxed), 0);
                let status = ctx.execution.risk_gate.status();
                assert_eq!(status.open_orders_count, orders.len());
                assert_eq!(status.total_open_notional, Decimal::from(49 * orders.len()));
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn private_equity_and_public_quotes_value_the_same_position_once() {
    use nautilus_core::time::get_atomic_clock_realtime;
    use velo_live_core::risk_supervisor::RiskLimitUpdate;

    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.001"), false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            timeout(Duration::from_secs(4), async {
                while !handle.gates.recovery.state().ready {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _owner = ctx.subscribe_manual_market(id).unwrap();
            let gate = ctx.risk_gate();
            gate.configure(
                RiskLimitUpdate {
                    max_daily_loss: Some(Decimal::new(10, 2)),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            assert_eq!(gate.status().current_equity, Some(100_000.into()));
            let now = || get_atomic_clock_realtime().get_time_ms();
            // The private account already includes the move from 50,000 to
            // 50,060. The next BBO has not yet arrived on the public socket.
            state.settlement.send_replace(json!({
                "time": now(),
                "assetPositions":[{"type":"oneWay","position":{
                    "coin":"BTC","szi":"0.001","entryPx":"50000","positionValue":"50.06",
                    "unrealizedPnl":"0.06","returnOnEquity":"0.006","marginUsed":"10.012",
                    "leverage":{"type":"cross","value":5},
                    "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
                }}],
                "withdrawable":"99950",
                "crossMarginSummary":{"accountValue":"100000.06","totalRawUsd":"99950",
                    "totalNtlPos":"50.06","totalMarginUsed":"10.012"}
            }));
            let peak = Decimal::new(10_000_006, 2);
            timeout(Duration::from_secs(4), async {
                while gate.status().current_equity != Some(peak) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            // Midpoint 49,890.5 gives a loss of 0.1095, beyond the 0.10 limit.
            state.btc_quote.send_replace((49_891, now()));
            timeout(Duration::from_secs(4), async {
                while gate.status().current_equity == Some(peak) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            let status = gate.status();
            assert_eq!(status.current_equity, Some(Decimal::new(999_998_905, 4)));
            assert_eq!(status.peak_equity, Some(peak));
            assert!(status.paused);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn live_recovery_keeps_a_newer_identical_report_but_blocks_account_changes() {
    use nautilus_core::{UUID4, time::get_atomic_clock_realtime};

    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, _) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            timeout(Duration::from_secs(4), async {
                gates
                    .recovery
                    .subscribe()
                    .wait_for(|s| s.ready)
                    .await
                    .unwrap();
            })
            .await?;
            let original = ctx.query_account_from_cache().unwrap();
            let equity = gates.latest_equity_usdc().unwrap();
            for (locked, reported_equity) in [
                (false, equity),
                (true, equity),
                (false, equity - Decimal::ONE),
            ] {
                // Start the snapshot, then inject a private report while the
                // loopback HTTP requests are still waiting for the local server.
                let mut recovery = std::pin::pin!(ctx.reconcile_account_recovery());
                assert!(futures_util::poll!(&mut recovery).is_pending());
                let mut newer = original.clone();
                newer.event_id = UUID4::new();
                newer.ts_event = get_atomic_clock_realtime().get_time_ns();
                newer.ts_init = newer.ts_event;
                if locked {
                    let balance = &mut newer.balances[0];
                    balance.locked = Money::from("1 USDC");
                    balance.free = balance.total - balance.locked;
                }
                gates.set_latest_equity_usdc(reported_equity);
                ctx.node.portfolio.borrow_mut().update_account(&newer);
                let result = recovery.await;
                if locked || reported_equity != equity {
                    assert!(
                        result
                            .unwrap_err()
                            .contains("Cached account state diverged during snapshot")
                    );
                    assert!(ctx.execution.risk_gate.reconcile_blocking());
                    assert_eq!(
                        ctx.query_account_from_cache().unwrap_err().code,
                        "recovery_in_progress"
                    );
                } else {
                    result.unwrap();
                    let cached = ctx.query_account_from_cache().unwrap();
                    assert_eq!(cached.event_id, newer.event_id);
                    assert_eq!(cached.ts_event, newer.ts_event);
                }
                assert_eq!(gates.latest_equity_usdc(), Some(reported_equity));
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn live_recovery_rejects_conflicting_private_positions_even_with_unchanged_equity() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.001"), false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            timeout(Duration::from_secs(4), async {
                while !gates.recovery.state().ready {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            assert_eq!(ctx.query_positions_from_cache(None).unwrap().len(), 1);
            gates.mark_disconnected();
            gates.mark_connected();
            // Before private replay finishes, the WS account reports flat
            // while the current-state endpoint still reports a long position.
            state.report_flat.notify_one();
            timeout(Duration::from_secs(3), gates.account_activity.notified()).await?;
            gates.mark_recovery_ready();
            let err = ctx.reconcile_account_recovery().await.unwrap_err();
            assert!(err.contains("Private positions disagree"), "{err}");
            assert!(!gates.opening.account_snapshot_current());
            assert!(ctx.query_positions_from_cache(None).is_err());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn live_reconnect_waits_for_private_replay_and_refreshes_once() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.001"), true, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            timeout(Duration::from_secs(4), async {
                gates
                    .recovery
                    .subscribe()
                    .wait_for(|s| s.ready)
                    .await
                    .unwrap();
                ctx.wait_for_reconciliation().await;
            })
            .await?;
            // A partial order and nonzero inventory require fresh startup verification.
            let startup_reads = 2;
            assert_eq!(state.order_snapshots.load(Ordering::Relaxed), startup_reads);
            let old_account = ctx.query_account_from_cache().unwrap();
            let initial = ctx.execution.risk_gate.status().peak_equity;
            assert_eq!(initial, Some(Decimal::from(100_000)));
            gates.mark_disconnected();
            gates.set_latest_equity_usdc(Decimal::from(900_000));
            nautilus_common::msgbus::publish_account_state(
                "events.account.HYPERLIQUID-001".into(),
                &old_account,
            );
            tokio::task::yield_now().await;
            assert_eq!(ctx.execution.risk_gate.status().peak_equity, initial);
            gates.mark_connected();
            assert!(ctx.query_positions_from_cache(None).is_err());
            assert!(ctx.reconcile_account_recovery().await.is_err());
            assert_eq!(state.order_snapshots.load(Ordering::Relaxed), startup_reads);
            gates.mark_recovery_ready();
            assert!(!gates.opening.account_snapshot_current());
            timeout(Duration::from_secs(5), ctx.wait_for_reconciliation())
                .await
                .expect("reconnect did not release account reads");
            assert!(ctx.query_positions_from_cache(None).is_ok());
            assert_eq!(
                state.order_snapshots.load(Ordering::Relaxed),
                startup_reads + 1
            );
            assert_eq!(ctx.execution.risk_gate.status().peak_equity, initial);
            assert_eq!(ctx.execution.risk_gate.status().current_equity, initial);
            let (first, second) = tokio::join!(
                ctx.reconcile_account_recovery(),
                ctx.reconcile_account_recovery()
            );
            first.unwrap();
            second.unwrap();
            assert_eq!(
                state.order_snapshots.load(Ordering::Relaxed),
                startup_reads + 2
            );
            assert_eq!(
                ctx.execution.risk_gate.status().total_open_notional,
                Decimal::from(49)
            );
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn force_close_never_uses_a_cached_position_after_an_incomplete_snapshot_or_disconnect() {
    use velo_command::protocol::NukeTaskState;

    for reason in [
        "venue_positions_incomplete",
        "account_generation",
        "unattributed venue position",
    ] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) =
                mock_live_host(Some("0.001"), false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                timeout(Duration::from_secs(4), async {
                    while ctx.query_positions_from_cache(None).is_err() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
                assert_eq!(ctx.query_positions_from_cache(None).unwrap().len(), 1);
                if reason == "account_generation" {
                    let handle = ctx
                        .venue
                        .adapter
                        .as_ref()
                        .unwrap()
                        .execution_handle()
                        .unwrap();
                    handle.gates.mark_disconnected();
                } else if reason == "venue_positions_incomplete" {
                    *state.current_qty.lock().unwrap() = Some("malformed");
                }
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(true, true, None)
                    .await
                    .unwrap();
                assert!(report.close_attempts.is_empty(), "{report:?}");
                assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
                assert!(report.latched && ctx.execution.risk_gate.is_paused());
                assert!(report.verified_at_ms.is_none());
                assert!(
                    report.failure_reasons.iter().any(|e| e.contains(reason)),
                    "{report:?}"
                );
                if reason == "unattributed venue position" {
                    assert_eq!(report.residual_positions.len(), 1);
                    assert!(report.residual_positions[0].unattributed);
                    assert_eq!(report.residual_positions[0].quantity, Decimal::new(1, 3));
                }
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn force_close_retains_frozen_strategy_owners_until_both_positions_are_flat() {
    use std::rc::Rc;
    use velo_command::protocol::NukeTaskState;
    use velod::nuke_manager::{EmergencyFreezeSummary, EmergencyStopParticipant};
    const OWNERS: [&str; 2] = ["VELO-FIRST", "VELO-SECOND"];

    struct StopStrategies(velod::live_host::LiveNodeContext);
    #[async_trait::async_trait(?Send)]
    impl EmergencyStopParticipant for StopStrategies {
        fn participant_name(&self) -> &'static str {
            "mock_supervisor"
        }
        async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary {
            for owner in OWNERS {
                self.0.remove_strategy(&StrategyId::from(owner)).unwrap();
            }
            EmergencyFreezeSummary {
                frozen_count: 2,
                ..Default::default()
            }
        }
    }
    run_isolated_local_test(|| async {
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-EMERGENCY"),
            Venue::from("HYPERLIQUID"),
            Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().quote(&id).is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await?;
            let btc = ctx.resolve_instrument("BTC").unwrap();
            for (owner, amount) in OWNERS.into_iter().zip(["0.01", "0.02"]) {
                let sid = StrategyId::from(owner);
                ctx.attach_strategy(VeloStrategyBridge::new(
                    sid,
                    BridgeSubscriptions {
                        instrument_id: id, extra_instruments: vec![], quotes: false,
                        trades: false, book_deltas: false, bar_types: vec![],
                        mark_funding: false, timer_ms: None, role_gate: None,
                    }
                    .with_quote_depth(),
                    MailboxDriver::new(velod::bridge::MarketMailbox::new(vec![id])),
                    ctx.risk_gate().into_guard(),
                    BridgeTelemetry::default(),
                )).unwrap();
                ctx.dispatch_strategy_trade_fire_and_forget(sid, &StrategyTrade::Market {
                    instrument_id: id, side: OrderSide::Buy, amount: amount.into(),
                    slippage_bps: None, sl: None, tp: None, reduce_only: false,
                    ttl_ms: None, client_order_id: None,
                }, &btc).unwrap();
            }
            timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().positions_open(None,Some(&id),None,None,None).len() != 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await?;
            let supervisor: Rc<dyn EmergencyStopParticipant> = Rc::new(StopStrategies(ctx.clone()));
            ctx.register_emergency_participant(Rc::downgrade(&supervisor));
            let report = ctx.nuke_manager().execute_nuke(true, true, None).await.unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.close_attempts.len(), 2);
            assert!(report.residual_positions.is_empty());
            let cache = ctx.node.cache.borrow();
            assert!(cache.positions_open(None, Some(&id), None, None, None).is_empty());
            for owner in OWNERS {
                let sid = StrategyId::from(owner);
                let closed = cache.positions_closed(None, Some(&id), Some(&sid), Some(&ctx.account_id), None);
                assert_eq!(closed.len(), 1);
                let closes: Vec<_> = cache.orders_closed(None, Some(&id), Some(&sid), Some(&ctx.account_id), None)
                    .into_iter().filter(|o| o.is_reduce_only()).collect();
                assert_eq!(closes.len(), 1);
                assert_eq!(closes[0].position_id(), Some(closed[0].id));
                assert!(nautilus_common::actor::registry::try_get_actor_unchecked::<VeloStrategyBridge>(&sid.inner()).is_none());
            }
            Ok(())
        }).await.unwrap();
    });
}

#[test]
fn missing_external_order_keeps_reservation_until_terminal_status_and_preserves_pause() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.001"), true, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            timeout(Duration::from_secs(5), async {
                while !gates.recovery.state().ready {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            ctx.execution
                .risk_gate
                .set_paused_in_memory(true, Some(&ctx.node.risk_engine));
            gates.mark_disconnected();
            state.missing_order.store(1, Ordering::Release);
            gates.mark_connected();
            gates.mark_recovery_ready();
            timeout(Duration::from_secs(5), async {
                while !ctx
                    .recovery_status()
                    .last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("terminal status for 43"))
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("missing order must be checked individually");
            assert_eq!(
                ctx.execution.risk_gate.status().total_open_notional,
                Decimal::from(49)
            );
            assert!(ctx.query_positions_from_cache(None).is_err());
            state.missing_order.store(2, Ordering::Release);
            let ready = timeout(Duration::from_secs(6), async {
                while ctx.query_positions_from_cache(None).is_err() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            assert!(ready.is_ok(), "{:?}", ctx.recovery_status().last_error);
            assert_eq!(ctx.execution.risk_gate.status().open_orders_count, 0);
            assert_eq!(
                ctx.execution.risk_gate.status().total_open_notional,
                Decimal::ZERO
            );
            assert!(ctx.execution.risk_gate.is_paused());
            assert!(!gates.opening.state().ready);
            assert!(state.status_reads.load(Ordering::Relaxed) >= 2);
            assert_eq!(state.history_reads.load(Ordering::Relaxed), 0);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn reconnect_repairs_external_net_changes_without_replaying_resting_partials() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(Some("0.001"), true, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            timeout(Duration::from_secs(5), async {
                gates
                    .recovery
                    .subscribe()
                    .wait_for(|s| s.ready)
                    .await
                    .unwrap();
                ctx.wait_for_reconciliation().await;
            })
            .await?;
            // A partial order and nonzero inventory require fresh startup verification.
            let startup_reads = 2;
            assert_eq!(state.order_snapshots.load(Ordering::Relaxed), startup_reads);
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            for qty in ["0.002", "-0.001", "0", "0", "0.001", "0.001"] {
                gates.mark_disconnected();
                *state.current_qty.lock().unwrap() = Some(qty);
                assert!(ctx.query_positions_from_cache(None).is_err());
                gates.mark_connected();
                gates.mark_recovery_ready();
                let ready = timeout(Duration::from_secs(6), ctx.wait_for_reconciliation()).await;
                assert!(
                    ready.is_ok(),
                    "{qty} failed: {:?}",
                    ctx.recovery_status().last_error
                );
                let net: Decimal = ctx
                    .query_positions_from_cache(Some(id))
                    .unwrap()
                    .iter()
                    .map(|p| p.signed_decimal_qty)
                    .sum();
                assert_eq!(net, Decimal::from_str_exact(qty).unwrap());
                assert_eq!(
                    ctx.execution.risk_gate.status().total_open_notional,
                    Decimal::from(49)
                );
                assert_eq!(ctx.execution.risk_gate.status().open_orders_count, 1);
            }
            assert_eq!(
                state.order_snapshots.load(Ordering::Relaxed),
                startup_reads + 6
            );
            assert_eq!(state.history_reads.load(Ordering::Relaxed), 0);
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn three_mode_typed_strategy_equivalence_plans_precision_validation_and_risk() {
    let max_order_notional = Some(Decimal::from(2_500));
    let max_market_exposure = Some(Decimal::from(3_000));

    // ---- Mode 1: Live Mock (loopback Hyperliquid HTTP + WS) ----
    let live_signatures = Arc::new(Mutex::new(Vec::<PlanSignature>::new()));
    let live_invalid_codes = Arc::new(Mutex::new(Vec::<(&'static str, String)>::new()));
    let live_risk_codes = Arc::new(Mutex::new(Vec::<(&'static str, String)>::new()));
    {
        let live_signatures = Arc::clone(&live_signatures);
        let live_invalid_codes = Arc::clone(&live_invalid_codes);
        let live_risk_codes = Arc::clone(&live_risk_codes);
        run_isolated_local_test(move || async move {
            let (host, _dir, http_task, ws_task, _) =
                mock_live_host(None, false, max_order_notional, max_market_exposure).await;

            host.run_hosted(move |ctx| async move {
                timeout(Duration::from_secs(10), async {
                    while !ctx.is_running() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    while ctx
                        .venue
                        .recovery_gate
                        .as_ref()
                        .is_some_and(|g| !g.state().ready)
                    {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("LiveNode did not reach Running + Ready");
                let btc = ctx.resolve_instrument("BTC").unwrap();
                let now_ns = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
                let quote = QuoteTick::new(
                    btc.id(),
                    Price::from("49999.0"),
                    Price::from("50000.0"),
                    Quantity::from("5.00000"),
                    Quantity::from("5.00000"),
                    now_ns,
                    now_ns,
                );
                let _ = ctx.node.cache.borrow_mut().add_quote(quote);

                let sid = StrategyId::from("VELO-A2A-LIVE");
                let mb = velod::bridge::MarketMailbox::new(vec![btc.id()]);
                let (driver, mut exec_rx) = execution_probe::observe(MailboxDriver::new(mb));
                ctx.attach_strategy(VeloStrategyBridge::new(
                    sid,
                    BridgeSubscriptions {
                        instrument_id: btc.id(),
                        extra_instruments: vec![],
                        quotes: false,
                        trades: false,
                        book_deltas: false,
                        bar_types: vec![],
                        mark_funding: false,
                        timer_ms: None,
                        role_gate: None,
                    }
                    .with_quote_depth(),
                    driver,
                    ctx.risk_gate().into_guard(),
                    BridgeTelemetry::default(),
                ))
                .unwrap();

                for trade in valid_equivalence_trades() {
                    let expected = match &trade {
                        StrategyTrade::Batch { orders, .. } => orders.len(),
                        _ => 1,
                    };
                    ctx.dispatch_strategy_trade_fire_and_forget(sid, &trade, &btc)
                        .unwrap();
                    let sigs = recv_accepted_signatures(&ctx, &mut exec_rx, expected).await;
                    live_signatures.lock().unwrap().extend(sigs);
                }

                for (name, bad_trade, _) in invalid_trade_suite() {
                    let err = ctx
                        .dispatch_strategy_trade_fire_and_forget(sid, &bad_trade, &btc)
                        .expect_err(&format!("live must reject {name}"));
                    live_invalid_codes.lock().unwrap().push((name, err.code));
                }

                // Risk admission: max_order_notional ($4,900 > $2,500)
                let big_order = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.10000".into(),
                    price: "49000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(sid, &big_order, &btc)
                    .unwrap_err();
                live_risk_codes
                    .lock()
                    .unwrap()
                    .push(("max_order_notional", err.code));

                // Risk admission: max_market_exposure (existing ~$1,146 + $2,400 = $3,546 > $3,000)
                let exposure_order = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.04800".into(),
                    price: "50000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(sid, &exposure_order, &btc)
                    .unwrap_err();
                live_risk_codes
                    .lock()
                    .unwrap()
                    .push(("max_market_exposure", err.code));

                // Open a small 0.01 BTC long position in Live mock so `reduce_only` SELL is valid
                // under Nautilus `TradingState::Reducing`.
                ctx.dispatch_strategy_trade_fire_and_forget(
                    sid,
                    &StrategyTrade::Market {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.01000".into(),
                        slippage_bps: None,
                        sl: None,
                        tp: None,
                        reduce_only: false,
                        ttl_ms: None,
                        client_order_id: None,
                    },
                    &btc,
                )
                .unwrap();
                timeout(Duration::from_secs(3), async {
                    while ctx
                        .node
                        .cache
                        .borrow()
                        .positions_open(None, Some(&btc.id()), Some(&sid), None, None)
                        .is_empty()
                    {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("live mock fill did not open strategy position");
                while exec_rx.try_recv().is_ok() {}

                // Risk admission: paused blocks opening, allows reduce_only!
                ctx.execution
                    .risk_gate
                    .set_paused(true, Some(&ctx.node.risk_engine))
                    .unwrap();
                let open_while_paused = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01000".into(),
                    price: "48000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(sid, &open_while_paused, &btc)
                    .unwrap_err();
                live_risk_codes
                    .lock()
                    .unwrap()
                    .push(("paused_open", err.code));

                let reduce_while_paused = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Sell,
                    amount: "0.01000".into(),
                    price: "52000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: true,
                    ttl_ms: None,
                    client_order_id: None,
                };
                ctx.dispatch_strategy_trade_fire_and_forget(sid, &reduce_while_paused, &btc)
                    .expect("reduce_only must remain allowed while paused");
                let _ = recv_accepted_signatures(&ctx, &mut exec_rx, 1).await;
                live_risk_codes
                    .lock()
                    .unwrap()
                    .push(("paused_reduce_only", "ok".to_owned()));

                Ok(())
            })
            .await
            .unwrap();

            http_task.abort();
            ws_task.abort();
        });
    }

    // ---- Mode 2: Paper (LiveNode + VeloPaperExecClientFactory) ----
    let paper_signatures = Arc::new(Mutex::new(Vec::<PlanSignature>::new()));
    let paper_invalid_codes = Arc::new(Mutex::new(Vec::<(&'static str, String)>::new()));
    let paper_risk_codes = Arc::new(Mutex::new(Vec::<(&'static str, String)>::new()));
    {
        let paper_signatures = Arc::clone(&paper_signatures);
        let paper_invalid_codes = Arc::clone(&paper_invalid_codes);
        let paper_risk_codes = Arc::clone(&paper_risk_codes);
        run_isolated_local_test(move || async move {
            let host = LiveNodeHost::build_paper(
                TraderId::from("TRADER-A2A-PAPER"),
                Venue::from("HYPERLIQUID"),
                Money::new(100_000.0, Currency::USDC()),
                true,
                None,
                max_order_notional,
                max_market_exposure,
            )
            .unwrap();

            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
                timeout(Duration::from_secs(3), async {
                    while ctx.node.cache.borrow().quote(&btc_id).is_none() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("paper fixture quote");
                let btc = ctx.resolve_instrument("BTC").unwrap();

                let sid = StrategyId::from("VELO-A2A-PAPER");
                let mb = velod::bridge::MarketMailbox::new(vec![btc.id()]);
                let (driver, mut exec_rx) = execution_probe::observe(MailboxDriver::new(mb));
                ctx.attach_strategy(VeloStrategyBridge::new(
                    sid,
                    BridgeSubscriptions {
                        instrument_id: btc.id(),
                        extra_instruments: vec![],
                        quotes: false,
                        trades: false,
                        book_deltas: false,
                        bar_types: vec![],
                        mark_funding: false,
                        timer_ms: None,
                        role_gate: None,
                    }
                    .with_quote_depth(),
                    driver,
                    ctx.risk_gate().into_guard(),
                    BridgeTelemetry::default(),
                ))
                .unwrap();

                for trade in valid_equivalence_trades() {
                    let expected = match &trade {
                        StrategyTrade::Batch { orders, .. } => orders.len(),
                        _ => 1,
                    };
                    ctx.dispatch_strategy_trade_fire_and_forget(sid, &trade, &btc)
                        .unwrap();
                    let sigs = recv_accepted_signatures(&ctx, &mut exec_rx, expected).await;
                    paper_signatures.lock().unwrap().extend(sigs);
                }

                for (name, bad_trade, _) in invalid_trade_suite() {
                    let err = ctx
                        .dispatch_strategy_trade_fire_and_forget(sid, &bad_trade, &btc)
                        .expect_err(&format!("paper must reject {name}"));
                    paper_invalid_codes.lock().unwrap().push((name, err.code));
                }

                // Risk admission parity
                let big_order = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.10000".into(),
                    price: "49000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(sid, &big_order, &btc)
                    .unwrap_err();
                paper_risk_codes
                    .lock()
                    .unwrap()
                    .push(("max_order_notional", err.code));

                let exposure_order = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.04800".into(),
                    price: "50000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(sid, &exposure_order, &btc)
                    .unwrap_err();
                paper_risk_codes
                    .lock()
                    .unwrap()
                    .push(("max_market_exposure", err.code));

                // Open a small 0.01 BTC long position in Paper so `reduce_only` SELL is valid under
                // SimulatedExchange and Nautilus `TradingState::Reducing`.
                ctx.dispatch_strategy_trade_fire_and_forget(
                    sid,
                    &StrategyTrade::Market {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.01000".into(),
                        slippage_bps: None,
                        sl: None,
                        tp: None,
                        reduce_only: false,
                        ttl_ms: None,
                        client_order_id: None,
                    },
                    &btc,
                )
                .unwrap();
                timeout(Duration::from_secs(3), async {
                    while ctx
                        .node
                        .cache
                        .borrow()
                        .positions_open(None, Some(&btc.id()), Some(&sid), None, None)
                        .is_empty()
                    {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("paper fill did not open strategy position");
                while exec_rx.try_recv().is_ok() {}

                ctx.execution
                    .risk_gate
                    .set_paused(true, Some(&ctx.node.risk_engine))
                    .unwrap();
                let open_while_paused = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01000".into(),
                    price: "48000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let err = ctx
                    .dispatch_strategy_trade_fire_and_forget(sid, &open_while_paused, &btc)
                    .unwrap_err();
                paper_risk_codes
                    .lock()
                    .unwrap()
                    .push(("paused_open", err.code));

                let reduce_while_paused = StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Sell,
                    amount: "0.01000".into(),
                    price: "52000.0".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    sl: None,
                    tp: None,
                    reduce_only: true,
                    ttl_ms: None,
                    client_order_id: None,
                };
                ctx.dispatch_strategy_trade_fire_and_forget(sid, &reduce_while_paused, &btc)
                    .expect("paper reduce_only must remain allowed while paused");
                let _ = recv_accepted_signatures(&ctx, &mut exec_rx, 1).await;
                paper_risk_codes
                    .lock()
                    .unwrap()
                    .push(("paused_reduce_only", "ok".to_owned()));

                Ok(())
            })
            .await
            .unwrap();
        });
    }

    // ---- Historical Core (shared by Backtest) direct plan + VeloRiskGuard check ----
    let btc_hist = historical_btc();
    let mut hist_cache = nautilus_common::cache::Cache::default();
    let hist_risk = VeloRiskGuard::in_memory_with_config(velo_storage::PersistedRiskConfig {
        max_order_notional,
        max_market_exposure,
        ..Default::default()
    })
    .unwrap();
    let hist_sid = StrategyId::from("VELO-A2A-HIST");

    let mut hist_signatures = Vec::new();
    for trade in valid_equivalence_trades() {
        let cmd = plan_backtest_trade(hist_sid, &btc_hist, trade, Some(&hist_cache), 100).unwrap();
        match cmd {
            BufferedStrategyCommand::SubmitOrder { order, risk, .. } => {
                hist_risk
                    .admit_with_price_guard(&risk, &[], None, 1)
                    .unwrap();
                hist_signatures.push(signature_from_order(&order));
            }
            BufferedStrategyCommand::SubmitOrderList { orders, risk, .. } => {
                hist_risk
                    .admit_with_price_guard(&risk, &[], None, orders.len())
                    .unwrap();
                for o in &orders {
                    hist_signatures.push(signature_from_order(o));
                }
            }
            other => panic!("unexpected historical command: {other:?}"),
        }
    }

    let mut hist_invalid_codes = Vec::new();
    for (name, bad_trade, _) in invalid_trade_suite() {
        let err = plan_backtest_trade(hist_sid, &btc_hist, bad_trade, Some(&hist_cache), 100)
            .expect_err(&format!("historical planner must reject {name}"));
        hist_invalid_codes.push((name, err.code));
    }

    let mut hist_risk_codes = Vec::new();
    {
        let BufferedStrategyCommand::SubmitOrder { risk, .. } = plan_backtest_trade(
            hist_sid,
            &btc_hist,
            StrategyTrade::Limit {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.10000".into(),
                price: "49000.0".into(),
                tif: Some(StrategyTimeInForce::Gtc),
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            Some(&hist_cache),
            100,
        )
        .unwrap() else {
            panic!("expected SubmitOrder");
        };
        let err = hist_risk
            .admit_with_price_guard(&risk, &[], None, 1)
            .unwrap_err();
        hist_risk_codes.push(("max_order_notional", err.code));
    }
    {
        let BufferedStrategyCommand::SubmitOrder { risk, .. } = plan_backtest_trade(
            hist_sid,
            &btc_hist,
            StrategyTrade::Limit {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.04800".into(),
                price: "50000.0".into(),
                tif: Some(StrategyTimeInForce::Gtc),
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            Some(&hist_cache),
            100,
        )
        .unwrap() else {
            panic!("expected SubmitOrder");
        };
        let err = hist_risk
            .admit_with_price_guard(&risk, &[], None, 1)
            .unwrap_err();
        hist_risk_codes.push(("max_market_exposure", err.code));
    }
    reduce_scope::seed_long(&mut hist_cache, &btc_hist, hist_sid);
    let hist_risk = VeloRiskGuard::in_memory_with_config(velo_command::PersistedRiskConfig {
        paused: true,
        ..hist_risk.config()
    })
    .unwrap();
    {
        let BufferedStrategyCommand::SubmitOrder { risk, .. } = plan_backtest_trade(
            hist_sid,
            &btc_hist,
            StrategyTrade::Limit {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01000".into(),
                price: "48000.0".into(),
                tif: Some(StrategyTimeInForce::Gtc),
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            },
            Some(&hist_cache),
            100,
        )
        .unwrap() else {
            panic!("expected SubmitOrder");
        };
        let err = hist_risk
            .admit_with_price_guard(&risk, &[], None, 1)
            .unwrap_err();
        hist_risk_codes.push(("paused_open", err.code));
    }
    {
        let BufferedStrategyCommand::SubmitOrder { risk, .. } = plan_backtest_trade(
            hist_sid,
            &btc_hist,
            StrategyTrade::Limit {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Sell,
                amount: "0.01000".into(),
                price: "52000.0".into(),
                tif: Some(StrategyTimeInForce::Gtc),
                sl: None,
                tp: None,
                reduce_only: true,
                ttl_ms: None,
                client_order_id: None,
            },
            Some(&hist_cache),
            100,
        )
        .unwrap() else {
            panic!("expected SubmitOrder");
        };
        hist_risk
            .admit_with_price_guard(&risk, &[], None, 1)
            .expect("historical reduce_only must remain allowed while paused");
        hist_risk_codes.push(("paused_reduce_only", "ok".to_owned()));
    }

    // Assert 100% equivalence across Live Mock, Paper, and Historical (Backtest) core!
    let live_sigs = live_signatures.lock().unwrap().clone();
    let paper_sigs = paper_signatures.lock().unwrap().clone();
    assert_eq!(
        live_sigs, paper_sigs,
        "Live vs Paper plan signatures diverged"
    );
    assert_eq!(
        live_sigs, hist_signatures,
        "Live vs Historical (Backtest) plan signatures diverged"
    );
    assert_eq!(live_sigs.len(), 4);
    assert_eq!(live_sigs[0].quantity, "0.01234");
    assert_eq!(live_sigs[0].price.as_deref(), Some("49123.5"));
    assert!(live_sigs[0].post_only);
    assert_eq!(live_sigs[1].order_type, OrderType::StopLimit);
    assert_eq!(live_sigs[1].trigger_price.as_deref(), Some("51123.5"));
    assert_eq!(live_sigs[1].price.as_deref(), Some("51150.1"));

    let live_inv = live_invalid_codes.lock().unwrap().clone();
    let paper_inv = paper_invalid_codes.lock().unwrap().clone();
    let expected_inv: Vec<(&'static str, String)> = invalid_trade_suite()
        .into_iter()
        .map(|(n, _, c)| (n, c.to_owned()))
        .collect();
    assert_eq!(live_inv, expected_inv, "Live invalid codes");
    assert_eq!(paper_inv, expected_inv, "Paper invalid codes");
    assert_eq!(hist_invalid_codes, expected_inv, "Historical invalid codes");

    let live_risk = live_risk_codes.lock().unwrap().clone();
    let paper_risk = paper_risk_codes.lock().unwrap().clone();
    let expected_risk = vec![
        ("max_order_notional", "risk_order_limit".to_owned()),
        ("max_market_exposure", "risk_market_limit".to_owned()),
        ("paused_open", "trading_halted".to_owned()),
        ("paused_reduce_only", "ok".to_owned()),
    ];
    assert_eq!(live_risk, expected_risk, "Live risk outcomes");
    assert_eq!(paper_risk, expected_risk, "Paper risk outcomes");
    assert_eq!(hist_risk_codes, expected_risk, "Historical risk outcomes");

    // ---- End-to-End Mode 3 (Backtest in-process V8) ----
    let dir = TempDir::new().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir_all(&strat_dir).unwrap();
    fs::create_dir_all(dir.path().join("indicators")).unwrap();

    let strat_path = strat_dir.join("a2a_equiv");
    velo_command::test_project::write_test_strategy_project(
        &strat_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seen = 0;
const tags: Record<string, string> = {};

export default VeloStrategy({
  on_quote(ctx) {
    seen += 1;
    if (seen === 2) {
      const orders = ctx.query.orders();
      const summary = orders
        .filter((o) => (o.order_type === "limit" && o.price === "48500.6") || o.order_type === "stop_limit")
        .sort((a, b) => String(a.order_type).localeCompare(String(b.order_type)))
        .map((o) => `${o.order_type}:${o.quantity}:${o.price}:${o.trigger_price ?? "none"}`)
        .join("|");
      ctx.log("ok:batch:" + summary);
      return;
    }
    if (seen > 1) return;

    tags[ctx.trade.limit({
      side: "BUY",
      amount: "0.01234999",
      price: "49123.456789",
      tif: "alo",
    })] = "limit_alo";

    ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "0.011119", price: "48500.5678", tif: "gtc" },
        { kind: "stop", side: "BUY", amount: "0.010009", trigger: "51500.4321", limit_price: "51600.9876" },
      ],
    });

    tags[ctx.trade.limit({ side: "BUY", amount: "0.01; cancel all", price: "49000" })] = "inv:inject";
    tags[ctx.trade.limit({ side: "BUY", amount: "0.01", price: "49000$" })] = "inv:price_suffix";
    tags[ctx.trade.market({ side: "BUY", amount: "0.01", slippage_bps: 10001 })] = "inv:slippage";
    tags[ctx.trade.amend({ order_id: "VELO-LMT-1" })] = "inv:amend";
    tags[ctx.trade.limit({ side: "BUY", amount: "0.10000", price: "49000.0", tif: "gtc" })] = "risk:order";
    tags[ctx.trade.limit({ side: "BUY", amount: "0.04800", price: "50000.0", tif: "gtc" })] = "risk:market";
  },
  on_order_event(ctx, ev: any) {
    const cid = ev.client_order_id;
    const tag = tags[cid];
    if (ev.type === "OrderAccepted" && tag) {
      ctx.log("ok:" + tag);
    } else if (ev.type === "OrderDenied" && tag) {
      const code = String(ev.reason ?? "").split(":")[0];
      ctx.log(tag + ":" + code);
    }
  },
});
"#,
    )
    .unwrap();

    let parquet = dir.path().join("a2a_equiv.parquet");
    write_l2_parquet(
        &parquet,
        &[
            (1_000, "49999.0", "50000.0"),
            (2_000, "49999.0", "50000.0"),
            (3_000, "49999.0", "50000.0"),
        ],
    );

    // Mode 3: Headless Backtest (`velo strat bt run`)
    let bt_json = run_headless_backtest_json(&[
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        "1000",
        "--to",
        "3000",
        "--max-order-notional",
        "2500",
        "--max-market-exposure",
        "3000",
        "--strategy",
        strat_path.to_str().unwrap(),
    ]);
    assert_eq!(bt_json["status"], "completed", "backtest json: {bt_json}");
    let bt_logs = bt_json["strategies"][0]["recent_logs"].clone();

    let log_strings: Vec<&str> = bt_logs
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(log_strings.contains(&"ok:limit_alo"), "{log_strings:?}");
    assert!(
        log_strings
            .contains(&"ok:batch:limit:0.01111:48500.6:none|stop_limit:0.01000:51601.0:51500.4"),
        "{log_strings:?}"
    );
    assert!(
        log_strings.contains(&"inv:inject:invalid_input"),
        "{log_strings:?}"
    );
    assert!(
        log_strings.contains(&"inv:price_suffix:invalid_input"),
        "{log_strings:?}"
    );
    assert!(
        log_strings.contains(&"inv:slippage:invalid_slippage"),
        "{log_strings:?}"
    );
    assert!(
        log_strings.contains(&"inv:amend:invalid_argument"),
        "{log_strings:?}"
    );
    assert!(
        log_strings.contains(&"risk:order:risk_order_limit"),
        "{log_strings:?}"
    );
    assert!(
        log_strings.contains(&"risk:market:risk_market_limit"),
        "{log_strings:?}"
    );
}

#[test]
fn structured_unsupported_live_only_operations_fail_closed_across_paper_and_backtest() {
    let dir = TempDir::new().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir_all(&strat_dir).unwrap();
    fs::create_dir_all(dir.path().join("indicators")).unwrap();

    let strat_path = strat_dir.join("live_only_ops");
    velo_command::test_project::write_test_strategy_project(
        &strat_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;

export default VeloStrategy({
  on_quote(ctx) {
    if (ran) return;
    ran = true;

    for (const [label, fn] of [
      ["funding", () => ctx.query.funding({})],
      ["leverage", () => ctx.query.leverage()],
    ] as const) {
      try {
        fn();
        ctx.log("UNEXPECTED_" + label);
      } catch (e: any) {
        ctx.log(label + ":" + e.code);
      }
    }
  },
});
"#,
    )
    .unwrap();

    let expected_entries = ["funding:unsupported_query", "leverage:unsupported_query"];

    let parquet = dir.path().join("live_only.parquet");
    write_l2_parquet(
        &parquet,
        &[(1_000, "49999.0", "50000.0"), (2_000, "49999.0", "50000.0")],
    );

    // 1. Backtest (`velo strat bt run`)
    let bt_json = run_headless_backtest_json(&[
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        "1000",
        "--to",
        "2000",
        "--strategy",
        strat_path.to_str().unwrap(),
    ]);
    assert_eq!(bt_json["status"], "completed", "backtest: {bt_json}");
    let bt_logs: Vec<&str> = bt_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for entry in expected_entries {
        assert!(
            bt_logs.contains(&entry),
            "backtest missing {entry}: {bt_logs:?}"
        );
    }

    // 3. Paper (`velod --environment paper --offline`)
    let paper_daemon = E2eDaemon::spawn(Environment::Paper, &["--offline"], Some(dir.path()), &[]);
    paper_daemon.cli(&format!(
        "strat start \"{}\" --symbol btc",
        strat_path.display()
    ));
    let deadline = Instant::now() + WAIT;
    loop {
        let st = paper_daemon.cli("strat status live_only_ops");
        let paper_logs: Vec<String> = st["result"]["exchange"]["data"][0]["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str().map(ToOwned::to_owned))
            .collect();
        if expected_entries
            .iter()
            .all(|e| paper_logs.iter().any(|l| l == e))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "paper did not log all structured unsupported errors: {paper_logs:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    paper_daemon.stop();
}
