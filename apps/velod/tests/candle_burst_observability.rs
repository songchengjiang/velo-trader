//! End-to-end loopback regression tests for closed-candle bursts and backpressure drop
//! observability across Hyperliquid WS -> Nautilus LiveNode -> VeloStrategyBridge ->
//! VeloStrategySupervisor -> velo-backtest -> TS `on_bar` -> `velo` CLI `strat status`.

use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Notify, mpsc},
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{
        CommandResult, ControlRequest, Environment, ExchangeResult, IpcRequest, Reply, Request,
    },
    strategy::{StrategyState, StrategyStatus},
};

const MINUTE_MS: u64 = 60_000;
const WAIT: Duration = Duration::from_secs(20);
const LIVE_BAR_QUEUE_CAPACITY: usize = 4_096;
static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

fn velod_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velod"))
}

fn velo_cli_bin() -> PathBuf {
    let velod = velod_bin();
    let candidate = velod.with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
    assert!(
        candidate.is_file(),
        "velo binary not found next to velod at {}",
        candidate.display()
    );
    candidate
}

fn burst_start_ms(count: usize) -> u64 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_millis() as u64;
    // Leave time for the recovery bar to close and pass the publication grace.
    (now_ms / MINUTE_MS - count as u64 - 2) * MINUTE_MS
}

fn candle_frame(open_ms: u64, close_px: u64) -> String {
    json!({
        "channel": "candle",
        "data": {
            "t": open_ms,
            "T": open_ms + MINUTE_MS - 1,
            "s": "BTC",
            "i": "1m",
            "o": format!("{}.0", close_px - 1),
            "h": format!("{}.0", close_px + 1),
            "l": format!("{}.0", close_px - 2),
            "c": format!("{close_px}.0"),
            "v": "1.23456",
            "n": 3
        }
    })
    .to_string()
}

struct CandleVenue {
    http_addr: SocketAddr,
    ws_addr: SocketAddr,
    ws_sender: Arc<Mutex<Option<mpsc::UnboundedSender<Vec<String>>>>>,
    subscribed: Arc<Notify>,
    bar_sources: mpsc::UnboundedReceiver<(String, String)>,
    http_task: tokio::task::JoinHandle<()>,
    ws_task: tokio::task::JoinHandle<()>,
}

impl CandleVenue {
    async fn start() -> Self {
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let http_task = tokio::spawn(async move {
            let btc = json!({
                "name": "BTC",
                "szDecimals": 5,
                "maxLeverage": 40,
                "onlyIsolated": false
            });
            let meta = json!({
                "universe": [btc],
                "marginTables": [],
                "collateralToken": 0
            });
            let spot = json!({
                "tokens": [{
                    "name": "USDC",
                    "index": 0,
                    "szDecimals": 8,
                    "weiDecimals": 8,
                    "tokenId": "0x00000000000000000000000000000000",
                    "isCanonical": true
                }],
                "universe": []
            });
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let meta = meta.clone();
                let spot = spot.clone();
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
                    let req: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
                    let resp = match req.get("type").and_then(Value::as_str).unwrap_or("") {
                        "allPerpMetas" => json!([meta]),
                        "meta" => meta,
                        "perpDexs" => json!([null]),
                        "spotMeta" => spot,
                        "outcomeMeta" => json!({ "outcomes": [], "questions": [] }),
                        "metaAndAssetCtxs" => json!([
                            meta,
                            [{
                                "funding": "0",
                                "openInterest": "1",
                                "prevDayPx": "100.0",
                                "dayNtlVlm": "100",
                                "premium": "0",
                                "oraclePx": "100.0",
                                "markPx": "100.0",
                                "midPx": "100.0",
                                "impactPxs": null
                            }]
                        ]),
                        "spotMetaAndAssetCtxs" => json!([spot, []]),
                        "allMids" => json!({ "BTC": "100.0" }),
                        _ => json!({}),
                    };
                    let body = serde_json::to_vec(&resp).unwrap();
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

        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        let ws_sender: Arc<Mutex<Option<mpsc::UnboundedSender<Vec<String>>>>> =
            Arc::new(Mutex::new(None));
        let subscribed = Arc::new(Notify::new());
        let ws_sender_bg = Arc::clone(&ws_sender);
        let subscribed_bg = Arc::clone(&subscribed);
        let (source_tx, bar_sources) = mpsc::unbounded_channel();

        let ws_task = tokio::spawn(async move {
            while let Ok((stream, _)) = ws_listener.accept().await {
                let ws_sender_conn = Arc::clone(&ws_sender_bg);
                let subscribed_conn = Arc::clone(&subscribed_bg);
                let source_tx = source_tx.clone();
                tokio::spawn(async move {
                    let Ok(ws) = accept_async(stream).await else {
                        return;
                    };
                    let (mut sink, mut source) = ws.split();
                    let (push_tx, mut push_rx) = mpsc::unbounded_channel::<Vec<String>>();

                    'connection: loop {
                        tokio::select! {
                            Some(batch) = push_rx.recv() => {
                                for frame in batch {
                                    if sink.send(Message::Text(frame.into())).await.is_err() {
                                        break 'connection;
                                    }
                                }
                            }
                            msg = source.next() => {
                                let Some(Ok(msg)) = msg else { break; };
                                match msg {
                                    Message::Text(text) => {
                                        let Ok(val) = serde_json::from_str::<Value>(&text) else {
                                            continue;
                                        };
                                        let method = val.get("method").and_then(Value::as_str).unwrap_or("");
                                        if method == "ping" {
                                            let _ = sink
                                                .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                                                .await;
                                            continue;
                                        }
                                        let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                                        let ack = json!({
                                            "channel": "subscriptionResponse",
                                            "data": {
                                                "method": method,
                                                "subscription": sub
                                            }
                                        });
                                        if sink.send(Message::Text(ack.to_string().into())).await.is_err() {
                                            break;
                                        }
                                        let feed = sub.get("type").and_then(Value::as_str).unwrap_or("");
                                        let coin = sub.get("coin").and_then(Value::as_str).unwrap_or("");
                                        let interval = sub.get("interval").and_then(Value::as_str).unwrap_or("");
                                        if coin == "BTC" && matches!(feed, "trades" | "candle") {
                                            let _ = source_tx.send((method.to_owned(), feed.to_owned()));
                                        }
                                        if feed == "candle" && coin == "BTC" && interval == "1m" {
                                            if method == "subscribe" {
                                                *ws_sender_conn.lock().unwrap() = Some(push_tx.clone());
                                                // The test can start waiting after the subscription arrives.
                                                subscribed_conn.notify_one();
                                            } else if method == "unsubscribe" {
                                                let mut sender = ws_sender_conn.lock().unwrap();
                                                if sender.as_ref().is_some_and(|tx| tx.same_channel(&push_tx)) {
                                                    *sender = None;
                                                }
                                            }
                                        }
                                    }
                                    Message::Ping(p) => {
                                        let _ = sink.send(Message::Pong(p)).await;
                                    }
                                    Message::Close(_) => break,
                                    _ => {}
                                }
                            }
                        }
                    }
                    let mut sender = ws_sender_conn.lock().unwrap();
                    if sender.as_ref().is_some_and(|tx| tx.same_channel(&push_tx)) {
                        *sender = None;
                    }
                });
            }
        });

        Self {
            http_addr,
            ws_addr,
            ws_sender,
            subscribed,
            bar_sources,
            http_task,
            ws_task,
        }
    }

    async fn expect_source(&mut self, action: &str, feed: &str) {
        let (method, channel) = timeout(WAIT, self.bar_sources.recv())
            .await
            .expect("timed out waiting for candle or trade subscription")
            .expect("test venue closed");
        assert_eq!((method.as_str(), channel.as_str()), (action, feed));
    }

    async fn wait_candle_subscribed(&self) {
        timeout(WAIT, async {
            loop {
                if self.ws_sender.lock().unwrap().is_some() {
                    return;
                }
                self.subscribed.notified().await;
            }
        })
        .await
        .expect("timed out waiting for candle WS subscription");
    }

    fn send_burst(&self, frames: Vec<String>) {
        let tx = self
            .ws_sender
            .lock()
            .unwrap()
            .clone()
            .expect("candle WS subscription must be active");
        tx.send(frames).expect("send candle burst to WS task");
    }
}

impl Drop for CandleVenue {
    fn drop(&mut self) {
        self.http_task.abort();
        self.ws_task.abort();
    }
}

struct RunningTestnetVelod {
    namespace: String,
    workdir: PathBuf,
    data_dir: PathBuf,
    child: Child,
    _tempdir: tempfile::TempDir,
}

impl RunningTestnetVelod {
    fn spawn(tag: &str, venue: &CandleVenue) -> Self {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let workdir = tempdir.path().join("workspace");
        let data_dir = tempdir.path().join("data");
        fs::create_dir_all(workdir.join("strategies")).expect("strategies dir");
        fs::create_dir_all(&data_dir).expect("data dir");

        let seq = NEXT_NS.fetch_add(1, Ordering::Relaxed);
        let namespace = format!("velo-candle-burst-{tag}-{}-{seq}", std::process::id());

        let mut cmd = Command::new(velod_bin());
        cmd.args(["--environment", "testnet"])
            .current_dir(&workdir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .env("VELO_IPC_NAMESPACE", &namespace)
            .env("VELO_DATA_DIR", &data_dir)
            .env(
                "VELO_TESTNET_HTTP_URL",
                format!("http://{}/info", venue.http_addr),
            )
            .env("VELO_TESTNET_WS_URL", format!("ws://{}/ws", venue.ws_addr))
            .env_remove("HYPERLIQUID_TESTNET_PK")
            .env_remove("HYPERLIQUID_ACCOUNT_ADDRESS")
            .env_remove("HYPERLIQUID_MAINNET_PK");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        let mut child = cmd.spawn().expect("spawn velod");
        let stdout = child.stdout.take().expect("velod stdout");
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let reader = BufReader::new(stdout);
            let mut notified = false;
            for line in reader.lines().map_while(Result::ok) {
                if !notified && line.contains("\"process_ready\"") {
                    notified = true;
                    let _ = ready_tx.send(Ok(()));
                }
            }
            if !notified {
                let _ = ready_tx.send(Err("velod stdout closed before process_ready"));
            }
        });

        match ready_rx.recv_timeout(WAIT) {
            Ok(Ok(())) => {}
            other => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("velod did not become ready: {other:?}");
            }
        }

        Self {
            namespace,
            workdir,
            data_dir,
            child,
            _tempdir: tempdir,
        }
    }

    fn write_strategy(&self, name: &str, source: &str) {
        velo_command::test_project::write_test_strategy_project(
            self.workdir.join("strategies").join(name),
            source,
        )
        .expect("write strategy");
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::with_namespace(Environment::Testnet, &self.namespace).expect("endpoint")
    }

    async fn send_command(&self, raw: &str) -> Result<CommandResult, String> {
        let mut conn = connect(&self.endpoint())
            .await
            .map_err(|e| format!("connect failed: {e}"))?;
        let mut command = velo_command::command::Command::parse_repl(raw)
            .map_err(|e| format!("parse failed: {}", e.message))?;
        velo_command::test_project::bind_start(&mut command, &self.workdir.join("strategies"));
        let req = IpcRequest::Command(Request {
            command,
            instrument: None,
            project_scoped: false,
        });
        write_frame(&mut conn, &req)
            .await
            .map_err(|e| format!("write failed: {e}"))?;
        let reply: Reply = timeout(WAIT, read_frame(&mut conn))
            .await
            .map_err(|_| "IPC reply timed out".to_owned())?
            .map_err(|e| format!("read failed: {e}"))?
            .ok_or_else(|| "IPC closed".to_owned())?;
        match reply {
            Reply::CommandResult { result, .. } => Ok(result),
            Reply::CommandError { error } => Err(format!("{}: {}", error.code, error.message)),
            other => Err(format!("unexpected reply: {other:?}")),
        }
    }

    async fn send_runs(&self, raw: &str) -> Vec<StrategyStatus> {
        let res = self
            .send_command(raw)
            .await
            .unwrap_or_else(|e| panic!("command `{raw}` failed: {e}"));
        let Some(ExchangeResult::StrategyRuns(runs)) = res.exchange else {
            panic!("expected StrategyRuns for `{raw}`, got {:?}", res.exchange);
        };
        runs
    }

    async fn wait_status(
        &self,
        run_id: &str,
        pred: impl Fn(&StrategyStatus) -> bool,
    ) -> StrategyStatus {
        let deadline = Instant::now() + WAIT;
        loop {
            let runs = self.send_runs(&format!("strat status {run_id}")).await;
            let status = runs
                .into_iter()
                .find(|r| r.run_id == run_id)
                .unwrap_or_else(|| panic!("run {run_id} missing from strat status"));
            if pred(&status) {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for status predicate on {run_id}; last status: {status:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn run_cli(&self, args: &[&str]) -> String {
        let mut cmd = Command::new(velo_cli_bin());
        cmd.args(["--environment", "testnet"])
            .args(args)
            .current_dir(&self.workdir)
            .stdin(Stdio::null())
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("VELO_DATA_DIR", &self.data_dir)
            .env("VELO_ALIASES_FILE", self.workdir.join("aliases.json"));
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        let output = cmd.output().expect("run velo cli");
        assert!(
            output.status.success(),
            "velo cli failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    async fn shutdown(mut self) {
        if let Ok(mut conn) = connect(&self.endpoint()).await {
            let _ = write_frame(&mut conn, &IpcRequest::Control(ControlRequest::Shutdown)).await;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for RunningTestnetVelod {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

const CANDLE_PERF_TS: &str = r#"import { VeloStrategy } from "@velo/strategy-sdk";
let count = 0;
let firstTs = 0;
let lastTs = 0;
let gaps = 0;
export default VeloStrategy({
  on_bar(ctx, b) {
    if (count === 0) {
      firstTs = b.ts_event;
    }
    count++;
    if (lastTs && b.ts_event - lastTs !== 60000) {
      gaps++;
    }
    lastTs = b.ts_event;
  },
  on_stop(ctx) {
    ctx.log("BAR_PERF " + JSON.stringify({ count, firstTs, lastTs, gaps }));
  },
});
"#;

fn parse_bar_perf(logs: &[String]) -> Value {
    let line = logs
        .iter()
        .find_map(|entry| entry.strip_prefix("BAR_PERF "))
        .unwrap_or_else(|| panic!("missing BAR_PERF log in {logs:?}"));
    serde_json::from_str(line).expect("parse BAR_PERF json")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn project_restart_uses_explicit_bar_source_and_subscription() {
    let mut venue = CandleVenue::start().await;
    let daemon = RunningTestnetVelod::spawn("internal", &venue);
    daemon.write_strategy("candle_perf", CANDLE_PERF_TS);
    let target = "candle_perf";
    for (args, feed) in [
        (" --symbol BTC --candle 1m --bar-source internal", "trades"),
        (" --symbol BTC --candle 1m --bar-source internal", "trades"),
        (" --symbol BTC --candle 1m --bar-source auto", "candle"),
    ] {
        let cmd = format!("strat start {target}{args}");
        let run_id = daemon.send_runs(&cmd).await[0].run_id.clone();
        let running = daemon
            .wait_status(&run_id, |st| st.state == StrategyState::Running)
            .await;
        assert_eq!(running.candle_interval.as_deref(), Some("1m"));
        venue.expect_source("subscribe", feed).await;
        let stopped = daemon.send_runs(&format!("strat stop {run_id}")).await;
        assert_eq!(stopped[0].state, StrategyState::Stopped);
        venue.expect_source("unsubscribe", feed).await;
    }
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn candle_burst_delivers_1000_closed_bars_without_gaps_or_drops() {
    let venue = CandleVenue::start().await;
    let daemon = RunningTestnetVelod::spawn("burst1000", &venue);
    daemon.write_strategy("candle_perf", CANDLE_PERF_TS);

    let started = daemon
        .send_runs("strat start candle_perf --candle 1m --symbol BTC")
        .await;
    let run_id = started[0].run_id.clone();
    let running = daemon
        .wait_status(&run_id, |st| st.state == StrategyState::Running)
        .await;
    assert_eq!(running.candle_interval.as_deref(), Some("1m"));
    venue.wait_candle_subscribed().await;

    let expected_bars = 1_000usize;
    let base_ms = burst_start_ms(expected_bars);
    let frames: Vec<String> = (0..expected_bars)
        .map(|i| candle_frame(base_ms + (i as u64) * MINUTE_MS, 100 + (i as u64 % 101)))
        .collect();
    venue.send_burst(frames);

    let delivered = daemon
        .wait_status(&run_id, |st| st.bars_processed >= expected_bars as u64)
        .await;
    assert_eq!(delivered.bars_processed, expected_bars as u64);
    assert_eq!(delivered.bars_dropped, 0);
    assert_eq!(delivered.market_events_dropped, 0);
    let metrics = delivered.metrics.as_ref().expect("live run metrics");
    assert!(metrics.queue_high_water > 0);
    assert!(metrics.latency["queue"].count >= expected_bars as u64);
    assert!(metrics.latency["callback"].count >= expected_bars as u64);

    let stopped = daemon.send_runs(&format!("strat stop {run_id}")).await;
    assert_eq!(stopped[0].state, StrategyState::Stopped);
    assert_eq!(stopped[0].bars_processed, expected_bars as u64);
    assert_eq!(stopped[0].bars_dropped, 0);
    assert_eq!(stopped[0].market_events_dropped, 0);

    let perf = parse_bar_perf(&stopped[0].recent_logs);
    assert_eq!(perf["count"], expected_bars);
    assert_eq!(perf["gaps"], 0);
    assert_eq!(perf["firstTs"], base_ms + MINUTE_MS);
    assert_eq!(perf["lastTs"], base_ms + (expected_bars as u64) * MINUTE_MS);

    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn candle_backpressure_overflow_reports_exact_drops_in_status_and_cli() {
    let venue = CandleVenue::start().await;
    let daemon = RunningTestnetVelod::spawn("overflow", &venue);
    daemon.write_strategy("candle_perf", CANDLE_PERF_TS);

    let started = daemon
        .send_runs("strat start candle_perf --candle 1m --symbol BTC")
        .await;
    let run_id = started[0].run_id.clone();
    daemon
        .wait_status(&run_id, |st| st.state == StrategyState::Running)
        .await;
    venue.wait_candle_subscribed().await;

    // Pause the strategy so its dedicated bounded bar queue fills without draining, forcing
    // deterministic congestion shedding without blocking LiveNode.
    let paused = daemon.send_runs(&format!("strat pause {run_id}")).await;
    assert_eq!(paused[0].state, StrategyState::Paused);

    let overflow_bars = 24usize;
    let total_closed_bars = LIVE_BAR_QUEUE_CAPACITY + overflow_bars;
    let base_ms = burst_start_ms(total_closed_bars);
    let frames: Vec<String> = (0..total_closed_bars)
        .map(|i| candle_frame(base_ms + (i as u64) * MINUTE_MS, 100 + (i as u64 % 101)))
        .collect();
    venue.send_burst(frames);

    // Drops must be immediately observable in `strat status` even while paused/stalled!
    let dropped_status = daemon
        .wait_status(&run_id, |st| st.bars_dropped >= overflow_bars as u64)
        .await;
    assert_eq!(dropped_status.state, StrategyState::Paused);
    assert_eq!(dropped_status.bars_processed, 0);
    assert_eq!(dropped_status.bars_dropped, overflow_bars as u64);
    assert_eq!(dropped_status.market_events_dropped, overflow_bars as u64);

    // Verify the human CLI table and the structured IPC status surface exact drop counts.
    let status_cmd = format!("strat status {run_id}");
    let table_out = daemon.run_cli(&[&status_cmd]);
    assert!(
        table_out.contains("dropped=24 (24 bars)"),
        "expected `dropped=24 (24 bars)` in CLI output:\n{table_out}"
    );

    let status_json = serde_json::to_value(&dropped_status).expect("serialize StrategyStatus");
    assert_eq!(status_json["bars_dropped"], overflow_bars);
    assert_eq!(status_json["market_events_dropped"], overflow_bars);

    // Resuming drains all queued bars cleanly while preserving cumulative drop telemetry.
    let resumed = daemon.send_runs(&format!("strat resume {run_id}")).await;
    assert_eq!(resumed[0].state, StrategyState::Running);
    let drained = daemon
        .wait_status(&run_id, |st| {
            st.bars_processed >= LIVE_BAR_QUEUE_CAPACITY as u64
        })
        .await;
    assert_eq!(drained.bars_processed, LIVE_BAR_QUEUE_CAPACITY as u64);
    assert_eq!(drained.bars_dropped, overflow_bars as u64);
    assert_eq!(drained.market_events_dropped, overflow_bars as u64);

    // Send the next closed candle after the backlog has drained.
    let recovery_bar_ms = base_ms + total_closed_bars as u64 * MINUTE_MS;
    venue.send_burst(vec![candle_frame(recovery_bar_ms, 100)]);
    let expected_processed = LIVE_BAR_QUEUE_CAPACITY + 1;
    let recovered = daemon
        .wait_status(&run_id, |st| st.bars_processed >= expected_processed as u64)
        .await;
    assert_eq!(recovered.bars_processed, expected_processed as u64);
    assert_eq!(recovered.bars_dropped, overflow_bars as u64);
    assert_eq!(recovered.market_events_dropped, overflow_bars as u64);

    let stopped = daemon.send_runs(&format!("strat stop {run_id}")).await;
    assert_eq!(stopped[0].state, StrategyState::Stopped);
    assert_eq!(stopped[0].bars_processed, expected_processed as u64);
    assert_eq!(stopped[0].bars_dropped, overflow_bars as u64);
    assert_eq!(stopped[0].market_events_dropped, overflow_bars as u64);
    let perf = parse_bar_perf(&stopped[0].recent_logs);
    assert_eq!(perf["count"], expected_processed);
    assert_eq!(perf["gaps"], 1);
    assert_eq!(perf["lastTs"], recovery_bar_ms + MINUTE_MS);

    daemon.shutdown().await;
}
