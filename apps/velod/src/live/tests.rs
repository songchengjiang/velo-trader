use std::{
    env,
    net::SocketAddr,
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{
    ipc::{Endpoint, LocalListener, connect, read_frame, write_frame},
    protocol::{Environment, Reply, Request},
};

use super::LiveExecution;
use crate::{journal::Journal, reporting::Reporter};

const WAIT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(25);
const JOURNAL_ENV: &str = "VELO_RECOVERY_FIXTURE_JOURNAL";
const NAMESPACE_ENV: &str = "VELO_RECOVERY_FIXTURE_NAMESPACE";
const WS_ENV: &str = "VELO_RECOVERY_FIXTURE_WS";
const INFO_ENV: &str = "VELO_RECOVERY_FIXTURE_INFO";
const ORDER_ID: u64 = 59;
const TRADE_ID: u64 = 91;
const ORDER: &str = "limit buy 0.004 at 45000";

#[tokio::test]
async fn venue_accepts_then_lost_ack_is_reconciled_after_process_restart() {
    let venue = MockVenue::start().await;
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let namespace = format!("stage06-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut first = FixtureService::start(&journal, &namespace, &venue);
    first.event("fixture_ready").await;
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

    let mut second = FixtureService::start(&journal, &namespace, &venue);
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
    assert_eq!(verified["order"]["oid"], ORDER_ID);
    assert_eq!(verified["status"], "filled");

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
    assert_eq!(facts, (1, 1, 1));
}

#[tokio::test]
#[ignore = "started as a subprocess by the stage 06 recovery test"]
async fn fixture_process() {
    let journal_file = env::var_os(JOURNAL_ENV).expect("fixture journal path");
    let namespace = env::var(NAMESPACE_ENV).unwrap();
    let ws = env::var(WS_ENV).unwrap().parse().unwrap();
    let info = env::var(INFO_ENV).unwrap().parse().unwrap();
    let (execution, events, markets) =
        engine_dylib::hyperliquid::TestnetExecution::connect_recovery_fixture(ws, info)
            .await
            .unwrap();
    let journal = Journal::open(Path::new(&journal_file), execution.account_address()).unwrap();
    let markets = Arc::new(markets);
    let reporter = Reporter::start().unwrap();
    let reports = reporter.sender();
    let execution =
        LiveExecution::start(execution, events, journal, reports.clone(), markets.clone());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let shutdown = crate::watch_stdin_eof().unwrap();
    crate::reporting::report(&json!({"event":"fixture_ready"})).unwrap();
    crate::local::run(
        listener,
        async { shutdown.await.map_err(std::io::Error::other)? },
        None,
        Some(execution),
        Some(markets),
        reports,
    )
    .await
    .unwrap();
}

async fn command(endpoint: &Endpoint, expression: &str, instrument: Option<&str>) -> Value {
    timeout(WAIT, async {
        let mut stream = connect(endpoint).await.unwrap();
        write_frame(
            &mut stream,
            &Request {
                expression: expression.to_string(),
                instrument: instrument.map(str::to_owned),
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
    let mut value = command(endpoint, expression, None).await;
    assert_eq!(value["event"], "command_result", "{expression}: {value}");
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

struct FixtureService {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

impl FixtureService {
    fn start(journal: &Path, namespace: &str, venue: &MockVenue) -> Self {
        let mut child = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "live::tests::fixture_process",
                "--ignored",
                "--nocapture",
            ])
            .env(JOURNAL_ENV, journal)
            .env(NAMESPACE_ENV, namespace)
            .env(WS_ENV, venue.websocket.to_string())
            .env(INFO_ENV, venue.info.to_string())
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
}

struct MockVenue {
    websocket: SocketAddr,
    info: SocketAddr,
    state: Arc<Mutex<VenueState>>,
    tasks: [JoinHandle<()>; 2],
}

impl MockVenue {
    async fn start() -> Self {
        let websocket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let info = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let state = Arc::new(Mutex::new(VenueState::default()));
        Self {
            websocket: websocket.local_addr().unwrap(),
            info: info.local_addr().unwrap(),
            tasks: [
                tokio::spawn(serve_websocket(websocket, state.clone())),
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

async fn serve_websocket(listener: TcpListener, state: Arc<Mutex<VenueState>>) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        state.lock().unwrap().connections += 1;
        while let Some(Ok(message)) = socket.next().await {
            let Message::Text(text) = message else {
                continue;
            };
            let request: Value = serde_json::from_str(text.as_str()).unwrap();
            if request["method"] == "ping" {
                socket
                    .send(Message::Text(json!({"channel":"pong"}).to_string().into()))
                    .await
                    .unwrap();
                continue;
            }
            assert_eq!(request["method"], "post");
            let action = &request["request"]["payload"]["action"];
            assert!(request["request"]["payload"]["signature"]["r"].is_string());
            assert_eq!(action["type"], "order");
            let orders = action["orders"].as_array().unwrap();
            assert_eq!(orders.len(), 1);
            assert_eq!(orders[0]["a"], 0);
            assert_eq!(orders[0]["b"], true);
            assert_eq!(orders[0]["s"], "0.004");
            assert_eq!(orders[0]["p"], "45000");
            // The venue keeps the order and deliberately never sends the acknowledgment.
            state
                .lock()
                .unwrap()
                .writes
                .push(orders[0]["c"].as_str().unwrap().to_owned());
        }
        state.lock().unwrap().disconnected += 1;
    }
}

async fn serve_info(listener: TcpListener, state: Arc<Mutex<VenueState>>) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let request = read_request(stream).await;
        let (mut stream, request) = request;
        let reply = {
            let mut state = state.lock().unwrap();
            match request["type"].as_str() {
                Some("orderStatus") => {
                    let cloid = request["oid"].as_str().unwrap().to_owned();
                    let found = state.lookup_visible && state.writes.contains(&cloid);
                    state.lookups.push(cloid.clone());
                    if found {
                        json!({"status": "order", "order": {
                            "order": {
                                "coin": "BTC", "side": "B", "oid": ORDER_ID, "limitPx": "45000",
                                "sz": "0", "origSz": "0.004", "timestamp": 1700000000000_u64,
                                "cloid": cloid, "reduceOnly": false, "tif": "Gtc", "orderType": "Limit"
                            },
                            "status": "filled", "statusTimestamp": 1700000001000_u64
                        }})
                    } else {
                        json!({"status":"unknownOid"})
                    }
                }
                Some("userFills") if state.lookup_visible => json!([{
                    "coin": "BTC", "time": 1700000001000_u64, "oid": ORDER_ID, "tid": TRADE_ID,
                    "side": "B", "px": "45000", "sz": "0.004", "startPosition": "0",
                    "dir": "Open Long", "closedPnl": "0", "fee": "0.01", "feeToken": "USDC",
                    "hash": "0x0000000000000000000000000000000000000000000000000000000000000000",
                    "crossed": false
                }]),
                Some("userFills") => json!([]),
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

async fn read_request(stream: TcpStream) -> (TcpStream, Value) {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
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
    (stream.into_inner(), serde_json::from_slice(&body).unwrap())
}
