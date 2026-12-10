use super::execution_callbacks::{start, wait_logs, wait_venue};
use super::*;

#[tokio::test]
async fn an_order_lease_never_becomes_valid_again_after_reconnect() {
    use engine_dylib::hyperliquid::{OrderDenial, OrderGate, OrderGuard};

    let connection = OrderGate::new(OrderDenial::Disconnected);
    let recovery = OrderGate::new(OrderDenial::Recovering);
    connection.open(0);
    recovery.open(0);
    let stale = OrderGuard::acquire([connection.clone(), recovery.clone()]).unwrap();
    connection.close();
    recovery.close();
    connection.open(connection.state().generation);
    recovery.open(recovery.state().generation);
    assert_eq!(stale.check(), Err(OrderDenial::Disconnected));
    assert_eq!(stale.invalidated().await, OrderDenial::Disconnected);
    assert!(OrderGuard::acquire([connection, recovery]).is_ok());
}

#[tokio::test]
#[ignore = "loopback strategy test; build the standalone TS host first"]
async fn disconnected_orders_get_cli_and_strategy_receipts_without_replay() {
    let venue = MockVenue::with_state(VenueState {
        disconnect_scenario: true,
        ..VenueState::default()
    })
    .await;
    let market = MockMarket::start().await;
    let directory = TempDir::new().unwrap();
    let strategies = directory.path().join("strategies");
    fs::create_dir(&strategies).unwrap();
    fs::write(strategies.join("disconnect.ts"), r#"
      import { VeloStrategy } from "@velo/strategy-sdk";
      export default VeloStrategy({
        on_start(ctx) {
          const order = {side:"BUY", amount:"0.004", price:"45000"} as const;
          const first = ctx.trade.limit(order);
          const queued = ctx.trade.limit({...order, after:first});
          for (const [label, pending, id] of [["in-flight", first, 1], ["queued", queued, 2]] as const) {
            void pending.then(
              () => ctx.log(label + ":accepted"), error => {
                if (error.request_id !== id) throw new Error("Wrong original trade id");
                ctx.log(label + ":" + error.code);
              });
          }
        },
        on_quote(ctx, quote) {
          const label = { "45001.0":"offline", "45002.0":"reconciling", "45003.0":"recovered" }[quote.bid_price];
          if (label) ctx.trade.limit({side:"SELL", amount:"0.001", price:"45000", reduce_only:true}).then(
            () => ctx.log(label + ":accepted"), error => ctx.log(label + ":" + error.code));
        },
        on_order_event(ctx, event) {
          switch (event.type) {
            case "OrderDenied":
              if (!Object.isFrozen(event) || "venue_order_id" in event || !event.reason) {
                throw new Error("Bad local denial");
              }
              ctx.log("denied:" + event.client_order_id.split("-").at(-1));
              break;
            case "OrderRejected":
              throw new Error("Local denial reported as a venue rejection");
          }
        },
      });
    "#).unwrap();
    fs::write(
        strategies.join("market_loss.ts"),
        r#"
      export default {
        on_start(ctx) {
          ctx.trade.limit({side:"BUY", amount:"0.001", price:"45000"}).catch(
            error => ctx.log(error.code));
        },
        on_quote() {},
      };
    "#,
    )
    .unwrap();
    let namespace = format!("exec-disconnection-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut service = FixtureService::start_with_market(
        Environment::Testnet,
        &directory.path().join("orders.sqlite3"),
        &namespace,
        &venue,
        Some(market.address),
    );
    service.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;
    let run = start(&endpoint, directory.path(), "disconnect").await;
    wait_venue(&venue, |state| state.writes.len() == 1).await;
    let original = venue.state.lock().unwrap().writes[0].clone();

    venue.state.lock().unwrap().hold_reconnect = true;
    venue.private_frames.send(Message::Close(None)).unwrap();
    wait_connection(&endpoint, false).await;
    wait_logs(&endpoint, &run, "queued:execution_disconnected").await;
    wait_logs(&endpoint, &run, "denied:2").await;
    let cli = env::current_exe()
        .unwrap()
        .ancestors()
        .map(|directory| directory.join(format!("velo{}", env::consts::EXE_SUFFIX)))
        .find(|binary| binary.is_file())
        .expect("build velo-cli beside the standalone host");
    let denied = timeout(
        WAIT,
        Command::new(cli)
            .env("VELO_IPC_NAMESPACE", &namespace)
            .args(["--environment", "testnet", "--instrument", "BTC", ORDER])
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!denied.status.success());
    let stderr = String::from_utf8(denied.stderr).unwrap();
    assert!(
        stderr.contains("execution_disconnected") && stderr.contains("order was not sent"),
        "{stderr}"
    );
    for order in [
        ORDER,
        "limit sell 0.001 at 45000 reduce",
        "close",
        "close all",
        "amend 59 at 45100",
        "protect sl 44000 tp 46000",
    ] {
        assert_order_error(&endpoint, order, "execution_disconnected").await;
    }
    market.quote(1_700_000_001_001, "45001.0");
    wait_logs(&endpoint, &run, "offline:execution_disconnected").await;
    wait_logs(&endpoint, &run, "denied:3").await;
    let disconnected = wait_logs(&endpoint, &run, "in-flight:order_outcome_unknown").await;
    let logs = disconnected.as_array().unwrap();
    let queued = logs
        .iter()
        .position(|log| log == "queued:execution_disconnected")
        .unwrap();
    let in_flight = logs
        .iter()
        .position(|log| log == "in-flight:order_outcome_unknown")
        .unwrap();
    assert!(
        queued < in_flight,
        "Queued receipt waited for upstream: {logs:?}"
    );
    venue.wait_lookup(&original).await;
    assert_eq!(venue.state.lock().unwrap().writes, [original.as_str()]);

    venue.state.lock().unwrap().hold_reconnect = false;
    wait_connection(&endpoint, true).await;
    assert_order_error(&endpoint, ORDER, "execution_recovering").await;
    market.quote(1_700_000_001_002, "45002.0");
    wait_logs(&endpoint, &run, "reconciling:execution_recovering").await;
    wait_logs(&endpoint, &run, "denied:4").await;
    assert_eq!(venue.state.lock().unwrap().writes, [original.as_str()]);

    {
        let mut state = venue.state.lock().unwrap();
        state.lookup_visible = true;
        state.hold_reconnect = true;
    }
    venue.private_frames.send(Message::Close(None)).unwrap();
    wait_connection(&endpoint, false).await;
    venue.state.lock().unwrap().hold_reconnect = false;
    let ready = wait_for_state(&endpoint, "ready").await;
    assert_eq!(ready["pending_count"], 0);
    assert_eq!(venue.state.lock().unwrap().writes, [original.as_str()]);
    let new_cli = command(&endpoint, ORDER, Some("BTC")).await;
    assert_eq!(new_cli["event"], "command_result", "{new_cli}");
    market.quote(1_700_000_001_003, "45003.0");
    let logs = wait_logs(&endpoint, &run, "recovered:accepted").await;
    let denials: Vec<_> = logs
        .as_array()
        .unwrap()
        .iter()
        .map(|line| line.as_str().unwrap())
        .filter(|line| line.starts_with("denied:"))
        .collect();
    assert_eq!(denials, ["denied:2", "denied:3", "denied:4"], "{logs}");
    for label in [
        "queued:",
        "offline:",
        "reconciling:",
        "in-flight:",
        "recovered:",
    ] {
        assert_eq!(
            logs.as_array()
                .unwrap()
                .iter()
                .filter(|line| line.as_str().unwrap().starts_with(label))
                .count(),
            1,
            "{logs}"
        );
    }
    {
        let state = venue.state.lock().unwrap();
        assert_eq!(state.writes.len(), 3);
        assert_eq!(state.writes.iter().filter(|id| **id == original).count(), 1);
        assert!(state.lookups.len() >= 2 && state.lookups.iter().all(|id| id == &original));
    }

    market
        .hold
        .store(true, std::sync::atomic::Ordering::Relaxed);
    market.frames.send(Message::Close(None)).unwrap();
    timeout(WAIT, async {
        loop {
            let status = query(&endpoint, &format!("strat status {run}"), "strategy_runs").await;
            if status[0]["last_error"]
                .as_str()
                .is_some_and(|error| error.contains("disconnected"))
            {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("Market stream did not report disconnection");
    let market_loss = start(&endpoint, directory.path(), "market_loss").await;
    wait_logs(&endpoint, &market_loss, "strategy_market_disconnected").await;
    assert_eq!(venue.state.lock().unwrap().writes.len(), 3);
    let cli_without_feed = command(&endpoint, ORDER, Some("BTC")).await;
    assert_eq!(
        cli_without_feed["event"], "command_result",
        "{cli_without_feed}"
    );
    assert_eq!(venue.state.lock().unwrap().writes.len(), 4);

    drop(service.child.stdin.take());
    timeout(WAIT, async {
        while service.lines.next_line().await.unwrap().is_some() {}
        assert!(service.child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

pub(super) async fn wait_connection(endpoint: &Endpoint, connected: bool) {
    timeout(WAIT, async {
        loop {
            let status = query(endpoint, "query status", "recovery_status").await;
            if status["execution_connected"] == connected {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("Execution connection did not change state");
}

struct MockMarket {
    address: SocketAddr,
    frames: broadcast::Sender<Message>,
    hold: Arc<std::sync::atomic::AtomicBool>,
    task: JoinHandle<()>,
}

impl MockMarket {
    async fn start() -> Self {
        use std::sync::atomic::{AtomicBool, Ordering};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (frames, _) = broadcast::channel::<Message>(32);
        let outgoing = frames.clone();
        let hold = Arc::new(AtomicBool::new(false));
        let paused = hold.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                while paused.load(Ordering::Relaxed) {
                    sleep(POLL).await;
                }
                let mut socket = accept_async(stream).await.unwrap();
                let mut output = outgoing.subscribe();
                loop {
                    tokio::select! {
                        outgoing = output.recv() => {
                            let frame = outgoing.unwrap();
                            let closing = frame.is_close();
                            if socket.send(frame).await.is_err() || closing { break; }
                        }
                        incoming = socket.next() => {
                            let Some(Ok(Message::Text(text))) = incoming else { break };
                            let request: Value = serde_json::from_str(text.as_str()).unwrap();
                            let reply = if request["method"] == "ping" {
                                json!({"channel": "pong"})
                            } else {
                                json!({"channel": "subscriptionResponse", "data": request})
                            };
                            if socket.send(Message::Text(reply.to_string().into())).await.is_err() { break; }
                            // A fresh quote confirms the production market stream after subscribing.
                            if request["subscription"]["type"] == "bbo"
                                && socket.send(quote_frame(1_700_000_001_000, "44999.0")).await.is_err()
                            { break; }
                        }
                    }
                }
            }
        });
        Self {
            address,
            frames,
            hold,
            task,
        }
    }

    fn quote(&self, time: u64, bid: &str) {
        self.frames.send(quote_frame(time, bid)).unwrap();
    }
}

impl Drop for MockMarket {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn quote_frame(time: u64, bid: &str) -> Message {
    Message::Text(
        json!({"channel": "bbo", "data": {"coin": "BTC", "time": time,
            "bbo": [{"px":bid, "sz":"1.0", "n":1}, {"px":"45004.0", "sz":"1.0", "n":1}]
        }})
        .to_string()
        .into(),
    )
}
