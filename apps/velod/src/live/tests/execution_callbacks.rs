use super::*;

#[tokio::test]
#[ignore = "loopback strategy test; build the standalone TS host first"]
async fn private_websocket_events_reach_only_the_owning_typescript_strategy() {
    let venue = MockVenue::with_state(VenueState {
        strategy_execution: true,
        ..VenueState::default()
    })
    .await;
    let workdir = TempDir::new().unwrap();
    let strategies = workdir.path().join("strategies");
    fs::create_dir(&strategies).unwrap();
    fs::write(
        strategies.join("execution.ts"),
        include_str!("../../../tests/fixtures/execution_callbacks.ts"),
    )
    .unwrap();
    fs::write(
        strategies.join("observer.ts"),
        r#"
        export default {
          on_order_event() { throw new Error("Order event reached a different strategy"); },
          on_position_event() { throw new Error("Position event reached a different strategy"); },
        };
        "#,
    )
    .unwrap();
    let namespace = format!("execution-callbacks-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut service = FixtureService::start(
        Environment::Testnet,
        &workdir.path().join("orders.sqlite3"),
        &namespace,
        &venue,
    );
    service.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;
    let observer_id = start(&endpoint, workdir.path(), "observer").await;
    let run_id = start(&endpoint, workdir.path(), "execution").await;

    wait_venue(&venue, |state| {
        state.private_subscriptions == 1 && state.writes.len() == 1
    })
    .await;
    let cloid = venue.state.lock().unwrap().writes[0].clone();
    let mut first = fixture_fill("BTC", PREVIEW_ORDER_ID, 2, "45000", "0.001");
    first["time"] = json!(1_700_000_001_002_u64);
    let mut wrong_instrument = first.clone();
    wrong_instrument["coin"] = json!("ETH");
    wrong_instrument["cloid"] = json!(&cloid);
    // The real fill has only the venue ID. It must wait until the order update links the CLOID.
    send(
        &venue,
        json!({
            "channel": "user",
            "data": {"fills": [wrong_instrument, first.clone(),
                fixture_fill("BTC", 999, 3, "45000", "0.001")]}
        }),
    );
    let mut order = fixture_order("BTC", PREVIEW_ORDER_ID, "45200", "0.004");
    order["cloid"] = json!(&cloid);
    order["sz"] = json!("0.003");
    order["triggerPx"] = json!("45100");
    order["isMarket"] = json!(false);
    order["tpsl"] = json!("sl");
    let open = fixture_order_status(order.clone(), "open");
    let mut triggered = fixture_order_status(order.clone(), "triggered");
    triggered["statusTimestamp"] = json!(1_700_000_001_002_u64);
    send(
        &venue,
        json!({"channel": "orderUpdates", "data": [open.clone(), triggered]}),
    );
    wait_logs(&endpoint, &run_id, "PositionOpened").await;
    let id = venue.state.lock().unwrap().withheld_post.unwrap();
    send(
        &venue,
        json!({
            "channel": "post",
            "data": {"id": id, "response": {"type": "action", "payload": {"status": "ok",
                "response": {"type": "order", "data": {"statuses": [{"resting": {"oid": PREVIEW_ORDER_ID}}]}}
            }}}
        }),
    );

    let mut canceled = fixture_order_status(order, "canceled");
    canceled["statusTimestamp"] = json!(1_700_000_001_004_u64);
    canceled["order"]["sz"] = json!("0.001");
    send(
        &venue,
        json!({"channel": "orderUpdates", "data": [canceled.clone(), open.clone()]}),
    );
    let mut second = fixture_fill("BTC", PREVIEW_ORDER_ID, 4, "45000", "0.002");
    second["time"] = json!(1_700_000_001_003_u64);
    second["startPosition"] = json!("0.001");
    send(
        &venue,
        json!({"channel": "user", "data": {"fills": [second.clone()]}}),
    );
    wait_logs(&endpoint, &run_id, "OrderCanceled").await;
    wait_logs(&endpoint, &run_id, "OrderRejected").await;

    venue.private_frames.send(Message::Close(None)).unwrap();
    wait_venue(&venue, |state| {
        state.connections >= 2 && state.private_subscriptions >= 2
    })
    .await;

    // Different transport IDs force the repeats through adapter dedup to the journal.
    first["tid"] = json!(5);
    second["tid"] = json!(6);
    let mut close = fixture_fill("BTC", PREVIEW_ORDER_ID + 1, 7, "45000", "0.003");
    close["side"] = json!("A");
    close["dir"] = json!("Close Long");
    close["time"] = json!(1_700_000_001_005_u64);
    close["startPosition"] = json!("0.003");
    send(
        &venue,
        json!({"channel": "orderUpdates", "data": [canceled, open]}),
    );
    send(
        &venue,
        json!({"channel": "user", "data": {"fills": [first, second, close]}}),
    );

    let logs = wait_logs(&endpoint, &run_id, "PositionClosed").await;
    assert_eq!(
        logs,
        json!([
            "OrderAccepted",
            "OrderFilled 0.001",
            "PositionOpened",
            "OrderTriggered",
            "OrderFilled 0.002",
            "PositionChanged",
            "OrderCanceled",
            "OrderAccepted",
            "OrderRejected",
            "OrderFilled 0.003",
            "PositionClosed"
        ])
    );
    let observer = query(
        &endpoint,
        &format!("strat status {observer_id}"),
        "strategy_runs",
    )
    .await;
    assert_eq!(observer[0]["state"], "running", "{observer}");
    assert_eq!(observer[0]["recent_logs"], json!([]));
    drop(service.child.stdin.take());
    timeout(WAIT, async {
        // Polling IPC can fill the child's report pipe. Drain it before libtest exits.
        while service.lines.next_line().await.unwrap().is_some() {}
        assert!(service.child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

pub(super) async fn start(endpoint: &Endpoint, workdir: &Path, strategy: &str) -> String {
    let run_id = timeout(WAIT, async {
        let mut stream = connect(endpoint).await.unwrap();
        write_frame(
            &mut stream,
            &Request {
                expression: format!("strat start {strategy} for btc"),
                instrument: None,
                workdir: Some(workdir.to_path_buf()),
            },
        )
        .await
        .unwrap();
        let reply: Reply = read_frame(&mut stream).await.unwrap().unwrap();
        let reply = serde_json::to_value(reply).unwrap();
        let run = &reply["result"]["exchange"]["data"][0];
        run["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{reply}"))
            .to_owned()
    })
    .await
    .unwrap();
    timeout(WAIT, async {
        loop {
            let status = query(endpoint, &format!("strat status {run_id}"), "strategy_runs").await;
            match status[0]["state"].as_str() {
                Some("running") => break,
                Some("starting") => sleep(POLL).await,
                _ => panic!("Strategy did not start: {status}"),
            }
        }
    })
    .await
    .unwrap();
    run_id
}

pub(super) async fn wait_logs(endpoint: &Endpoint, run_id: &str, expected: &str) -> Value {
    timeout(WAIT, async {
        loop {
            let status = query(endpoint, &format!("strat status {run_id}"), "strategy_runs").await;
            assert_eq!(status[0]["state"], "running", "{status}");
            let logs = &status[0]["recent_logs"];
            if logs
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry == expected)
            {
                return logs.clone();
            }
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Missing execution callback {expected}"))
}

pub(super) async fn wait_venue(venue: &MockVenue, ready: impl Fn(&VenueState) -> bool) {
    timeout(WAIT, async {
        while !ready(&venue.state.lock().unwrap()) {
            sleep(POLL).await;
        }
    })
    .await
    .expect("Fixture venue did not reach the expected state");
}

fn send(venue: &MockVenue, message: Value) {
    venue
        .private_frames
        .send(Message::Text(message.to_string().into()))
        .unwrap();
}
