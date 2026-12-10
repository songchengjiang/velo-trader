use rusqlite::Connection;

use super::*;
use crate::journal::receipt_path;

#[tokio::test]
async fn intent_and_reservation_commit_before_post_and_ack_is_process_local() {
    let acknowledgment = Arc::new(PostGate::default());
    let venue = MockVenue::with_state(VenueState {
        order_acknowledgment: Some(Arc::clone(&acknowledgment)),
        ..VenueState::default()
    })
    .await;
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("orders.sqlite3");
    let namespace = format!("volatile-ack-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut first = FixtureService::start(Environment::Testnet, &path, &namespace, &venue);
    first.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;

    // A former receipt file may still be present and write-locked by another reader or process.
    let sidecar = Connection::open(receipt_path(&path)).unwrap();
    sidecar
        .execute_batch(
            "CREATE TABLE old_data (id INTEGER); INSERT INTO old_data VALUES (7);
        BEGIN IMMEDIATE;",
        )
        .unwrap();
    let cloid = {
        let order = command(&endpoint, ORDER, Some("BTC"));
        tokio::pin!(order);
        timeout(WAIT, async {
            tokio::select! {
                reply = &mut order => panic!("Order returned before the fixture received it: {reply}"),
                _ = acknowledgment.sent.notified() => {}
            }
        }).await.unwrap();
        let cloid = venue.state.lock().unwrap().writes[0].clone();
        let disk = Connection::open(&path).unwrap();
        let row: (String, String, Option<String>, String) = disk
            .query_row(
                "SELECT i.intent, i.client_order_id, i.venue_order_id, r.notional
             FROM order_intents i JOIN account_risk_reservations r USING (account, cloid)
             WHERE i.cloid = ?1 AND i.retired_at = 0",
                [&cloid],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(row.0, ORDER);
        assert!(!row.1.is_empty());
        assert_eq!(row.2, None);
        assert_eq!(row.3.parse::<Decimal>().unwrap(), Decimal::from(180));
        acknowledgment.acknowledge.notify_one();
        let reply = timeout(WAIT, &mut order).await.unwrap();
        assert_eq!(reply["event"], "command_result", "{reply}");
        assert_eq!(
            reply["result"]["exchange"]["data"]["venue_order_id"],
            ORDER_ID.to_string()
        );
        assert_eq!(
            query(&endpoint, "query pending", "pending_orders").await["total"],
            0
        );
        assert_execution_tables_empty(&disk, 1);
        cloid
    };

    first.child.kill().await.unwrap();
    assert!(!first.child.wait().await.unwrap().success());
    venue.wait_disconnected().await;
    venue.state.lock().unwrap().lookup_visible = true;
    let mut second = FixtureService::start(Environment::Testnet, &path, &namespace, &venue);
    second.event("fixture_ready").await;
    let recovered = second.event("order_recovered").await;
    assert_eq!(recovered["cloid"], cloid);
    wait_for_state(&endpoint, "ready").await;
    assert_eq!(venue.state.lock().unwrap().writes, [cloid]);
    assert_execution_tables_empty(&Connection::open(&path).unwrap(), 1);
    let previous: i64 = sidecar
        .query_row("SELECT id FROM old_data", [], |row| row.get(0))
        .unwrap();
    assert_eq!(previous, 7);
    sidecar.execute_batch("ROLLBACK").unwrap();
    stop(&mut second).await;
}

pub(super) fn assert_execution_tables_empty(disk: &Connection, intents: u32) {
    let facts: (u32, u32, u32, u32) = disk
        .query_row(
            "SELECT (SELECT count(*) FROM order_intents),
                (SELECT count(*) FROM order_events),
                (SELECT count(*) FROM fills),
                (SELECT count(*) FROM order_intents WHERE venue_order_id IS NOT NULL)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(facts, (intents, 0, 0, 0));
}

pub(super) async fn stop(service: &mut FixtureService) {
    drop(service.child.stdin.take());
    timeout(WAIT, async {
        while service.lines.next_line().await.unwrap().is_some() {}
        assert!(service.child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn restart_requires_complete_account_state_and_counts_partial_and_filled_exposure() {
    use super::execution_callbacks::wait_venue;

    let venue = MockVenue::with_risk_exposure().await;
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("orders.sqlite3");
    let namespace = format!("restart-account-{}", std::process::id());
    let environment = Environment::Testnet;
    let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
    let mut first = FixtureService::start(environment, &path, &namespace, &venue);
    first.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;
    let outstanding = tokio::spawn({
        let namespace = namespace.clone();
        async move {
            let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
            command(&endpoint, ORDER, Some("BTC")).await
        }
    });
    wait_venue(&venue, |state| state.writes.len() == 1).await;
    assert!(!outstanding.is_finished());
    let cloid = venue.state.lock().unwrap().writes[0].clone();
    first.child.kill().await.unwrap();
    assert!(!first.child.wait().await.unwrap().success());
    outstanding.abort();
    venue.wait_disconnected().await;

    let remote = fixture_order("BTC", OPEN_ORDER_ID, "45000", "0.001");
    let mut original = fixture_order("BTC", ORDER_ID, "45000", "0.004");
    original["sz"] = json!("0.003");
    original["cloid"] = json!(cloid);
    {
        let mut state = venue.state.lock().unwrap();
        state.recovery_open = Some(vec![remote.clone(), original]);
        state.missing_balances = true;
    }
    let mut second = FixtureService::start(environment, &path, &namespace, &venue);
    second.event("fixture_ready").await;
    let waiting = wait_for_state(&endpoint, "waiting_for_reconciliation").await;
    assert!(
        waiting["last_error"]
            .as_str()
            .unwrap()
            .contains("missing balances"),
        "{waiting}"
    );
    assert_order_error(&endpoint, ORDER, "execution_recovering").await;
    venue.state.lock().unwrap().missing_balances = false;
    venue.private_frames.send(Message::Close(None)).unwrap();
    wait_for_state(&endpoint, "ready").await;
    assert_eq!(
        query(&endpoint, "query pending", "pending_orders").await["total"],
        0
    );
    assert_exact_exposure(&endpoint).await;
    assert_execution_tables_empty(&Connection::open(&path).unwrap(), 1);

    second.child.kill().await.unwrap();
    assert!(!second.child.wait().await.unwrap().success());
    venue.wait_disconnected().await;
    {
        let mut state = venue.state.lock().unwrap();
        state.lookup_visible = true;
        state.recovery_open = Some(vec![remote]);
        state.recovery_position = Some(fixture_position("BTC", "45000", "0.004", "180", "60"));
    }

    let mut third = FixtureService::start(environment, &path, &namespace, &venue);
    third.event("fixture_ready").await;
    assert_eq!(third.event("order_recovered").await["cloid"], cloid);
    wait_for_state(&endpoint, "ready").await;
    assert_exact_exposure(&endpoint).await;
    let disk = Connection::open(&path).unwrap();
    assert_execution_tables_empty(&disk, 1);
    let active: u32 = disk
        .query_row(
            "SELECT count(*) FROM order_intents WHERE retired_at = 0",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(active, 0);
    assert!(!receipt_path(&path).exists());
    assert_eq!(venue.state.lock().unwrap().writes, [cloid]);
    stop(&mut third).await;
}

async fn assert_exact_exposure(endpoint: &Endpoint) {
    let denied = command(endpoint, "limit buy 0.002 at 45000", Some("BTC")).await;
    assert_eq!(denied["error"]["code"], "risk_market_limit", "{denied}");
    let reason = denied["error"]["message"].as_str().unwrap();
    let observed = reason
        .split_once("(venue ")
        .unwrap()
        .1
        .split_once(", reserved ")
        .unwrap();
    assert_eq!(
        observed.0.parse::<Decimal>().unwrap(),
        Decimal::from(225),
        "{denied}"
    );
    let reserved = observed.1.split_once(", new ").unwrap().0;
    assert_eq!(
        reserved.parse::<Decimal>().unwrap(),
        Decimal::ZERO,
        "{denied}"
    );
}

#[tokio::test]
async fn native_twap_restart_requires_exact_matching_venue_identifier() {
    for acknowledge in [false, true] {
        let venue = MockVenue::with_state(VenueState {
            native_twap: Some(NativeTwapFixture {
                acknowledge,
                writes: 0,
                history_id: Some(NATIVE_TWAP_ID),
                status: "finished",
            }),
            ..VenueState::default()
        })
        .await;
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("orders.sqlite3");
        let namespace = format!("restart-twap-{acknowledge}-{}", std::process::id());
        let environment = Environment::Testnet;
        let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
        let mut first = FixtureService::start(environment, &path, &namespace, &venue);
        first.event("fixture_ready").await;
        wait_for_state(&endpoint, "ready").await;
        let result = command(&endpoint, "twap buy 0.004 over 5", Some("BTC")).await;
        if acknowledge {
            assert_eq!(
                result["result"]["exchange"]["data"]["twap_id"],
                NATIVE_TWAP_ID
            );
        } else {
            assert_eq!(
                result["error"]["code"], "twap_order_outcome_unknown",
                "{result}"
            );
        }
        first.child.kill().await.unwrap();
        assert!(!first.child.wait().await.unwrap().success());
        venue.wait_disconnected().await;
        venue
            .state
            .lock()
            .unwrap()
            .native_twap
            .as_mut()
            .unwrap()
            .history_id = Some(NATIVE_TWAP_ID + 1);
        let mut second = FixtureService::start(environment, &path, &namespace, &venue);
        second.event("fixture_ready").await;
        if acknowledge {
            let waiting = wait_for_state(&endpoint, "waiting_for_reconciliation").await;
            assert_eq!(waiting["native_unconfirmed_count"], 1);
            assert!(
                waiting["last_error"]
                    .as_str()
                    .unwrap()
                    .contains("missing or has an unknown status")
            );
            assert_order_error(&endpoint, ORDER, "execution_recovering").await;
            venue
                .state
                .lock()
                .unwrap()
                .native_twap
                .as_mut()
                .unwrap()
                .history_id = Some(NATIVE_TWAP_ID);
            venue.private_frames.send(Message::Close(None)).unwrap();
            wait_for_state(&endpoint, "ready").await;
        } else {
            let waiting = wait_for_state(&endpoint, "waiting_for_reconciliation").await;
            assert_eq!(waiting["native_unconfirmed_count"], 1);
            assert!(
                waiting["last_error"]
                    .as_str()
                    .unwrap()
                    .contains("no unique venue identifier")
            );
            assert_order_error(&endpoint, ORDER, "execution_recovering").await;
        }
        let disk = Connection::open(&path).unwrap();
        let row: (Option<String>, bool, String) = disk
            .query_row(
                "SELECT venue_order_id, retired, intent FROM native_order_attempts",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(row.0, acknowledge.then(|| NATIVE_TWAP_ID.to_string()));
        assert_eq!(row.1, acknowledge);
        assert_eq!(row.2, "twap buy 0.004 over 5");
        assert_eq!(
            venue
                .state
                .lock()
                .unwrap()
                .native_twap
                .as_ref()
                .unwrap()
                .writes,
            1
        );
        assert_execution_tables_empty(&disk, 0);
        assert!(!receipt_path(&path).exists());
        stop(&mut second).await;
    }
}
