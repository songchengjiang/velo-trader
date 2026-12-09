use super::*;

#[tokio::test]
async fn confirmed_acknowledgment_recovers_by_cloid_after_crash_before_flush() {
    exercise_buffered_acknowledgment(Completion::Crash).await;
}

#[tokio::test]
async fn graceful_shutdown_flushes_confirmed_acknowledgment() {
    exercise_buffered_acknowledgment(Completion::Shutdown).await;
}

#[tokio::test]
async fn failed_acknowledgment_flush_recovers_without_resending() {
    exercise_buffered_acknowledgment(Completion::Retry).await;
}

#[derive(Debug)]
enum Completion {
    Crash,
    Shutdown,
    Retry,
}

async fn exercise_buffered_acknowledgment(completion: Completion) {
    let acknowledgment = Arc::new(PostGate::default());
    let venue = MockVenue::with_state(VenueState {
        order_acknowledgment: Some(acknowledgment.clone()),
        ..VenueState::default()
    })
    .await;
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let namespace = format!("ack-buffer-{}-{completion:?}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut service = FixtureService::start(Environment::Testnet, &journal, &namespace, &venue);
    service.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;

    let order = command(&endpoint, ORDER, Some("BTC"));
    tokio::pin!(order);
    timeout(WAIT, async {
        tokio::select! {
            reply = &mut order => panic!("Order returned before the venue received it: {reply}"),
            _ = acknowledgment.sent.notified() => {}
        }
    })
    .await
    .expect("The fixture did not receive the order");
    let cloid = venue.state.lock().unwrap().writes[0].clone();

    // The intent was committed before the write to the venue. Another connection can now
    // prevent the ACK transaction without affecting the venue or blocking WAL reads.
    let writer = rusqlite::Connection::open(&journal).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    acknowledgment.acknowledge.notify_one();
    // A synchronous journal write would wait for SQLite's two-second busy timeout.
    let (reply, pending) = timeout(Duration::from_millis(1500), async {
        let reply = (&mut order).await;
        let pending = query(&endpoint, "query pending", "pending_orders").await;
        (reply, pending)
    })
    .await
    .expect("The confirmed receipt or pending query waited for SQLite");
    assert_eq!(reply["event"], "command_result", "{reply}");
    let receipt = &reply["result"]["exchange"]["data"];
    assert_eq!(receipt["venue_order_id"], ORDER_ID.to_string(), "{reply}");
    assert_eq!(receipt["order_status"], "ACCEPTED", "{reply}");
    assert_eq!(pending["total"], 0, "{pending}");
    assert_eq!(pending["orders"], json!([]), "{pending}");
    assert_eq!(facts(&writer, &cloid), (None, None, 1, 0));

    match completion {
        Completion::Crash => {
            service.child.kill().await.unwrap();
            assert!(!service.child.wait().await.unwrap().success());
            writer.execute_batch("ROLLBACK").unwrap();
            assert_eq!(facts(&writer, &cloid), (None, None, 1, 0));
            venue.state.lock().unwrap().lookup_visible = true;

            service = FixtureService::start(Environment::Testnet, &journal, &namespace, &venue);
            service.event("fixture_ready").await;
            verify_recovery(&mut service, &endpoint, &writer, &cloid, &venue).await;
        }
        Completion::Shutdown => {
            drop(service.child.stdin.take());
            timeout(WAIT, async {
                while connect(&endpoint).await.is_ok() {
                    sleep(POLL).await;
                }
            })
            .await
            .expect("The service did not stop accepting new connections");
            assert!(
                service.child.try_wait().unwrap().is_none(),
                "The service exited while the acknowledgment was still blocked"
            );
            writer.execute_batch("ROLLBACK").unwrap();
            stop(&mut service).await;
            assert_eq!(
                facts(&writer, &cloid),
                (Some(ORDER_ID.to_string()), Some("ACCEPTED".into()), 1, 0),
            );
            let state = venue.state.lock().unwrap();
            assert_eq!(state.writes, [cloid.as_str()]);
            assert!(state.lookups.is_empty());
        }
        Completion::Retry => {
            let failure = service.event("order_journal_error").await;
            assert_eq!(failure["operation"], "flush_order_acknowledgments");
            let denied = command(&endpoint, ORDER, Some("BTC")).await;
            assert_eq!(denied["error"]["code"], "execution_recovering", "{denied}");
            assert_eq!(facts(&writer, &cloid), (None, None, 1, 0));
            venue.state.lock().unwrap().lookup_visible = true;
            writer.execute_batch("ROLLBACK").unwrap();
            verify_recovery(&mut service, &endpoint, &writer, &cloid, &venue).await;
        }
    }
}

async fn verify_recovery(
    service: &mut FixtureService,
    endpoint: &Endpoint,
    writer: &rusqlite::Connection,
    cloid: &str,
    venue: &MockVenue,
) {
    let recovered = service.event("order_recovered").await;
    assert_eq!(recovered["cloid"], cloid);
    assert_eq!(recovered["status"]["order"]["oid"], ORDER_ID);
    let ready = wait_for_state(endpoint, "ready").await;
    assert_eq!(ready["pending_count"], 0);
    assert_eq!(
        facts(writer, cloid),
        (Some(ORDER_ID.to_string()), Some("FILLED".into()), 1, 1),
    );
    {
        let state = venue.state.lock().unwrap();
        assert_eq!(state.writes, [cloid]);
        assert_eq!(state.lookups, [cloid]);
    }
    stop(service).await;
}

fn facts(
    connection: &rusqlite::Connection,
    cloid: &str,
) -> (Option<String>, Option<String>, u32, u32) {
    connection
        .query_row(
            "SELECT i.venue_order_id,
                    (SELECT status FROM order_events
                     WHERE account = i.account AND venue_order_id = i.venue_order_id
                     ORDER BY sequence DESC LIMIT 1),
                    (SELECT count(*) FROM account_risk_reservations
                     WHERE account = i.account AND cloid = i.cloid),
                    (SELECT count(*) FROM fills WHERE account = i.account)
             FROM order_intents i WHERE i.cloid = ?1",
            [cloid],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap()
}

async fn stop(service: &mut FixtureService) {
    drop(service.child.stdin.take());
    timeout(WAIT, async {
        while let Some(line) = service.lines.next_line().await.unwrap() {
            assert!(!line.contains("order_journal_error"), "{line}");
        }
        assert!(service.child.wait().await.unwrap().success());
    })
    .await
    .expect("The service did not stop cleanly");
}
