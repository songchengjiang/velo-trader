use super::{
    execution_callbacks::{start, wait_logs, wait_venue},
    *,
};

const FIRST_OID: u64 = 70;
const FIRST_PRICE: &str = "45000";
const INDEPENDENT_PRICE: &str = "44990";
const DEPENDENT_PRICE: &str = "44980";
const REJECTED_PRICE: &str = "44970";
const BLOCKED_PRICE: &str = "44960";

#[derive(Default)]
pub(super) struct ConcurrentTradeVenue {
    prices: Vec<String>,
    withheld_first: Option<u64>,
    released_first: bool,
}

impl ConcurrentTradeVenue {
    pub(super) fn reply(&mut self, action: &Value, post_id: u64) -> Option<Value> {
        assert_eq!(action["type"], "order");
        let orders = action["orders"].as_array().unwrap();
        assert_eq!(orders.len(), 1, "{action}");
        let price = orders[0]["p"].as_str().unwrap();
        self.prices.push(price.to_owned());
        let status = match price {
            FIRST_PRICE => {
                assert!(self.withheld_first.replace(post_id).is_none());
                // Retain this ID and continue reading subsequent requests on the socket.
                return None;
            }
            INDEPENDENT_PRICE => json!({"resting": {"oid": 71}}),
            DEPENDENT_PRICE => {
                assert!(
                    self.released_first,
                    "Dependent order arrived before its predecessor's ACK"
                );
                json!({"resting": {"oid": 72}})
            }
            REJECTED_PRICE => json!({"error": "fixture concurrent order rejection"}),
            BLOCKED_PRICE => panic!("Order dependent on a rejection reached the venue"),
            _ => panic!("Unexpected strategy order price: {price}"),
        };
        Some(json!({"type": "order", "data": {"statuses": [status]}}))
    }
}

#[tokio::test]
#[ignore = "loopback strategy test; build the standalone TS host first"]
async fn strategy_trades_overlap_and_wait_only_for_explicit_successful_dependencies() {
    let venue = MockVenue::with_state(VenueState {
        trade_concurrency: Some(ConcurrentTradeVenue::default()),
        ..VenueState::default()
    })
    .await;
    let workdir = TempDir::new().unwrap();
    let strategies = workdir.path().join("strategies");
    fs::create_dir(&strategies).unwrap();
    fs::write(
        strategies.join("trade_concurrency.ts"),
        include_str!("../../../tests/fixtures/trade_concurrency.ts"),
    )
    .unwrap();
    let namespace = format!("trade-concurrency-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut service = FixtureService::start(
        Environment::Testnet,
        &workdir.path().join("orders.sqlite3"),
        &namespace,
        &venue,
    );
    service.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;
    let run_id = start(&endpoint, workdir.path(), "trade_concurrency").await;

    wait_venue(&venue, |state| {
        state
            .trade_concurrency
            .as_ref()
            .unwrap()
            .withheld_first
            .is_some()
    })
    .await;
    wait_logs(&endpoint, &run_id, "independent:accepted").await;
    wait_logs(&endpoint, &run_id, "rejected:order_rejected").await;
    let before = wait_logs(
        &endpoint,
        &run_id,
        "blocked:strategy_trade_dependency_failed",
    )
    .await;
    assert!(
        !before
            .as_array()
            .unwrap()
            .contains(&json!("first:accepted")),
        "{before}"
    );

    let first_post = {
        let mut state = venue.state.lock().unwrap();
        let concurrency = state.trade_concurrency.as_mut().unwrap();
        let mut prices = concurrency.prices.clone();
        prices.sort_unstable();
        assert_eq!(prices, [REJECTED_PRICE, INDEPENDENT_PRICE, FIRST_PRICE]);
        concurrency.released_first = true;
        concurrency.withheld_first.take().unwrap()
    };
    let first_reply = json!({
        "channel": "post",
        "data": {"id": first_post, "response": {"type": "action", "payload": {"status": "ok",
            "response": {"type": "order", "data": {"statuses": [{"resting": {"oid": FIRST_OID}}]}}
        }}}
    });
    venue
        .private_frames
        .send(Message::Text(first_reply.to_string().into()))
        .unwrap();

    let done = wait_logs(&endpoint, &run_id, "all requests settled").await;
    let logs = done.as_array().unwrap();
    for expected in [
        "first:accepted",
        "independent:accepted",
        "dependent:accepted",
        "rejected:order_rejected",
        "blocked:strategy_trade_dependency_failed",
    ] {
        assert_eq!(
            logs.iter().filter(|log| *log == expected).count(),
            1,
            "{done}"
        );
    }
    let first = logs.iter().position(|log| log == "first:accepted").unwrap();
    let dependent = logs
        .iter()
        .position(|log| log == "dependent:accepted")
        .unwrap();
    assert!(first < dependent, "{done}");
    {
        let state = venue.state.lock().unwrap();
        let prices = &state.trade_concurrency.as_ref().unwrap().prices;
        assert_eq!(prices.len(), 4, "{prices:?}");
        assert_eq!(prices.last().unwrap(), DEPENDENT_PRICE);
    }
    drop(service.child.stdin.take());
    timeout(WAIT, async {
        while service.lines.next_line().await.unwrap().is_some() {}
        assert!(service.child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}
