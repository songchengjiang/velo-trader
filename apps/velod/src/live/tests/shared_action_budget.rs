use std::collections::{BTreeMap, HashSet};

use super::{
    disconnection::wait_connection,
    execution_callbacks::{start, wait_logs, wait_venue},
    *,
};

const PER_STRATEGY: usize = 16;
const WINDOW: usize = DEFAULT_WS_ACTION_LIMIT as usize;
const ORDER_COUNT: usize = PER_STRATEGY * 2;

#[derive(Default)]
pub(super) struct VenueFixture {
    pub(super) load_host: bool,
    posts: Vec<(u64, Option<String>)>,
    pending: BTreeMap<u64, Value>,
    lookups: HashSet<String>,
    cancel_targets: Vec<usize>,
    peak: usize,
}

impl VenueFixture {
    pub(super) fn post(&mut self, action: &Value, id: u64) -> Option<Value> {
        let oid = 100 + self.posts.len() as u64;
        let orders = &action["orders"];
        let reply = match action["type"].as_str().unwrap() {
            "order" => {
                assert_eq!(orders.as_array().unwrap().len(), 1);
                json!({"type":"order","data":{"statuses":[{"resting":{"oid":oid}}]}})
            }
            "twapOrder" => json!({"type":"twapOrder","data":{"status":{"running":{"twapId":oid}}}}),
            "cancel" => {
                self.cancel_targets
                    .push(action["cancels"][0]["o"].as_u64().unwrap() as usize);
                json!({"type":"cancel","data":{"statuses":["success"]}})
            }
            _ => panic!("Unexpected action {action}"),
        };
        let cloid = orders[0]["c"].as_str().map(str::to_owned);
        self.posts.push((id, cloid));
        assert!(self.pending.insert(id, reply).is_none());
        self.peak = self.peak.max(self.pending.len());
        None
    }

    pub(super) fn order_status(&mut self, id: &Value) -> Value {
        let cloid = id.as_str().unwrap();
        self.lookups.insert(cloid.to_owned());
        let Some(index) = self
            .posts
            .iter()
            .position(|(_, sent)| sent.as_deref() == Some(cloid))
        else {
            return json!({"status":"unknownOid"});
        };
        let mut order = fixture_history_order("BTC", 100 + index as u64, "45000", "0.004");
        order["order"]["cloid"] = json!(cloid);
        json!({"status":"order","order":order})
    }
}

fn snapshot(venue: &MockVenue) -> (usize, usize, usize) {
    let state = venue.state.lock().unwrap();
    let fixture = state.shared_action_budget.as_ref().unwrap();
    (fixture.posts.len(), fixture.pending.len(), fixture.peak)
}

fn acknowledge(venue: &MockVenue, count: usize) {
    let replies = {
        let mut state = venue.state.lock().unwrap();
        let pending = &mut state.shared_action_budget.as_mut().unwrap().pending;
        (0..count)
            .map(|_| pending.pop_first().unwrap())
            .collect::<Vec<_>>()
    };
    for (id, reply) in replies {
        let response = json!({"channel":"post","data":{"id":id,"response":{
            "type":"action","payload":{"status":"ok","response":reply}
        }}});
        venue
            .private_frames
            .send(Message::Text(response.to_string().into()))
            .unwrap();
    }
}

async fn wait_posts(venue: &MockVenue, count: usize) {
    wait_venue(venue, |state| {
        state.shared_action_budget.as_ref().unwrap().posts.len() >= count
    })
    .await;
    assert_eq!(snapshot(venue).0, count);
}

async fn wait_intents(journal: &Path, expected: usize) {
    let read =
        rusqlite::Connection::open_with_flags(journal, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    timeout(WAIT, async {
        loop {
            let count: usize = read
                .query_row("SELECT COUNT(*) FROM order_intents", [], |row| row.get(0))
                .unwrap();
            if count == expected {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("all local intents were durably admitted");
}

fn fixture_cli(namespace: &str, expression: &str) -> JoinHandle<std::process::Output> {
    let cli = env::current_exe()
        .unwrap()
        .ancestors()
        .map(|directory| directory.join(format!("velo{}", env::consts::EXE_SUFFIX)))
        .find(|binary| binary.is_file())
        .expect("build velo-cli alongside the workspace tests");
    let mut command = Command::new(cli);
    command
        .env("VELO_IPC_NAMESPACE", namespace)
        .args([
            "--environment",
            "testnet",
            "--instrument",
            "BTC",
            expression,
        ])
        .kill_on_drop(true);
    tokio::spawn(async move { command.output().await.unwrap() })
}

async fn start_strategies(directory: &Path, endpoint: &Endpoint) -> [String; 2] {
    let strategies = directory.join("strategies");
    fs::create_dir(&strategies).unwrap();
    let source = r#"
      export default {
        on_start(ctx) {
          const order = {side:"BUY", amount:"0.004", price:"45000"};
          const requests = Array.from({length:__COUNT__}, () => ctx.trade.limit(order));
          Promise.all(requests.map(request => request.then(() => "accepted", error => error.code)))
            .then(results => {
              const counts = {};
              for (const result of results) counts[result] = (counts[result] ?? 0) + 1;
              for (const [code, count] of Object.entries(counts)) ctx.log(code + ":" + count);
              ctx.log("all settled");
            });
        },
      };
    "#
    .replace("__COUNT__", &PER_STRATEGY.to_string());
    for name in ["window_a", "window_b"] {
        fs::write(strategies.join(format!("{name}.ts")), &source).unwrap();
    }
    let first = start(endpoint, directory, "window_a").await;
    let second = start(endpoint, directory, "window_b").await;
    [first, second]
}

async fn totals(endpoint: &Endpoint, strategies: [String; 2]) -> BTreeMap<String, usize> {
    let mut result = BTreeMap::new();
    for run in strategies {
        let logs = wait_logs(endpoint, &run, "all settled").await;
        for line in logs.as_array().unwrap() {
            if let Some((code, count)) = line.as_str().unwrap().split_once(':')
                && let Ok(count) = count.parse::<usize>()
            {
                *result.entry(code.to_owned()).or_default() += count;
            }
        }
    }
    result
}

async fn start_fixture(
    venue: &MockVenue,
    journal: &Path,
    namespace: &str,
    post_timeout: Duration,
) -> (Endpoint, Child, JoinHandle<()>) {
    let endpoint = Endpoint::with_namespace(Environment::Testnet, namespace).unwrap();
    let mut service = FixtureService::start_with_action_window(
        Environment::Testnet,
        journal,
        namespace,
        venue,
        None,
        DEFAULT_WS_ACTION_LIMIT,
        post_timeout,
    );
    service.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;
    let FixtureService { child, mut lines } = service;
    let drain = tokio::spawn(async move { while lines.next_line().await.unwrap().is_some() {} });
    (endpoint, child, drain)
}

async fn stop_fixture(mut child: Child, drain: JoinHandle<()>) {
    drop(child.stdin.take());
    assert!(
        timeout(WAIT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    timeout(WAIT, drain).await.unwrap().unwrap();
}

#[tokio::test]
#[ignore = "isolated loopback; build the standalone TS host and velo-cli first"]
async fn shares_window_with_cli_native_and_cancel_actions_and_checks_halt() {
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let venue = MockVenue::with_state(VenueState {
        shared_action_budget: Some(VenueFixture {
            load_host: true,
            ..VenueFixture::default()
        }),
        ..VenueState::default()
    })
    .await;
    let namespace = format!("shared-ws-mixed-{}", std::process::id());
    let (endpoint, child, drain) =
        start_fixture(&venue, &journal, &namespace, Duration::from_secs(8)).await;

    let twap = fixture_cli(&namespace, "twap buy 0.004 over 5");
    wait_posts(&venue, 1).await;
    let strategies = start_strategies(directory.path(), &endpoint).await;
    wait_intents(&journal, ORDER_COUNT).await;
    wait_posts(&venue, WINDOW).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(snapshot(&venue), (WINDOW, WINDOW, WINDOW));

    acknowledge(&venue, 1);
    wait_posts(&venue, WINDOW + 1).await;
    assert!(twap.await.unwrap().status.success());
    assert_eq!(snapshot(&venue), (WINDOW + 1, WINDOW, WINDOW));

    query(&endpoint, "halt", "risk_status").await;
    let cancel = fixture_cli(&namespace, "cancel 123");
    sleep(Duration::from_millis(50)).await;
    assert_eq!(snapshot(&venue), (WINDOW + 1, WINDOW, WINDOW));
    acknowledge(&venue, WINDOW);
    wait_posts(&venue, WINDOW + 2).await;
    acknowledge(&venue, 1);
    assert!(cancel.await.unwrap().status.success());
    let results = totals(&endpoint, strategies).await;
    assert_eq!(
        results,
        BTreeMap::from([
            ("accepted".into(), WINDOW),
            ("risk_paused".into(), ORDER_COUNT - WINDOW),
        ])
    );
    assert_eq!(snapshot(&venue), (WINDOW + 2, 0, WINDOW));
    stop_fixture(child, drain).await;
}

#[tokio::test]
#[ignore = "isolated loopback; build the standalone TS host and velo-cli first"]
async fn disconnect_rejects_unsent_waiters_and_the_full_window_is_reusable() {
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let venue = MockVenue::with_state(VenueState {
        shared_action_budget: Some(VenueFixture {
            load_host: true,
            ..VenueFixture::default()
        }),
        ..VenueState::default()
    })
    .await;
    let namespace = format!("shared-ws-drop-{}", std::process::id());
    let (endpoint, child, drain) =
        start_fixture(&venue, &journal, &namespace, Duration::from_secs(8)).await;
    let strategies = start_strategies(directory.path(), &endpoint).await;
    wait_intents(&journal, ORDER_COUNT).await;
    wait_posts(&venue, WINDOW).await;
    let cli = fixture_cli(&namespace, ORDER);
    wait_intents(&journal, ORDER_COUNT + 1).await;
    sleep(Duration::from_millis(100)).await;

    {
        let mut state = venue.state.lock().unwrap();
        state.hold_reconnect = true;
        let fixture = state.shared_action_budget.as_mut().unwrap();
        assert_eq!(fixture.pending.len(), WINDOW);
        fixture.pending.clear();
    }
    venue.private_frames.send(Message::Close(None)).unwrap();
    let denied = cli.await.unwrap();
    assert!(!denied.status.success());
    let stderr = String::from_utf8(denied.stderr).unwrap();
    assert!(
        stderr.contains("execution_disconnected") && stderr.contains("was not sent"),
        "{stderr}"
    );
    assert_eq!(
        totals(&endpoint, strategies).await,
        BTreeMap::from([
            ("execution_disconnected".into(), ORDER_COUNT - WINDOW),
            ("order_outcome_unknown".into(), WINDOW),
        ])
    );

    wait_connection(&endpoint, false).await;
    venue.state.lock().unwrap().hold_reconnect = false;
    wait_for_state(&endpoint, "ready").await;
    {
        let state = venue.state.lock().unwrap();
        let fixture = state.shared_action_budget.as_ref().unwrap();
        let originals: HashSet<_> = fixture
            .posts
            .iter()
            .map(|(_, cloid)| cloid.clone().unwrap())
            .collect();
        assert_eq!(originals.len(), WINDOW);
        assert!(originals.is_subset(&fixture.lookups));
        let database = rusqlite::Connection::open_with_flags(
            &journal,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let mut rejected = database
            .prepare("SELECT cloid FROM order_intents WHERE retired_at = -1")
            .unwrap();
        let unsent = rejected
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<HashSet<_>, _>>()
            .unwrap();
        assert_eq!(unsent.len(), ORDER_COUNT + 1 - WINDOW);
        assert!(unsent.is_disjoint(&originals));
        // Recovery may read a CLOID before a concurrent unsent receipt commits.
        assert!(
            fixture
                .lookups
                .iter()
                .all(|cloid| originals.contains(cloid) || unsent.contains(cloid))
        );
    }
    let new_requests = (0..WINDOW).map(|_| command(&endpoint, ORDER, Some("BTC")));
    let mut new_requests = Box::pin(futures_util::future::join_all(new_requests));
    tokio::select! {
        () = wait_posts(&venue, WINDOW * 2) => {},
        result = &mut new_requests => panic!("Requests settled without fixture ACKs: {result:?}"),
    }
    assert_eq!(snapshot(&venue), (WINDOW * 2, WINDOW, WINDOW));
    acknowledge(&venue, WINDOW);
    for reply in new_requests.await {
        assert_eq!(reply["event"], "command_result", "{reply}");
    }
    assert_eq!(snapshot(&venue), (WINDOW * 2, 0, WINDOW));
    stop_fixture(child, drain).await;
}

async fn cancel_window(endpoint: &Endpoint, first_oid: usize) -> Vec<Value> {
    futures_util::future::join_all(
        (first_oid..first_oid + WINDOW).map(|oid| async move {
            command(endpoint, &format!("cancel {oid}"), Some("BTC")).await
        }),
    )
    .await
}

#[tokio::test]
async fn timed_out_posts_hold_the_full_window_until_late_ack_or_disconnect() {
    let directory = TempDir::new().unwrap();
    let journal = directory.path().join("orders.sqlite3");
    let venue = MockVenue::with_state(VenueState {
        shared_action_budget: Some(VenueFixture::default()),
        ..VenueState::default()
    })
    .await;
    let namespace = format!("shared-ws-timeout-{}", std::process::id());
    let (endpoint, child, drain) =
        start_fixture(&venue, &journal, &namespace, Duration::from_secs(1)).await;

    // Cancels bypass the opening recovery gate, isolating the WS allowance.
    let initial = cancel_window(&endpoint, 100);
    tokio::pin!(initial);
    tokio::select! {
        () = wait_posts(&venue, WINDOW) => {},
        reply = &mut initial => panic!("The initial window did not fill: {reply:?}"),
    }
    for reply in initial.await {
        assert_eq!(reply["error"]["code"], "cancel_outcome_unknown", "{reply}");
    }
    assert_eq!(snapshot(&venue), (WINDOW, WINDOW, WINDOW));

    let blocked = command(&endpoint, "cancel 124", Some("BTC")).await;
    assert_eq!(blocked["error"]["code"], "cancel_not_sent", "{blocked}");
    assert!(
        blocked["error"]["message"]
            .as_str()
            .unwrap()
            .contains("deadline"),
        "{blocked}"
    );
    assert_eq!(snapshot(&venue), (WINDOW, WINDOW, WINDOW));

    let waiting_for_ack = command(&endpoint, "cancel 125", Some("BTC"));
    tokio::pin!(waiting_for_ack);
    tokio::select! {
        reply = &mut waiting_for_ack => panic!("A cancel settled before a slot was released: {reply}"),
        () = sleep(Duration::from_millis(100)) => {},
    }
    assert_eq!(snapshot(&venue), (WINDOW, WINDOW, WINDOW));
    acknowledge(&venue, 1);
    tokio::select! {
        () = wait_posts(&venue, WINDOW + 1) => {},
        reply = &mut waiting_for_ack => panic!("A late ACK did not release a slot: {reply}"),
    }
    assert_eq!(snapshot(&venue), (WINDOW + 1, WINDOW, WINDOW));
    let reply = waiting_for_ack.await;
    assert_eq!(reply["error"]["code"], "cancel_outcome_unknown", "{reply}");

    let waiting_for_disconnect = command(&endpoint, "cancel 126", Some("BTC"));
    tokio::pin!(waiting_for_disconnect);
    tokio::select! {
        reply = &mut waiting_for_disconnect => panic!("A cancel settled before disconnect: {reply}"),
        () = sleep(Duration::from_millis(100)) => {},
    }
    assert_eq!(snapshot(&venue), (WINDOW + 1, WINDOW, WINDOW));
    {
        let mut state = venue.state.lock().unwrap();
        state.hold_reconnect = true;
        state.shared_action_budget.as_mut().unwrap().pending.clear();
    }
    venue.private_frames.send(Message::Close(None)).unwrap();
    let reply = waiting_for_disconnect.await;
    assert_eq!(reply["error"]["code"], "cancel_not_sent", "{reply}");
    assert!(
        reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("disconnected"),
        "{reply}"
    );
    wait_connection(&endpoint, false).await;
    assert_eq!(snapshot(&venue), (WINDOW + 1, 0, WINDOW));

    venue.state.lock().unwrap().hold_reconnect = false;
    wait_for_state(&endpoint, "ready").await;
    let recovered = cancel_window(&endpoint, 200);
    tokio::pin!(recovered);
    tokio::select! {
        () = wait_posts(&venue, WINDOW * 2 + 1) => {},
        reply = &mut recovered => panic!("The new generation could not fill its window: {reply:?}"),
    }
    assert_eq!(snapshot(&venue), (WINDOW * 2 + 1, WINDOW, WINDOW));
    acknowledge(&venue, WINDOW);
    for reply in recovered.await {
        assert_eq!(reply["event"], "command_result", "{reply}");
    }
    let mut targets = venue
        .state
        .lock()
        .unwrap()
        .shared_action_budget
        .as_ref()
        .unwrap()
        .cancel_targets
        .clone();
    targets.sort_unstable();
    assert!(
        targets
            .into_iter()
            .eq((100..124).chain([125]).chain(200..224))
    );
    assert_eq!(snapshot(&venue), (WINDOW * 2 + 1, 0, WINDOW));
    stop_fixture(child, drain).await;
}
