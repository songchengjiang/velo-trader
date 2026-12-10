use std::collections::HashSet;

use rusqlite::Connection;

use super::{acknowledgments, execution_callbacks::wait_venue, *};
use crate::journal::receipt_path;

const TRAILING: &str = "trailing sell 0.001 by 1.25% reduce";
const TRAILING_ID: u64 = 9_007_199_254_741_035;
const BRACKET: &str = "limit buy 0.004 at 45000 sl 44000 tp 47000";

pub(super) struct VenueFixture {
    order: Order,
    posts: Vec<Value>,
    pub(super) requests: Vec<Value>,
}

enum Order {
    Trailing { acknowledge: bool, canceled: bool },
    Bracket,
}

impl VenueFixture {
    fn new(order: Order) -> Self {
        Self {
            order,
            posts: Vec::new(),
            requests: Vec::new(),
        }
    }

    pub(super) fn order_status(&self, id: &Value) -> Value {
        if matches!(self.order, Order::Trailing { canceled: true, .. }) && *id == TRAILING_ID {
            return json!({"status": "order", "order":
                fixture_order_status(trailing_order(TRAILING_ID), "canceled")});
        }
        json!({"status": "unknownOid"})
    }
}

pub(super) fn post(state: &mut VenueState, action: &Value) -> Option<Value> {
    let fixture = state.protection_recovery.as_mut().unwrap();
    fixture.posts.push(action.clone());
    match fixture.order {
        Order::Trailing { acknowledge, .. } => {
            assert_eq!(
                *action,
                json!({"type": "trailingStop", "asset": 0, "isBuy": false, "sz": "0.001",
                    "reduceOnly": true, "retracement": {"pct": "1.25%"}, "activationPx": null})
            );
            state.recovery_open = Some(vec![trailing_order(TRAILING_ID)]);
            acknowledge.then(|| json!({"type": "trailingStop", "data": {"oid": TRAILING_ID}}))
        }
        Order::Bracket => {
            assert_eq!(action["type"], "order");
            assert_eq!(action["grouping"], "normalTpsl");
            let orders = action["orders"].as_array().unwrap();
            assert_eq!(orders.len(), 3);
            let parent = &orders[0];
            assert_eq!(parent["t"], json!({"limit": {"tif": "Gtc"}}));
            assert_eq!(parent["b"], true);
            assert_eq!(parent["r"], false);
            assert_eq!(parent["s"], "0.004");
            assert_eq!(parent["p"], "45000");
            let mut resting = fixture_order("BTC", ORDER_ID, "45000", "0.004");
            resting["cloid"] = parent["c"].clone();
            let mut children = Vec::new();
            for (leg, kind, trigger, order_type) in [
                (&orders[2], "sl", "44000", "Stop Market"),
                (&orders[1], "tp", "47000", "Take Profit Market"),
            ] {
                assert_eq!(leg["b"], false);
                assert_eq!(leg["r"], true);
                assert_eq!(leg["s"], parent["s"]);
                assert_eq!(
                    leg["t"],
                    json!({"trigger": {"tpsl": kind, "triggerPx": trigger, "isMarket": true}})
                );
                children.push(json!({
                    "coin": "BTC", "side": "A", "cloid": leg["c"], "sz": leg["s"],
                    "origSz": leg["s"], "limitPx": leg["p"], "isTrigger": true,
                    "triggerPx": trigger, "orderType": order_type, "reduceOnly": true,
                }));
            }
            resting["children"] = json!(children);
            let mut open = risk_open_orders(state.risk.as_ref().unwrap());
            open.push(resting);
            state.recovery_open = Some(open);
            Some(json!({"type": "order", "data": {"statuses": [
                {"resting": {"oid": ORDER_ID}}, "waitingForFill", "waitingForFill"
            ]}}))
        }
    }
}

fn trailing_order(oid: u64) -> Value {
    let mut order = fixture_order("BTC", oid, "0", "0.001");
    order["side"] = json!("A");
    order["triggerPx"] = json!("44000");
    order["orderType"] = json!("Trailing Stop Market");
    order["reduceOnly"] = json!(true);
    order
}

#[tokio::test]
async fn native_trailing_recovers_by_exact_oid_and_blocks_unknown_outcomes() {
    for acknowledge in [false, true] {
        let venue = MockVenue::with_state(VenueState {
            protection_recovery: Some(VenueFixture::new(Order::Trailing {
                acknowledge,
                canceled: false,
            })),
            recovery_position: Some(fixture_position("BTC", "45000", "0.001", "45", "15")),
            ..VenueState::default()
        })
        .await;
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("orders.sqlite3");
        let environment = Environment::Testnet;
        let namespace = format!("restart-trailing-{acknowledge}-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
        let mut first = FixtureService::start(environment, &path, &namespace, &venue);
        first.event("fixture_ready").await;
        wait_for_state(&endpoint, "ready").await;

        let submission = command(&endpoint, TRAILING, Some("BTC"));
        tokio::pin!(submission);
        if acknowledge {
            let result = (&mut submission).await;
            assert_eq!(result["event"], "command_result", "{result}");
            assert_eq!(result["result"]["exchange"]["kind"], "trailing_stop_placed");
            assert_eq!(
                result["result"]["exchange"]["data"]["order_id"],
                TRAILING_ID
            );
        } else {
            tokio::select! {
                reply = &mut submission => panic!("The fixture did not send an ACK: {reply}"),
                _ = wait_venue(&venue, |state| !state.protection_recovery.as_ref().unwrap().posts.is_empty()) => {}
            }
        }
        kill(&mut first, &venue).await;

        let disk = Connection::open(&path).unwrap();
        let native = || {
            disk.query_row(
                "SELECT account, intent, venue_order_id, risk_reduce_only, retired
                 FROM native_order_attempts",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, bool>(3)?,
                        row.get::<_, bool>(4)?,
                    ))
                },
            )
            .unwrap()
        };
        let (account, intent, oid, reduce_only, retired) = native();
        assert_eq!(intent, TRAILING);
        assert_eq!(oid, acknowledge.then(|| TRAILING_ID.to_string()));
        assert!(reduce_only && !retired);

        // With no persisted identifier the resting trailing order itself is insufficient.
        // With an identifier, an unrelated trailing order with the same shape cannot stand in for it.
        {
            let mut state = venue.state.lock().unwrap();
            state.protection_recovery.as_mut().unwrap().requests.clear();
            if acknowledge {
                state.recovery_open = Some(vec![trailing_order(TRAILING_ID + 1)]);
            }
        }
        let mut second = FixtureService::start(environment, &path, &namespace, &venue);
        second.event("fixture_ready").await;
        let reason = if acknowledge {
            "trailing order ID"
        } else {
            "no unique venue identifier"
        };
        let waiting = wait_recovery_error(&endpoint, reason).await;
        assert_eq!(waiting["native_unconfirmed_count"], 1);
        assert_order_error(&endpoint, ORDER, "execution_recovering").await;
        assert_account_recovery(&venue, &account);
        let lookups = order_lookups(&venue);
        if acknowledge {
            assert!(
                waiting["last_error"]
                    .as_str()
                    .unwrap()
                    .contains("is unknown")
            );
            assert_eq!(lookups, [json!(TRAILING_ID)]);

            {
                let mut state = venue.state.lock().unwrap();
                state
                    .recovery_open
                    .as_mut()
                    .unwrap()
                    .push(trailing_order(TRAILING_ID));
                state.missing_balances = true;
            }
            reconnect(&venue).await;
            wait_recovery_error(&endpoint, "missing balances").await;
            assert_order_error(&endpoint, ORDER, "execution_recovering").await;
            assert!(!native().4);

            venue.state.lock().unwrap().missing_balances = false;
            reconnect(&venue).await;
            let ready = wait_for_state(&endpoint, "ready").await;
            assert_eq!(ready["pending_count"], 0);
            let open = query_at(&endpoint, "query orders", "orders", Some("BTC")).await;
            assert!(open.as_array().unwrap().iter().any(|order| {
                order["venue_order_id"] == TRAILING_ID.to_string()
                    && order["order_type"] == "TRAILING_STOP_MARKET"
                    && order["reduce_only"] == true
            }));
            assert!(!native().4);
            assert_eq!(order_lookups(&venue), lookups);

            // A later complete account sweep may retire it after an exact terminal lookup.
            {
                let mut state = venue.state.lock().unwrap();
                state
                    .recovery_open
                    .as_mut()
                    .unwrap()
                    .retain(|order| order["oid"] != TRAILING_ID);
                state.protection_recovery.as_mut().unwrap().order = Order::Trailing {
                    acknowledge: true,
                    canceled: true,
                };
            }
            reconnect(&venue).await;
            wait_for_state(&endpoint, "ready").await;
            assert!(native().4);
            assert_eq!(
                order_lookups(&venue),
                [json!(TRAILING_ID), json!(TRAILING_ID)]
            );
        } else {
            assert!(lookups.is_empty());
            assert_eq!(
                query(&endpoint, "query pending", "pending_orders").await["total"],
                1
            );
            assert!(!native().4);
        }
        assert_eq!(
            venue
                .state
                .lock()
                .unwrap()
                .protection_recovery
                .as_ref()
                .unwrap()
                .posts
                .len(),
            1
        );
        acknowledgments::assert_execution_tables_empty(&disk, 0);
        assert!(!receipt_path(&path).exists());
        acknowledgments::stop(&mut second).await;
    }
}

#[tokio::test]
async fn attached_bracket_restart_requires_each_dormant_cloid_and_complete_account_state() {
    let venue = MockVenue::with_state(VenueState {
        risk: Some(RiskVenueState::with_exposure()),
        protection_recovery: Some(VenueFixture::new(Order::Bracket)),
        ..VenueState::default()
    })
    .await;
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("orders.sqlite3");
    let environment = Environment::Testnet;
    let namespace = format!("restart-bracket-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(environment, &namespace).unwrap();
    let mut first = FixtureService::start(environment, &path, &namespace, &venue);
    first.event("fixture_ready").await;
    wait_for_state(&endpoint, "ready").await;

    let result = query_at(&endpoint, BRACKET, "protected_entry", Some("BTC")).await;
    assert_eq!(result["entry"]["venue_order_id"], ORDER_ID.to_string());
    let parent = result["entry_cloid"].as_str().unwrap().to_owned();
    let legs: Vec<_> = result["legs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|leg| {
            assert_eq!(leg["state"], "waiting_for_fill");
            assert!(leg.get("order").is_none());
            leg["cloid"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(legs.len(), 2);
    let disk = Connection::open(&path).unwrap();
    let account: String = disk
        .query_row(
            "SELECT account FROM order_intents WHERE cloid = ?1",
            [&parent],
            |row| row.get(0),
        )
        .unwrap();
    assert_bracket_reservations(&disk, &parent, &legs);
    kill(&mut first, &venue).await;

    {
        let mut state = venue.state.lock().unwrap();
        let resting = state.recovery_open.as_mut().unwrap().last_mut().unwrap();
        assert_eq!(resting["children"][1]["cloid"], legs[1]);
        // Same side, size and trigger as the original take-profit, with a different CLOID.
        resting["children"][1]["cloid"] = json!("0xffffffffffffffffffffffffffffffff");
        state.protection_recovery.as_mut().unwrap().requests.clear();
    }
    let mut second = FixtureService::start(environment, &path, &namespace, &venue);
    second.event("fixture_ready").await;
    let waiting = wait_recovery_error(&endpoint, &legs[1]).await;
    assert_eq!(waiting["pending_count"], 1);
    let pending = query(&endpoint, "query pending", "pending_orders").await;
    assert_eq!(pending["total"], 1);
    assert_eq!(pending["orders"][0]["cloid"], legs[1]);
    assert_order_error(&endpoint, ORDER, "execution_recovering").await;
    let looked_up: HashSet<_> = order_lookups(&venue)
        .into_iter()
        .map(|id| id.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(looked_up, legs.iter().cloned().collect());
    assert_bracket_reservations(&disk, &parent, &legs);

    {
        let mut state = venue.state.lock().unwrap();
        state.recovery_open.as_mut().unwrap().last_mut().unwrap()["children"][1]["cloid"] =
            json!(legs[1]);
        state.missing_balances = true;
    }
    reconnect(&venue).await;
    wait_recovery_error(&endpoint, "missing balances").await;
    assert_eq!(
        query(&endpoint, "query pending", "pending_orders").await["total"],
        0
    );
    assert_order_error(&endpoint, ORDER, "execution_recovering").await;

    {
        let mut state = venue.state.lock().unwrap();
        state.missing_balances = false;
        state.protection_recovery.as_mut().unwrap().requests.clear();
    }
    reconnect(&venue).await;
    let ready = wait_for_state(&endpoint, "ready").await;
    assert_eq!(ready["pending_count"], 0);
    assert_account_recovery(&venue, &account);

    let open = query_at(&endpoint, "query orders", "orders", Some("BTC")).await;
    let ids: HashSet<_> = open
        .as_array()
        .unwrap()
        .iter()
        .map(|order| {
            order["venue_order_id"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        })
        .collect();
    assert_eq!(ids, [ORDER_ID, OPEN_ORDER_ID].into());
    let denied = command(&endpoint, "limit buy 0.001 at 45000", Some("BTC")).await;
    assert_eq!(denied["error"]["code"], "risk_market_limit", "{denied}");
    let (_, values) = denied["error"]["message"]
        .as_str()
        .unwrap()
        .split_once("(venue ")
        .unwrap();
    let (observed, values) = values.split_once(", reserved ").unwrap();
    let (reserved, _) = values.split_once(", new ").unwrap();
    assert_eq!(observed.parse::<Decimal>().unwrap(), Decimal::from(270));
    assert_eq!(reserved.parse::<Decimal>().unwrap(), Decimal::ZERO);
    assert_bracket_reservations(&disk, &parent, &legs);

    {
        let state = venue.state.lock().unwrap();
        let posts = &state.protection_recovery.as_ref().unwrap().posts;
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["orders"][0]["c"], parent);
        assert_eq!(posts[0]["orders"][1]["c"], legs[1]);
        assert_eq!(posts[0]["orders"][2]["c"], legs[0]);
    }
    acknowledgments::assert_execution_tables_empty(&disk, 3);
    assert!(!receipt_path(&path).exists());
    acknowledgments::stop(&mut second).await;
}

fn assert_bracket_reservations(disk: &Connection, parent: &str, legs: &[String]) {
    for (cloid, reduce_only) in
        std::iter::once((parent, false)).chain(legs.iter().map(|leg| (leg.as_str(), true)))
    {
        let (intent, instrument, stored_reduce, notional, retired): (
            String,
            String,
            bool,
            Option<String>,
            i64,
        ) = disk
            .query_row(
                "SELECT i.intent, r.instrument, r.reduce_only, r.notional, i.retired_at
                 FROM order_intents i JOIN account_risk_reservations r USING (account, cloid)
                 WHERE i.cloid = ?1",
                [cloid],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(intent, BRACKET);
        assert_eq!(instrument, BTC_INSTRUMENT);
        assert_eq!(stored_reduce, reduce_only);
        assert_eq!(
            notional.map(|value| value.parse::<Decimal>().unwrap()),
            (!reduce_only).then_some(Decimal::from(180))
        );
        assert_eq!(retired, 0);
    }
}

async fn kill(service: &mut FixtureService, venue: &MockVenue) {
    service.child.kill().await.unwrap();
    assert!(!service.child.wait().await.unwrap().success());
    venue.wait_disconnected().await;
}

async fn reconnect(venue: &MockVenue) {
    let previous = venue.state.lock().unwrap().connections;
    venue.private_frames.send(Message::Close(None)).unwrap();
    wait_venue(venue, |state| state.connections > previous).await;
}

async fn wait_recovery_error(endpoint: &Endpoint, reason: &str) -> Value {
    timeout(WAIT, async {
        loop {
            let status = query(endpoint, "query status", "recovery_status").await;
            if status["state"] == "waiting_for_reconciliation"
                && status["last_error"]
                    .as_str()
                    .is_some_and(|error| error.contains(reason))
            {
                return status;
            }
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Missing reconciliation error containing {reason}"))
}

fn order_lookups(venue: &MockVenue) -> Vec<Value> {
    venue
        .state
        .lock()
        .unwrap()
        .protection_recovery
        .as_ref()
        .unwrap()
        .requests
        .iter()
        .filter(|req| req["type"] == "orderStatus")
        .map(|req| req["oid"].clone())
        .collect()
}

fn assert_account_recovery(venue: &MockVenue, account: &str) {
    let state = venue.state.lock().unwrap();
    let requests = &state.protection_recovery.as_ref().unwrap().requests;
    for request in requests {
        assert_eq!(request["user"], account, "{request}");
    }
    for kind in [
        "frontendOpenOrders",
        "clearinghouseState",
        "spotClearinghouseState",
        "userAbstraction",
    ] {
        assert!(
            requests.iter().any(|request| request["type"] == kind),
            "{requests:?}"
        );
    }
}
