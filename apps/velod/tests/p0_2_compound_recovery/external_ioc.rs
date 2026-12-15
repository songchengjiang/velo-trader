//! Terminal order evidence must agree before the daemon publishes a quantity.
use super::*;
use nautilus_model::enums::OrderType;
use serde_json::Value;

const A: &str = "0x0000000000000000000000000000d00d";
const B: &str = "0x0000000000000000000000000000beef";
const UPPER: &str = "0x0000000000000000000000000000D00D";

#[derive(Debug, Clone, Copy, Default)]
enum Window {
    #[default]
    Recent,
    Full,
    Paged,
    Duplicate,
}

#[derive(Debug)]
struct Sample {
    ids: [Option<&'static str>; 3],
    buy: bool,
    price: &'static str,
    kind: &'static str,
    window: Window,
    filled: bool,
}
impl Default for Sample {
    fn default() -> Self {
        Self {
            ids: [Some(A); 3],
            buy: false,
            price: "48500",
            kind: "Limit",
            window: Window::Recent,
            filled: false,
        }
    }
}

async fn check(sample: Sample, valid: bool) {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    let t = now_ms() - 5000;
    let side = if sample.buy { "B" } else { "A" };
    let trigger = sample.kind.starts_with("Stop");
    let [order_id, first_id, last_id] = sample.ids;
    let order = json!({
       "order":{"coin":"BTC","side":side,"limitPx":"48500","sz":"0.0030",
          "oid":72222,"timestamp":t,"origSz":"0.0100","cloid":order_id,
          "orderType":sample.kind,"tif":"Ioc","isTrigger":trigger,
          "isPositionTpsl":trigger,"triggerPx":if trigger {"55000"}else{"0"},
          "triggerCondition":"N/A","reduceOnly":true,"children":[]},
       "status":if sample.filled{"filled"}else{"canceled"},"statusTimestamp":t+10
    });
    let fill = |tid: u64, oid: u64, when: u64, qty: &str, px: &str, cid: Option<&str>| -> Value {
        json!({"coin":"BTC","px":px,"sz":qty,"side":side,"time":when,"startPosition":if sample.buy{"-0.1"}else{"0.1"},
       "dir":if sample.buy{"Close Short"}else{"Close Long"},"closedPnl":"0.0",
       "hash":format!("0x{tid:064x}"),"oid":oid,"cloid":cid,"crossed":true,"fee":"0.01","tid":tid,"feeToken":"USDC"})
    };
    let first = fill(1, 72222, t + 1, "0.003", "48500", first_id);
    let last = fill(2, 72222, t + 8, "0.004", sample.price, last_id);
    let mut rows = vec![first, last];
    let pages = match sample.window {
        Window::Recent => 0,
        Window::Duplicate => {
            let mut missing = rows[1].clone();
            missing["cloid"] = Value::Null;
            rows.insert(1, missing);
            0
        }
        Window::Full | Window::Paged => {
            let paged = matches!(sample.window, Window::Paged);
            rows.extend((0..2000).map(|i| {
                fill(
                    100 + i,
                    90000 + i,
                    if paged { t + 2 + i / 500 } else { t + 20 + i },
                    "0.001",
                    "48500",
                    None,
                )
            }));
            rows.sort_by_key(|r| r["time"].as_u64().unwrap());
            if paged { 2 } else { 1 }
        }
    };
    venue.external_ioc(order, rows);
    for cmd in ["query order 72222 for BTC", "query history for BTC"] {
        let response = daemon.command(cmd).await;
        eprintln!(
            "{cmd} {sample:?} {:?}",
            response.as_ref().err().map(|e| &e.code)
        );
        if !valid {
            assert_eq!(response.unwrap_err().code, "invalid_snapshot");
            continue;
        }
        let row = match response.unwrap().unwrap() {
            ExchangeResult::OrderStatus(Some(row)) => row,
            ExchangeResult::OrderHistory(mut rows) => {
                assert_eq!(rows.len(), 1);
                rows.remove(0)
            }
            _ => panic!("expected a terminal order"),
        };
        assert_eq!(
            row.client_order_id.map(|id| id.to_string()),
            order_id.map(str::to_owned)
        );
        assert_eq!(row.filled_qty.as_decimal(), quantity("0.007"));
        assert_eq!(row.order_status, OrderStatus::Canceled);
        assert_eq!(
            row.order_type,
            match sample.kind {
                "Market" => OrderType::Market,
                "Stop Market" => OrderType::StopMarket,
                "Stop Limit" => OrderType::StopLimit,
                _ => OrderType::Limit,
            }
        );
    }
    assert_eq!(
        venue
            .trace()
            .iter()
            .filter(|r| r["event"] == "ioc_range")
            .count(),
        2 * pages
    );
    if matches!(sample.window, Window::Recent) {
        let fills = venue_fills(&daemon).await;
        assert_eq!(fills.len(), 2);
        for (row, id) in fills.iter().zip([first_id, last_id]) {
            assert_eq!(
                row.client_order_id.map(|id| id.to_string()),
                id.map(str::to_owned)
            );
        }
        assert_eq!(fills[1].last_px.as_decimal(), quantity(sample.price));
    }
    assert!(cached_fills(&daemon).await.is_empty());
    assert!(
        matches!(exchange(&daemon,"query ledger history for BTC").await,ExchangeResult::OrderHistory(rows) if rows.is_empty())
    );
    assert_eq!(pending_orders(&daemon).await.total, 0);
    assert!(intents(&case.db_path()).is_empty());
    assert_sends(&venue, 0, 0);
    assert_eq!(venue.counts().cancel_attempts, 0);
    daemon.crash();
}

#[tokio::test]
async fn cloid_agreement_including_missing_ids() {
    for (ids, valid) in [
        ([None, Some(A), Some(B)], false),
        ([None; 3], true),
        ([None, Some(A), Some(UPPER)], true),
        ([Some(A), None, Some(UPPER)], true),
        ([Some(A), Some(B), None], false),
        ([Some(A), None, None], true),
        ([Some(A), Some(B), Some(B)], false),
    ] {
        check(
            Sample {
                ids,
                ..Sample::default()
            },
            valid,
        )
        .await;
    }
}

#[tokio::test]
async fn conflicting_identity_survives_duplicates_and_page_boundaries() {
    for window in [Window::Duplicate, Window::Full, Window::Paged] {
        check(
            Sample {
                window,
                ids: [Some(A), Some(A), Some(B)],
                ..Sample::default()
            },
            false,
        )
        .await;
        check(
            Sample {
                window,
                ids: [Some(A), Some(A), Some(UPPER)],
                ..Sample::default()
            },
            true,
        )
        .await;
    }
}

#[tokio::test]
async fn limit_price_applies_to_each_fill_on_both_sides() {
    for buy in [false, true] {
        for (price, valid) in [("44000", buy), ("48500", true), ("49000", !buy)] {
            check(
                Sample {
                    buy,
                    price,
                    ..Sample::default()
                },
                valid,
            )
            .await;
        }
        check(
            Sample {
                buy,
                filled: true,
                price: if buy { "49000" } else { "44000" },
                ..Sample::default()
            },
            false,
        )
        .await;
    }
}
#[tokio::test]
async fn page_and_trigger_prices_do_not_replace_limit_terms() {
    for window in [Window::Full, Window::Paged, Window::Duplicate] {
        check(
            Sample {
                window,
                buy: true,
                price: "49000",
                ..Sample::default()
            },
            false,
        )
        .await;
    }
    for (kind, price) in [
        ("Market", "44000"),
        ("Stop Market", "44000"),
        ("Stop Limit", "49000"),
    ] {
        check(
            Sample {
                kind,
                price,
                ..Sample::default()
            },
            true,
        )
        .await;
    }
}

fn terminal(t: u64, buy: bool, id: &str) -> Value {
    json!({"order":{"coin":"BTC","side":if buy {"B"}else{"A"},"limitPx":"48500",
        "sz":"0.003","oid":72222,"timestamp":t,"origSz":"0.010","cloid":id,
        "orderType":"Limit","tif":"Ioc","reduceOnly":true},
        "status":"canceled","statusTimestamp":t+10})
}

fn legs(t: u64, buy: bool, id: &str) -> Vec<Value> {
    [("0.003",1),("0.004",9)].into_iter().map(|(qty,dt)|json!({
        "coin":"BTC","px":"48500","sz":qty,"side":if buy {"B"} else {"A"},"time":t+dt,
        "startPosition":if buy{"-0.1"}else{"0.1"},"dir":if buy{"Close Short"}else{"Close Long"},
        "closedPnl":"0","hash":format!("0x{:064x}",t+dt),"oid":72222,"cloid":id,
        "crossed":true,"fee":"0.01","tid":t+dt,"feeToken":"USDC"
    })).collect()
}

async fn history(daemon: &Daemon, cmd: &str, expected: usize) {
    let response = daemon.account_command(cmd).await;
    if expected == 0 {
        assert_eq!(response.unwrap_err().code, "invalid_snapshot");
    } else {
        let Some(ExchangeResult::OrderHistory(rows)) = response.unwrap() else {
            panic!("history")
        };
        assert_eq!(rows.len(), expected);
        for row in rows {
            assert_eq!(row.filled_qty.as_decimal(), quantity("0.007"));
            assert_eq!(row.order_status, OrderStatus::Canceled);
        }
    }
}
async fn both_orders(
    venue: &Venue,
    daemon: &Daemon,
    mut rows: Vec<Value>,
    fills: Vec<Value>,
    expected: usize,
) {
    // Keep the last status and the complete history visible simultaneously.
    let status = rows.last().unwrap().clone();
    for _ in 0..2 {
        venue.ioc_observations(status.clone(), rows.clone(), fills.clone());
        let direct = daemon.account_command("query order 72222 for BTC").await;
        if expected == 0 {
            assert_eq!(direct.unwrap_err().code, "invalid_snapshot");
        } else {
            let Some(ExchangeResult::OrderStatus(Some(report))) = direct.unwrap() else {
                panic!("missing order")
            };
            assert_eq!(report.order_status, OrderStatus::Canceled);
            assert_eq!(report.filled_qty.as_decimal(), quantity("0.007"));
        }
        for cmd in ["query history for BTC", "query history"] {
            history(daemon, cmd, expected).await;
        }
        rows.reverse();
    }
    assert!(cached_fills(daemon).await.is_empty());
    assert_eq!(pending_orders(daemon).await.total, 0);
    assert_sends(venue, 0, 0);
    assert_eq!(venue.counts().cancel_attempts, 0);
}

#[tokio::test]
async fn historical_ioc_checks_every_terminal_before_selecting_a_row() {
    let t = now_ms() - 500;
    for buy in [false, true] {
        let first = terminal(t, buy, A);
        for dt in [0, 1] {
            let case = Case::new();
            let venue = Venue::new(case.root()).await;
            let daemon = case.spawn(&venue, &[]).await;
            connect(&daemon, &case.db_path()).await;

            for (field, value, valid) in [
                ("cloid", json!(B), false),
                ("cloid", json!(UPPER), true),
                ("limitPx", json!(if buy { "48000" } else { "49000" }), false),
                ("limitPx", json!(if buy { "49000" } else { "48000" }), false),
                ("sz", json!("0.004"), false),
                ("side", json!(if buy { "A" } else { "B" }), false),
                ("reduceOnly", json!(false), false),
                ("tif", json!("Gtc"), false),
                ("orderType", json!("Market"), false),
                ("origSz", json!("0.010001"), false),
            ] {
                let mut older = first.clone();
                older["order"][field] = value;
                older["statusTimestamp"] = json!(t + 10 - dt);
                let mut missing = first.clone();
                missing["order"]["cloid"] = Value::Null;
                both_orders(
                    &venue,
                    &daemon,
                    vec![missing, older, first.clone()],
                    legs(t, buy, A),
                    usize::from(valid),
                )
                .await;
            }
            daemon.crash();
        }
    }
}

#[tokio::test]
async fn amendments_require_an_effective_update_and_respect_each_fill_time() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    let t = now_ms() - 500;
    for buy in [false, true] {
        let final_row = terminal(t, buy, A);
        let mut before = final_row.clone();
        before["status"] = json!("open");
        before["statusTimestamp"] = json!(t);
        before["order"]["sz"] = json!("0.010");
        before["order"]["limitPx"] = json!(if buy { "49000" } else { "48000" });
        let mut update = final_row.clone();
        update["status"] = json!("open");
        update["statusTimestamp"] = json!(t + 5);
        update["order"]["sz"] = json!("0.007");
        let mut trades = legs(t, buy, A);
        trades[0]["px"] = before["order"]["limitPx"].clone();
        let rows = vec![before.clone(), update.clone(), final_row.clone()];
        both_orders(&venue, &daemon, rows.clone(), trades.clone(), 1).await;
        both_orders(&venue, &daemon, vec![before, final_row], trades.clone(), 0).await;
        trades[1]["px"] = trades[0]["px"].clone();
        both_orders(&venue, &daemon, rows, trades, 0).await;
        let mut stop = terminal(t, buy, A);
        stop["order"]["orderType"] = json!("Stop Market");
        stop["order"]["triggerPx"] = json!("55000");
        stop["status"] = json!("triggered");
        stop["statusTimestamp"] = json!(t);
        stop["order"]["sz"] = json!("0.010");
        let mut executed = terminal(t, buy, A);
        executed["order"]["orderType"] = json!("Market");
        let mut trades = legs(t, buy, A);
        trades[1]["px"] = json!(if buy { "49000" } else { "44000" });
        both_orders(
            &venue,
            &daemon,
            vec![stop.clone(), executed.clone()],
            trades.clone(),
            1,
        )
        .await;
        stop["statusTimestamp"] = json!(t + 4);
        both_orders(&venue, &daemon, vec![stop, executed], trades, 0).await;
    }
    daemon.crash();
}

#[tokio::test]
async fn reused_oid_does_not_join_distinct_instruments_or_closed_lifetimes() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    venue.list_rate_limited_markets(1);
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    let t = now_ms() - 500;
    let mut other = terminal(t, false, B);
    other["order"]["coin"] = json!("Q001");
    let mut fills = legs(t, false, B);
    for row in &mut fills {
        row["coin"] = json!("Q001");
    }
    fills.extend(legs(t, false, A));
    fills.extend(legs(t + 20, true, B));
    let mut orders = vec![terminal(t, false, A), other, terminal(t + 20, true, B)];
    for _ in 0..2 {
        venue.external_ioc(json!(orders), fills.clone());
        history(&daemon, "query history for BTC", 2).await;
        history(&daemon, "query history", 3).await;
        let ExchangeResult::Fills(all) = daemon
            .account_command("query fills")
            .await
            .unwrap()
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(all.len(), 6);
        orders.reverse();
    }
    assert!(cached_fills(&daemon).await.is_empty());
    assert_sends(&venue, 0, 0);
    daemon.crash();
}

#[tokio::test]
async fn duplicate_alias_requires_both_binding_and_unchanged_economics() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    let ExchangeResult::Order(local) = exchange(&daemon, BUY).await else {
        panic!()
    };
    let cid = local.client_order_id.unwrap();
    let oid = local.venue_order_id.to_string().parse::<u64>().unwrap();
    let wire = deterministic_cloid_hex(cid);
    let ledger = format!("query ledger order {oid} for BTC");
    until("bound",||async{matches!(exchange(&daemon,&ledger).await,ExchangeResult::OrderStatus(Some(r)) if r.client_order_id==Some(cid)).then_some(())}).await;
    daemon.command("cancel all for BTC").await.unwrap();
    venue.order_update(oid);
    until("canceled",||async{matches!(exchange(&daemon,&ledger).await,ExchangeResult::OrderStatus(Some(r)) if r.order_status==OrderStatus::Canceled).then_some(())}).await;
    let pre = venue.counts();
    let t = now_ms() - 500;
    for valid_oid in [true, false] {
        let id = if valid_oid { oid } else { 72222 };
        let mut order = terminal(t, true, &wire);
        order["order"]["oid"] = json!(id);
        let mut rows = legs(t, true, &wire);
        for row in &mut rows {
            row["oid"] = json!(id);
        }
        let mut copy = rows[0].clone();
        copy["cloid"] = json!(cid.as_str());
        rows.insert(1, copy);
        for (field, value) in [
            ("sz", "0.00300"),
            ("sz", "0.002"),
            ("fee", "0.02"),
            ("px", "48000"),
            ("closedPnl", "1"),
        ] {
            let mut fills = rows.clone();
            fills[1][field] = json!(value);
            for _ in 0..2 {
                venue.external_ioc(order.clone(), fills.clone());
                let good = valid_oid && value == "0.00300";
                for cmd in [
                    format!("query order {id} for BTC"),
                    "query history for BTC".to_owned(),
                    "query fills for BTC".to_owned(),
                ] {
                    let result = daemon.command(&cmd).await;
                    if !good {
                        assert!(matches!(
                            result.unwrap_err().code.as_str(),
                            "invalid_snapshot" | "venue_transport_error"
                        ));
                    } else {
                        match result.unwrap().unwrap() {
                            ExchangeResult::OrderStatus(Some(row)) => {
                                assert_eq!(row.filled_qty.as_decimal(), quantity("0.007"))
                            }
                            ExchangeResult::OrderHistory(rows) => {
                                assert_eq!(rows[0].filled_qty.as_decimal(), quantity("0.007"))
                            }
                            ExchangeResult::Fills(rows) => {
                                assert_eq!(rows.len(), 2);
                                assert!(rows.iter().all(|r| r.client_order_id == Some(cid)));
                            }
                            _ => panic!(),
                        }
                    }
                }
                fills.swap(0, 1);
            }
        }
    }
    assert!(
        matches!(exchange(&daemon,&ledger).await,ExchangeResult::OrderStatus(Some(r)) if r.client_order_id==Some(cid) && r.order_status==OrderStatus::Canceled && r.filled_qty.is_zero())
    );
    assert!(cached_fills(&daemon).await.is_empty());
    assert_eq!(pending_orders(&daemon).await.total, 0);
    assert_eq!(pre.order_attempts, venue.counts().order_attempts);
    assert_eq!(pre.cancel_attempts, venue.counts().cancel_attempts);
    daemon.crash();
}

#[tokio::test]
async fn history_rechecks_recent_and_clipped_page_evidence() {
    let t = now_ms() - 500;
    let mut rows = legs(t, false, A);
    let last = rows.pop().unwrap();
    // Exactly 2,000 rows. The final millisecond is visible on both the
    // clipped page and the inclusive retry.
    for i in 0..1998u64 {
        let mut pad = rows[0].clone();
        pad["oid"] = json!(80000 + i);
        pad["time"] = json!(t + 2 + i / 400);
        rows.push(pad);
    }
    rows.push(last);
    // Each assertion requires two full 2,000-row responses. Isolate the
    // allowance per command so a previous request cannot consume its budget.
    for clipped_page in [false, true] {
        for cmd in [
            "query order 72222 for BTC",
            "query history for BTC",
            "query history",
        ] {
            let case = Case::new();
            let venue = Venue::new(case.root()).await;
            let daemon = case.spawn(&venue, &[]).await;
            connect(&daemon, &case.db_path()).await;
            venue.external_ioc(terminal(t, false, A), rows.clone());
            venue.conflict_on_overlap(clipped_page);
            let error = daemon.account_command(cmd).await.unwrap_err();
            eprintln!(
                "overlap clipped={clipped_page} cmd={cmd} result={}",
                error.code
            );
            assert_eq!(error.code, "invalid_snapshot");
            assert_eq!(
                venue
                    .trace()
                    .iter()
                    .filter(|r| r["event"] == "ioc_range")
                    .count(),
                2
            );
            assert!(cached_fills(&daemon).await.is_empty());
            assert_sends(&venue, 0, 0);
            assert_eq!(venue.counts().cancel_attempts, 0);
            daemon.crash();
        }
    }
}

#[tokio::test]
async fn earliest_close_bounds_fills_even_with_a_later_identical_notice() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    let t = now_ms() - 1000;
    let last = terminal(t, true, A);
    let mut early = last.clone();
    early["statusTimestamp"] = json!(t + 5);
    let mut rows = vec![early, last.clone()];
    let mut fills = legs(t, true, A);
    both_orders(&venue, &daemon, rows.clone(), fills.clone(), 0).await;
    fills[1]["time"] = json!(t + 5);
    both_orders(&venue, &daemon, rows.clone(), fills.clone(), 1).await;
    // A surplus trade after the first terminal cannot be silently dropped
    // even if enough volume was already executed exactly at the boundary.
    fills.push(legs(t, true, A).remove(1));
    fills[2]["tid"] = json!(99555);
    fills[2]["hash"] = json!(format!("0x{:064x}", 99555));
    both_orders(&venue, &daemon, rows.clone(), fills, 0).await;
    rows[0]["status"] = json!("open");
    rows[0]["order"]["sz"] = json!("0.007");
    both_orders(&venue, &daemon, rows, legs(t, true, A), 1).await;
    venue.ioc_observations(last, vec![], legs(t, true, A));
    assert_eq!(
        daemon
            .command("query order 72222 for BTC")
            .await
            .unwrap_err()
            .code,
        "invalid_snapshot"
    );
    assert!(cached_fills(&daemon).await.is_empty());
    assert_sends(&venue, 0, 0);
    daemon.crash();
}

#[tokio::test]
async fn paired_order_and_history_require_the_limit_at_execution() {
    for buy in [true, false] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let daemon = case.spawn(&venue, &[]).await;
        connect(&daemon, &case.db_path()).await;
        let t = now_ms() - 500;
        let last = terminal(t, buy, A);
        let better = if buy { "48000" } else { "49000" };
        let worse = if buy { "49000" } else { "48000" };
        let mut before = last.clone();
        before["status"] = json!("open");
        before["order"]["sz"] = json!("0.010");
        before["statusTimestamp"] = json!(t);
        let mut amended = before.clone();
        amended["order"]["sz"] = json!("0.007");
        amended["statusTimestamp"] = json!(t + 5);
        for (first, px, at, ok) in [
            (better, "48500", 1, 0),
            (better, better, 1, 1),
            (worse, worse, 1, 1),
            (better, worse, 1, 0),
            (better, "48500", 5, 0),
            (better, better, 5, 1),
            (worse, worse, 5, 0),
        ] {
            before["order"]["limitPx"] = json!(first);
            let mut fills = legs(t, buy, A);
            fills[0]["px"] = json!(px);
            fills[0]["time"] = json!(t + at);
            both_orders(
                &venue,
                &daemon,
                vec![before.clone(), amended.clone(), last.clone()],
                fills,
                ok,
            )
            .await;
        }
        daemon.crash();
    }
}

#[tokio::test]
async fn reused_oid_projects_only_the_matching_venue_lifetime() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    let ExchangeResult::Order(local) = exchange(&daemon, BUY).await else {
        panic!()
    };
    let cid = local.client_order_id.unwrap();
    let oid = local.venue_order_id.to_string().parse::<u64>().unwrap();
    let wire = deterministic_cloid_hex(cid);
    let ledger = format!("query ledger order {oid} for BTC");
    until("bound",||async{matches!(exchange(&daemon,&ledger).await,ExchangeResult::OrderStatus(Some(r)) if r.client_order_id==Some(cid)).then_some(())}).await;
    daemon.command("cancel all for BTC").await.unwrap();
    venue.order_update(oid);
    let local = until("canceled", || async {
        match exchange(&daemon, &ledger).await {
            ExchangeResult::OrderStatus(Some(row)) if row.order_status == OrderStatus::Canceled => {
                Some(row)
            }
            _ => None,
        }
    })
    .await;
    let pre = venue.counts();
    let current = local.ts_accepted.as_millis();
    let mut active = terminal(current, true, &wire);
    active["order"]["oid"] = json!(oid);
    active["order"]["tif"] = json!("Gtc");
    active["order"]["reduceOnly"] = json!(false);
    active["order"]["limitPx"] = json!("49000");
    let direct = format!("query order {oid} for BTC");
    for start in [current - 60_000, current - 11, current + 11] {
        let mut other = terminal(start, true, A);
        other["order"]["oid"] = json!(oid);
        other["order"]["cloid"] = Value::Null;
        let mut trades = legs(start, true, A);
        for trade in &mut trades {
            trade["cloid"] = Value::Null;
        }
        trades.extend(legs(current, true, &wire));
        for trade in &mut trades {
            trade["oid"] = json!(oid);
        }
        let mut history = vec![active.clone(), other.clone()];
        if start == current - 11 {
            // A delayed cancellation reminder for the old IOC arrives
            // after the GTC's fills. It cannot swallow their lifetime.
            let mut reminder = other.clone();
            reminder["statusTimestamp"] = json!(current + 12);
            history.push(reminder);
        }
        for status in [&other, &active] {
            history.reverse();
            trades.reverse();
            venue.ioc_observations(status.clone(), history.clone(), trades.clone());
            let ExchangeResult::OrderStatus(Some(order)) = exchange(&daemon, &direct).await else {
                panic!()
            };
            let expected = (status["order"]["timestamp"] == current).then_some(cid);
            assert_eq!(order.client_order_id, expected);
            let Some(ExchangeResult::OrderHistory(rows)) =
                daemon.account_command("query history").await.unwrap()
            else {
                panic!()
            };
            assert_eq!(rows.len(), 2);
            for row in rows {
                assert_eq!(
                    row.client_order_id,
                    (row.ts_accepted.as_millis() == current).then_some(cid)
                );
            }
            for cmd in ["query fills", "query fills for BTC"] {
                let Some(ExchangeResult::Fills(rows)) = daemon.account_command(cmd).await.unwrap()
                else {
                    panic!()
                };
                assert_eq!(rows.len(), 4);
                for row in rows {
                    assert_eq!(
                        row.client_order_id,
                        (current..=current + 10)
                            .contains(&row.ts_event.as_millis())
                            .then_some(cid)
                    );
                }
            }
        }
    }
    assert_eq!(pre.order_attempts, venue.counts().order_attempts);
    assert_eq!(pre.cancel_attempts, venue.counts().cancel_attempts);
    assert!(cached_fills(&daemon).await.is_empty());
    assert_eq!(pending_orders(&daemon).await.total, 0);
    daemon.crash();
}

// A canceled IOC claiming all its size remains needs the same history and
// account-wide fill coverage as a nonzero claim. Exercise all three views.
async fn check_zero(daemon: &Daemon, expected: Result<usize, &str>) {
    for cmd in [
        "query order 72222 for BTC",
        "query history for BTC",
        "query history",
    ] {
        let result = daemon.account_command(cmd).await;
        let expected_rows = match expected {
            Ok(count) => count,
            Err(code) => {
                assert_eq!(result.unwrap_err().code, code, "{cmd}");
                continue;
            }
        };
        let row = match result.unwrap().unwrap() {
            ExchangeResult::OrderStatus(Some(row)) => row,
            ExchangeResult::OrderHistory(mut rows) => {
                assert_eq!(rows.len(), expected_rows);
                rows.sort_by_key(|r| r.ts_accepted);
                if expected_rows == 2 {
                    assert_eq!(rows[1].filled_qty.as_decimal(), quantity("0.007"));
                }
                rows.remove(0)
            }
            _ => panic!("{cmd}"),
        };
        assert_eq!(row.order_status, OrderStatus::Canceled);
        assert!(row.filled_qty.is_zero());
        assert_eq!(row.quantity.as_decimal(), quantity("0.010"));
        assert!(row.cancel_reason.is_none());
    }
}

#[tokio::test]
async fn zero_ioc_claim_checks_history_and_actual_trades() {
    for buy in [false, true] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let daemon = case.spawn(&venue, &[]).await;
        connect(&daemon, &case.db_path()).await;
        let t = now_ms() - 1000;
        let mut zero = terminal(t, buy, A);
        zero["order"]["sz"] = json!("0.010");
        let mut early = terminal(t, buy, A);
        early["statusTimestamp"] = json!(t + 5);
        let mut fills = legs(t, buy, A);
        fills[1]["time"] = json!(t + 4);
        let mut rows = vec![early, zero.clone()];
        for _ in 0..2 {
            venue.ioc_observations(zero.clone(), rows.clone(), fills.clone());
            check_zero(&daemon, Err("invalid_snapshot")).await;
            rows.reverse();
        }
        venue.ioc_observations(zero.clone(), vec![], vec![]);
        assert_eq!(
            daemon
                .command("query order 72222 for BTC")
                .await
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );
        // A venue "filled" with the full remainder also decodes as
        // Canceled. Neither that spelling nor a specific cancel reason
        // may bypass the same check.
        for status in ["canceled", "filled", "reduceOnlyCanceled"] {
            let mut claim = zero.clone();
            claim["status"] = json!(status);
            venue.external_ioc(claim, fills.clone());
            check_zero(&daemon, Err("invalid_snapshot")).await;
        }
        venue.external_ioc(zero.clone(), vec![]);
        check_zero(&daemon, Ok(1)).await;
        venue.external_ioc(zero, vec![json!({"oid":72222})]);
        check_zero(&daemon, Err("venue_transport_error")).await;
        assert!(cached_fills(&daemon).await.is_empty());
        assert_eq!(pending_orders(&daemon).await.total, 0);
        assert!(intents(&case.db_path()).is_empty());
        assert_sends(&venue, 0, 0);
        assert_eq!(venue.counts().cancel_attempts, 0);
        daemon.crash();
    }
}

#[tokio::test]
async fn zero_ioc_claim_backfills_only_the_relevant_lifetimes() {
    enum Hidden {
        None,
        AtClose,
        Malformed,
    }
    for buy in [false, true] {
        // Give each case a fresh account request budget so the malformed
        // page is actually read and distinguished from a quota timeout.
        for sample in [Hidden::None, Hidden::AtClose, Hidden::Malformed] {
            let case = Case::new();
            let venue = Venue::new(case.root()).await;
            venue.list_rate_limited_markets(1);
            let daemon = case.spawn(&venue, &[]).await;
            connect(&daemon, &case.db_path()).await;
            let t = now_ms() - 5000;
            let mut zero = terminal(t, buy, A);
            zero["order"]["sz"] = json!("0.010");
            let mut other = legs(t, buy, B);
            for fill in &mut other {
                fill["coin"] = json!("Q001");
            }
            let mut rows = vec![zero.clone(), terminal(t + 20, buy, B)];
            other.extend(legs(t + 20, buy, B));
            // Saturate the raw account page with a different instrument. This
            // hides even a matching trade exactly on the cancellation boundary.
            let template = other[0].clone();
            other.extend((0..2000u64).map(|n| {
                let mut fill = template.clone();
                fill["time"] = json!(t + 50 + n);
                fill["tid"] = json!(n + 100);
                fill["hash"] = json!(format!("0x{:064x}", n + 100));
                fill["oid"] = json!(n + 90000);
                fill
            }));
            let expected = match sample {
                Hidden::None => Ok(2),
                Hidden::AtClose => {
                    let mut hidden = legs(t, buy, A).remove(0);
                    hidden["time"] = json!(t + 10);
                    hidden["tid"] = json!(99777);
                    hidden["hash"] = json!(format!("0x{:064x}", 99777));
                    other.insert(2, hidden);
                    rows.reverse();
                    Err("invalid_snapshot")
                }
                Hidden::Malformed => {
                    other.insert(2, json!({"time":t+10, "oid":72222}));
                    Err("venue_transport_error")
                }
            };
            venue.ioc_observations(zero, rows, other);
            check_zero(&daemon, expected).await;
            let ranges: Vec<_> = venue
                .trace()
                .into_iter()
                .filter(|r| r["event"] == "ioc_range")
                .collect();
            assert_eq!(ranges.len(), 3);
            for (index, range) in ranges.iter().enumerate() {
                assert_eq!(range["start"], t);
                assert_eq!(range["end"], if index == 0 { t + 10 } else { t + 30 });
            }
            assert!(cached_fills(&daemon).await.is_empty());
            assert!(
                matches!(exchange(&daemon,"query ledger history for BTC").await, ExchangeResult::OrderHistory(rows) if rows.is_empty())
            );
            assert_eq!(pending_orders(&daemon).await.total, 0);
            assert!(intents(&case.db_path()).is_empty());
            assert_sends(&venue, 0, 0);
            assert_eq!(venue.counts().cancel_attempts, 0);
            daemon.crash();
        }
    }
}
