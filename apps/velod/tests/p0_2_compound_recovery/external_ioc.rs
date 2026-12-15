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
