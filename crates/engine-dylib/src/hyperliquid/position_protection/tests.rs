use nautilus_hyperliquid::{common::enums::HyperliquidEnvironment, http::HyperliquidHttpClient};
use nautilus_model::{enums::OrderType, instruments::CryptoPerpetual};
use serde_json::json;

use super::*;
use crate::hyperliquid::{HTTP_TIMEOUT_SECS, btc_perpetual_from_meta};

const STOP_OID: u64 = 9_007_199_254_740_993;
const TAKE_OID: u64 = 9_007_199_254_740_994;
const TAKE_CLOID: &str = "0x00112233445566778899aabbccddeeff";

#[test]
fn snapshot_selects_native_and_legacy_full_protection_among_fixed_orders() {
    let mut take = stop_row();
    take["oid"] = json!(TAKE_OID);
    take["orderType"] = json!("Take Profit Limit");
    take["triggerPx"] = json!("100001");
    take["limitPx"] = json!("100000");
    take["origSz"] = json!("0.00345");
    take["sz"] = json!("0.00245");
    take["cloid"] = json!(TAKE_CLOID);
    let mut other_asset = stop_row();
    other_asset["coin"] = json!("ETH");
    let mut other_side = stop_row();
    other_side["side"] = json!("B");
    let mut standalone = stop_row();
    standalone["isPositionTpsl"] = json!(false);
    let mut partial = take.clone();
    partial["oid"] = json!(TAKE_OID + 1);
    partial["cloid"] = json!("0x00112233445566778899aabbccddeefa");
    partial["triggerActivated"] = json!(true);
    let entry = json!({"coin": "BTC", "isPositionTpsl": false, "children": [stop_row()]});

    let orders = parse_snapshot_with_managed(
        json!([
            take,
            entry,
            other_asset,
            other_side,
            standalone,
            partial,
            stop_row()
        ]),
        &HashSet::from([TAKE_CLOID.to_owned()]),
    )
    .unwrap();
    let [take, stop] = orders.as_slice() else {
        panic!("expected only the active BTC position TP/SL: {orders:?}");
    };
    assert_eq!(take.kind, ProtectionKind::TakeProfit);
    assert_eq!(take.oid, TAKE_OID);
    assert_eq!(take.trigger, Price::from("100001"));
    assert_eq!(take.quantity, Quantity::from("0.00245"));
    assert_eq!(take.cloid.as_deref(), Some(TAKE_CLOID));
    assert!(!take.is_market);
    assert_eq!(take.report.order_type, OrderType::LimitIfTouched);
    assert_eq!(take.report.quantity, Quantity::from("0.00345"));

    assert_eq!(stop.kind, ProtectionKind::StopLoss);
    assert_eq!(stop.oid, STOP_OID);
    assert_eq!(stop.trigger, Price::from("80000"));
    assert!(stop.quantity.is_zero());
    assert!(stop.cloid.is_none());
    assert!(stop.is_market);
    assert_eq!(stop.report.order_type, OrderType::StopMarket);
    assert_eq!(stop.report.trigger_type, Some(TriggerType::MarkPrice));
}

#[test]
fn snapshot_recognizes_fixed_protection_only_by_its_exact_tracked_cloid() {
    let mut fixed = stop_row();
    fixed["isPositionTpsl"] = json!(false);
    fixed["sz"] = json!("0.00345");
    fixed["origSz"] = json!("0.00345");
    fixed["cloid"] = json!(TAKE_CLOID);
    let mut external = fixed.clone();
    external["oid"] = json!(TAKE_OID);
    external["cloid"] = json!("0x00112233445566778899aabbccddeefa");
    let parent = json!({"coin": "BTC", "isPositionTpsl": false, "children": [fixed.clone()]});
    let tracked = HashSet::from([TAKE_CLOID.to_owned()]);

    assert!(
        parse_snapshot(json!([fixed.clone(), external.clone()]))
            .unwrap()
            .is_empty()
    );
    let orders =
        parse_snapshot_with_managed(json!([parent, external, fixed.clone()]), &tracked).unwrap();
    let [protection] = orders.as_slice() else {
        panic!("expected only the tracked top-level protection order: {orders:?}");
    };
    assert_eq!(protection.oid, STOP_OID);
    assert_eq!(protection.cloid.as_deref(), Some(TAKE_CLOID));
    assert_eq!(protection.quantity, Quantity::from("0.00345"));

    fixed["reduceOnly"] = json!(false);
    let error = parse_snapshot_with_managed(json!([fixed]), &tracked).unwrap_err();
    assert_eq!(error.code, "protection_snapshot_invalid");
}

#[test]
fn snapshot_rejects_ambiguous_active_btc_protection() {
    for (field, unsupported) in [
        ("isPositionTpsl", Value::Null),
        ("isTrigger", json!(false)),
        ("triggerActivated", json!(true)),
        ("reduceOnly", json!(false)),
        ("orderType", json!("Trailing Stop")),
        ("oid", json!("9007199254740993")),
        ("triggerPx", json!("0.0")),
        ("cloid", json!("not-a-cloid")),
        ("sz", json!("-0.01")),
        ("sz", json!("0.01")),
    ] {
        let mut row = stop_row();
        row[field] = unsupported;
        let error = parse_snapshot(json!([row])).unwrap_err();
        assert_eq!(error.code, "protection_snapshot_invalid", "{field}");
    }
    assert!(parse_snapshot(json!([stop_row(), stop_row()])).is_err());
    assert!(parse_snapshot(json!({"unexpected": "shape"})).is_err());
}

fn parse_snapshot(response: Value) -> Result<Vec<PositionProtectionOrder>, SubmitError> {
    parse_snapshot_with_managed(response, &HashSet::new())
}

fn parse_snapshot_with_managed(
    response: Value,
    managed_cloids: &HashSet<String>,
) -> Result<Vec<PositionProtectionOrder>, SubmitError> {
    parse_full_position_protection(
        response,
        &instrument(),
        AccountId::from("HYPERLIQUID-001"),
        OrderSide::Sell,
        managed_cloids,
        1_700_000_000_100_000_000_u64.into(),
    )
}

fn instrument() -> CryptoPerpetual {
    let http = HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, HTTP_TIMEOUT_SECS, None)
        .unwrap();
    let metadata =
        serde_json::from_value(json!({"universe": [{"name": "BTC", "szDecimals": 5}]})).unwrap();
    btc_perpetual_from_meta(&http, &metadata).unwrap()
}

fn stop_row() -> Value {
    json!({
        "coin": "BTC", "side": "A", "limitPx": "79600", "sz": "0.0", "origSz": "0.0",
        "oid": STOP_OID, "timestamp": 1_700_000_000_000_u64, "isTrigger": true,
        "triggerPx": "80000", "isPositionTpsl": true, "reduceOnly": true, "orderType": "Stop Market",
        "children": [], "tif": null, "cloid": null,
    })
}
