use super::*;
use velo_command::command::{Amount, Command, Side};

// The old trade arrives before its cancel summary and before the venue
// acknowledges the replacement. Both trades share one client order ID.
pub(super) fn replace(
    state: &MockLiveState,
    action: &Value,
    mut old: Value,
    updates: &mut Vec<Value>,
) -> (Value, Value, Value) {
    let order = &action["order"];
    let oid = state.next_oid.fetch_add(1, Ordering::SeqCst);
    let time = nautilus_core::time::get_atomic_clock_realtime().get_time_ms();
    let fill = |id: &Value, qty: &str, px: &Value, tid: u64, start: &str| {
        json!({"channel":"userEvents", "data":{"fills":[{
            "coin":"BTC","px":px,"sz":qty,"side":"B","time":time,
            "startPosition":start,"dir":"Open Long","closedPnl":"0.0",
            "hash":"0x01","oid":id,"crossed":true,"fee":"0.01","tid":tid,
            "feeToken":"USDC","cloid":order["c"]
        }]}})
    };
    let first = fill(&old["oid"], "0.00165", &old["limitPx"], 911, "0");
    old["sz"] = json!("0.01835");
    updates.push(json!({"order":old,"status":"canceled","statusTimestamp":time}));
    let new = json!({"coin":"BTC","side":"B","limitPx":order["p"],"sz":"0.0",
        "origSz":order["s"],"oid":oid,"cloid":order["c"],"timestamp":time});
    updates.push(json!({"order":new,"status":"filled","statusTimestamp":time}));
    let last = fill(
        &json!(oid),
        order["s"].as_str().unwrap(),
        &order["p"],
        912,
        "0.00165",
    );
    let reply = json!({"type":"order","data":{"statuses":[{"filled":{
        "oid":oid,"totalSz":order["s"],"avgPx":order["p"],"cloid":order["c"]
    }}]}});
    (first, reply, last)
}

#[test]
fn both_legs_settle_and_only_a_matching_snapshot_restores_openings() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) =
            mock_host(None, false, None, None, false, BookFeedMode::Compact).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            let tick = || tokio::time::sleep(Duration::from_millis(5));
            timeout(WAIT, async {
                while !gates.recovery.state().ready {
                    tick().await;
                }
            })
            .await?;
            state.charge_taker.store(true, Ordering::Release);
            state.fill_both_legs.store(true, Ordering::Release);
            let btc = ctx.resolve_instrument("BTC").unwrap().id();
            let buy = Command::Limit {
                side: Side::Buy,
                amount: Amount::Base(Decimal::new(2, 2)),
                price: 49_999.into(),
                tif: None,
                post_only: false,
                reduce_only: false,
                sl: None,
                tp: None,
                symbol: Some("BTC".into()),
                ttl_ms: None,
            };
            ctx.execute_manual_command(&buy, None).await.unwrap();
            let id = ctx
                .node
                .cache
                .borrow()
                .orders_open_refs(None, Some(&btc), None, None, None)[0]
                .client_order_id();
            let amend = Command::Amend {
                order_id: id.to_string(),
                price: Some(50_000.into()),
                amount: Some(Amount::Base(Decimal::new(1, 2))),
                symbol: Some("BTC".into()),
            };
            ctx.execute_manual_command(&amend, None).await.unwrap();
            let total = Decimal::new(1165, 5);
            timeout(WAIT, async {
                while ctx
                    .node
                    .cache
                    .borrow()
                    .order(&id)
                    .unwrap()
                    .filled_qty()
                    .as_decimal()
                    != total
                {
                    tick().await;
                }
            })
            .await?;
            // REST still claims the account is flat. It must not create a
            // fictitious short against the two confirmed long fills.
            assert!(ctx.reconcile_account_recovery().await.is_err());
            assert!(gates.acquire_order_guard(true).is_err());
            let before = state.next_oid.load(Ordering::SeqCst);
            assert!(ctx.execute_manual_command(&buy, None).await.is_err());
            assert_eq!(state.next_oid.load(Ordering::SeqCst), before);
            let verify = || {
                let cache = ctx.node.cache.borrow();
                let order = cache.order(&id).unwrap();
                assert!(order.is_closed());
                assert!(order.leaves_qty().is_zero());
                assert_eq!(order.filled_qty().as_decimal(), total);
                let positions = cache.positions_open_refs(None, Some(&btc), None, None, None);
                assert_eq!(positions.len(), 1);
                assert_eq!(positions[0].signed_decimal_qty(), total);
                assert_eq!(positions[0].trade_ids.len(), 2);
            };
            verify();
            *state.current_qty.lock().unwrap() = Some("0.01165");
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(gates.acquire_order_guard(true).is_ok());
            verify();
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
