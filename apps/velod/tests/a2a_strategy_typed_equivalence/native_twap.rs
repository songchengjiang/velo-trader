//! Exercise the real WS timeout, account reconciliation and cancel ACK.
use super::*;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::identifiers::ClientOrderId;
use velo_command::{command::Command, protocol::ExchangeResult};
use velo_engine_core::risk_guard::ProposedRiskOrder;

#[derive(Default)]
pub(super) struct MockPlans {
    pub start: Option<u64>,
    pub ack: bool,
    pub submits: usize,
    pub reduction: bool,
    pub rows: Option<Vec<(u64, &'static str)>>,
    pub executed: Option<&'static str>,
    pub slices: Vec<Value>,
    pub echo_orders: bool,
    pub orders: Vec<Value>,
}

pub(super) fn history(state: &MockLiveState, user: &Value) -> Value {
    let plans = state.native_twap.lock().unwrap();
    let Some(start) = plans.start else {
        return json!([]);
    };
    let reduce = plans.reduction;
    let rows = plans.rows.as_deref().unwrap_or(&[(42, "activated")]);
    let (side, size) = if reduce {
        ("A", "0.006")
    } else {
        ("B", "0.002")
    };
    Value::Array(
        rows.iter()
            .map(|&(id, status)| {
                json!({
                    "twapId":id,"time":start/1000,"status":{"status":status},
                    "state":{"user":user,"coin":"BTC","side":side,"sz":size,
                        "executedSz":plans.executed.unwrap_or("0"),"executedNtl":"0",
                        "reduceOnly":reduce,"minutes":5,"randomize":false,"timestamp":start}
                })
            })
            .collect(),
    )
}

#[test]
fn lost_native_twap_ack_reconciles_exactly_one_parent_until_terminal() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            timeout(Duration::from_secs(5), async {
                while ctx.require_current_account().is_err() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            let place = Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
            let err = ctx.execute_manual_command(&place, None).await.unwrap_err();
            assert_eq!(err.code, "twap_order_outcome_unknown", "{err}");
            let verify = |active: bool| {
                let risk = ctx.risk_gate().status();
                assert_eq!(risk.open_orders_count, usize::from(active));
                assert_eq!(
                    risk.total_open_notional,
                    if active {
                        Decimal::from(103)
                    } else {
                        Decimal::ZERO
                    }
                );
            };
            verify(true);
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
                verify(true);
            }
            let cancel = Command::parse_repl("twap cancel 42 -s BTC").unwrap();
            ctx.execute_manual_command(&cancel, None).await.unwrap();
            ctx.reconcile_account_recovery().await.unwrap();
            verify(true);
            state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                verify(false);
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn ambiguous_native_twap_cannot_bind_a_later_candidate() {
    for first_terminal in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                timeout(Duration::from_secs(5), async {
                    while ctx.require_current_account().is_err() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
                let a = (42, "activated");
                let b = (43, "activated");
                let c = (44, "activated");
                let end = (44, "terminated");
                let rows = |rows| state.native_twap.lock().unwrap().rows = Some(rows);
                rows(vec![a, b]);
                let place = Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
                let err = ctx.execute_manual_command(&place, None).await.unwrap_err();
                assert_eq!(err.code, "twap_order_outcome_unknown");
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let cids = || {
                    ctx.risk_gate()
                        .close_reservations(id, OrderSide::Buy)
                        .into_iter()
                        .map(|r| {
                            assert_eq!(r.remaining_qty, Decimal::new(2, 3));
                            r.client_order_id
                        })
                        .collect::<std::collections::HashSet<_>>()
                };
                let original = cids();
                assert_eq!(original.len(), 1);
                let verify = |parents: usize| {
                    let active = cids();
                    assert!(original.is_subset(&active));
                    assert_eq!(active.len(), parents + 1);
                    let status = ctx.risk_gate().status();
                    let pending = ctx.recovery_status().native_unconfirmed_count;
                    eprintln!(
                        "terminal={first_terminal} n={parents} U={pending} reserve={}",
                        status.total_open_notional
                    );
                    assert_eq!(pending, 1);
                    assert_eq!(status.open_orders_count, parents + 1);
                    assert_eq!(
                        status.total_open_notional,
                        Decimal::from(103 * (parents + 1))
                    );
                };
                for _ in 0..2 {
                    ctx.reconcile_account_recovery().await.unwrap();
                    verify(2);
                }
                let ab = cids();
                let third = if first_terminal { end } else { c };
                rows(vec![a, b, third]);
                *state.current_qty.lock().unwrap() = Some("malformed");
                assert!(ctx.reconcile_account_recovery().await.is_err());
                verify(2);
                *state.current_qty.lock().unwrap() = None;
                ctx.reconcile_account_recovery().await.unwrap();
                verify(if first_terminal { 2 } else { 3 });
                assert!(ab.is_subset(&cids()));
                rows(vec![end]);
                ctx.reconcile_account_recovery().await.unwrap();
                verify(2);
                assert_eq!(ab, cids());
                rows(vec![(42, "finished"), (43, "terminated"), end]);
                ctx.reconcile_account_recovery().await.unwrap();
                verify(0);
                rows(vec![]);
                ctx.reconcile_account_recovery().await.unwrap();
                verify(0);
                let err = ctx.execute_manual_command(&place, None).await.unwrap_err();
                assert_eq!(err.code, "twap_unconfirmed", "{err}");
                assert!(err.message.contains("ambiguous"), "{err}");
                assert_eq!(state.native_twap.lock().unwrap().submits, 1);
                verify(0);
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn terminal_slice_progress_blocks_opening_until_verified_positions() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) =
            mock_live_host(None, false, None, Some(125.into())).await;
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            timeout(Duration::from_secs(5), async {
                while ctx.require_current_account().is_err() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let gate = ctx.risk_gate();
            let try_add = |usd: u32| {
                let order = ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("RACE"),
                    instrument_id: id,
                    strategy_id: None,
                    side: OrderSide::Buy,
                    price: Price::from("50000"),
                    quantity: Decimal::from(usd) / Decimal::from(50000),
                    reduce_only: false,
                    notional: None,
                    is_resting_limit: true,
                };
                let result = gate.admit(std::slice::from_ref(&order));
                if result.is_ok() {
                    gate.release(&order.client_order_id);
                }
                result
            };
            state.native_twap.lock().unwrap().ack = true;
            ctx.execute_manual_command(
                &Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap(),
                None,
            )
            .await
            .unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            assert_eq!(try_add(40).unwrap_err().code, "risk_market_limit");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.executed = Some("0.001");
                p.rows = Some(vec![(42, "terminated")]);
            }
            *state.current_qty.lock().unwrap() = Some("0.001");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            try_add(40).unwrap();
            let time = get_atomic_clock_realtime().get_time_ms();
            state
                .native_twap
                .lock()
                .unwrap()
                .slices
                .push(json!({"twapId":42,"fill":{
                    "coin":"BTC","px":"50000","sz":"0.002","side":"B","time":time,
                    "startPosition":"0","dir":"Open Long","closedPnl":"0","hash":"0xabc","oid":900,
                    "crossed":true,"fee":"0.02","tid":700,"feeToken":"USDC"
                }}));
            let query = Command::parse_repl("query twap 42").unwrap();
            let Some(ExchangeResult::TwapHistory(rows)) = ctx
                .execute_manual_command(&query, None)
                .await
                .unwrap()
                .exchange
            else {
                panic!("missing TWAP")
            };
            assert_eq!(rows[0].executed_size, Decimal::new(2, 3));
            let decision = try_add(40);
            eprintln!(
                "terminal 0.001 -> 0.002, blocking={}, plus 40: {decision:?}",
                gate.reconcile_blocking()
            );
            assert_eq!(decision.unwrap_err().code, "recovery_in_progress");
            *state.current_qty.lock().unwrap() = Some("malformed");
            assert!(ctx.reconcile_account_recovery().await.is_err());
            assert!(gate.reconcile_blocking());
            *state.current_qty.lock().unwrap() = Some("0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(!gate.reconcile_blocking());
            let err = try_add(40).unwrap_err();
            assert_eq!(err.code, "risk_market_limit");
            assert!(err.message.contains("140"), "{err}");
            try_add(20).unwrap();
            ctx.execute_manual_command(&query, None).await.unwrap();
            assert!(
                !gate.reconcile_blocking(),
                "identical progress must not re-block"
            );
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
