//! Exercise the real WS timeout, account reconciliation and cancel ACK.
use super::*;
use velo_command::command::Command;

pub(super) fn history(state: &MockLiveState, user: &Value) -> Value {
    let Some((start, status)) = *state.native_twap.lock().unwrap() else {
        return json!([]);
    };
    json!([{
        "twapId":42,"time":start/1000,"status":{"status":status},
        "state":{"user":user,"coin":"BTC","side":"B","sz":"0.002","executedSz":"0",
            "executedNtl":"0","reduceOnly":false,"minutes":5,"randomize":false,"timestamp":start}
    }])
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
            state.native_twap.lock().unwrap().as_mut().unwrap().1 = "terminated";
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
