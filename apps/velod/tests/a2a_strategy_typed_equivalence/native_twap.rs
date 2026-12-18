//! Exercise the real WS timeout, account reconciliation and cancel ACK.
use super::*;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::identifiers::ClientOrderId;
use velo_command::{command::Command, protocol::ExchangeResult};
use velo_engine_core::risk_guard::ProposedRiskOrder;
use velod::live_host::LiveNodeContext;

#[derive(Default)]
pub(super) struct MockPlans {
    pub start: Option<u64>,
    pub ack: bool,
    pub submits: usize,
    pub cancels: usize,
    pub pause: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    pub reduction: bool,
    pub terminate_on_cancel: bool,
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

async fn ready(ctx: &LiveNodeContext) {
    ctx.wait_until_running(Duration::from_secs(5))
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while ctx.require_current_account().is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

// Two command sessions share one account. Let the second act only after
// the first has read positions, before it gets the rest of the account.
async fn during_account_read(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    other: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    let (ready, entered) = tokio::sync::oneshot::channel();
    let (resume, wait) = tokio::sync::oneshot::channel();
    state.native_twap.lock().unwrap().pause = Some((ready, wait));
    let (staged, ()) = tokio::join!(ctx.reconcile_account_recovery(), async {
        timeout(Duration::from_secs(5), entered)
            .await
            .unwrap()
            .unwrap();
        other.await;
        resume.send(()).unwrap();
    });
    staged
}

fn set_slice(state: &MockLiveState, size: &str) {
    let mut plans = state.native_twap.lock().unwrap();
    // Reveal progressively longer prefixes of the same three executions.
    // All took place at activation, before the first terminal account read.
    let time = plans.start.unwrap();
    let count = match size {
        "0.0015" => 2,
        "0.002" => 3,
        _ => panic!("unexpected slice total"),
    };
    plans.slices = [("0.001", "0"), ("0.0005", "0.001"), ("0.0005", "0.0015")]
        .into_iter()
        .take(count)
        .enumerate()
        .map(|(i, (qty, prior))| {
            json!({"twapId":42,"fill":{
                "coin":"BTC","px":"50000","sz":qty,"side":"B","time":time,
                "startPosition":prior,"dir":"Open Long","closedPnl":"0","hash":"0xabc","oid":900+i,
                "crossed":true,"fee":"0.02","tid":700+i,"feeToken":"USDC"
            }})
        })
        .collect();
}

async fn query_progress(ctx: &LiveNodeContext, state: &MockLiveState, size: &str) {
    set_slice(state, size);
    let query = Command::parse_repl("query twap 42").unwrap();
    let Some(ExchangeResult::TwapHistory(rows)) = ctx
        .execute_manual_command(&query, None)
        .await
        .unwrap()
        .exchange
    else {
        panic!("missing parent")
    };
    assert_eq!(
        rows[0].executed_size,
        Decimal::from_str_exact(size).unwrap()
    );
}

async fn open_limit(ctx: &LiveNodeContext, size: &str) -> Result<(), String> {
    let cmd = Command::parse_repl(&format!("limit buy {size} 50000 -s BTC")).unwrap();
    ctx.execute_manual_command(&cmd, None)
        .await
        .map(|_| ())
        .map_err(|e| e.code.to_string())
}

#[test]
fn first_terminal_query_invalidates_stale_account_and_waits_for_position() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) =
            mock_live_host(None, false, None, Some(125.into())).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let other = ctx.clone();
            let gate = ctx.risk_gate();
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            state.native_twap.lock().unwrap().ack = true;
            let cmd = Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
            ctx.execute_manual_command(&cmd, None).await.unwrap();
            *state.current_qty.lock().unwrap() = Some("0.001");
            state.native_twap.lock().unwrap().executed = Some("0.001");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
            let stale = during_account_read(&ctx, &state, async {
                query_progress(&other, &state, "0.0015").await;
                query_progress(&other, &state, "0.002").await;
                assert!(gate.reconcile_blocking());
            })
            .await;
            let blocking = gate.reconcile_blocking();
            let held = gate.status().total_open_notional;
            let add = open_limit(&other, "0.0008").await;
            eprintln!(
                "FIRST_TERMINAL stale={stale:?} blocking={blocking} held={held} add40={add:?}"
            );
            assert!(stale.unwrap_err().contains("TWAP progress changed") && blocking);
            assert_eq!(add.unwrap_err(), "recovery_in_progress");
            assert_eq!(held, Decimal::from(103));
            // Later raw history is valid but lags the merged slice response.
            for qty in ["0.001", "0.001", "0.0015", "0.0015"] {
                *state.current_qty.lock().unwrap() = Some(qty);
                let sync = ctx.reconcile_account_recovery().await;
                let add = open_limit(&other, "0.0008").await;
                eprintln!("LAG qty={qty} sync={sync:?} add40={add:?}");
                assert!(sync.unwrap_err().contains("TWAP fills not reflected"));
                assert!(gate.reconcile_blocking());
                assert_eq!(add.unwrap_err(), "recovery_in_progress");
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            }
            *state.current_qty.lock().unwrap() = Some("0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(!gate.reconcile_blocking());
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            query_progress(&other, &state, "0.002").await;
            assert!(!gate.reconcile_blocking());
            let large = open_limit(&other, "0.0008").await;
            let small = open_limit(&other, "0.0004").await;
            eprintln!("CAUGHT_UP add40={large:?} add20={small:?}");
            assert_eq!(large.unwrap_err(), "risk_market_limit");
            small.unwrap();
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

fn cancel_only_evidence(interleaved: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let other = ctx.clone();
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let gate = ctx.risk_gate();
            let rows = |entries| state.native_twap.lock().unwrap().rows = Some(entries);
            rows(vec![]);
            let place = Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
            assert_eq!(
                ctx.execute_manual_command(&place, None)
                    .await
                    .unwrap_err()
                    .code,
                "twap_order_outcome_unknown"
            );
            ctx.reconcile_account_recovery().await.unwrap();
            let original = gate.close_reservations(id, OrderSide::Buy)[0].client_order_id;
            let c = (44, "terminated");
            let cancel = async {
                let mut seen = vec![(42, "activated"), (43, "activated")];
                if interleaved {
                    seen.push(c);
                }
                rows(seen);
                let command = Command::parse_repl("twap cancel 999 -s BTC").unwrap();
                let err = other
                    .execute_manual_command(&command, None)
                    .await
                    .unwrap_err();
                assert_eq!(err.code, "twap_not_found");
                if !interleaved {
                    rows(vec![c]);
                }
            };
            let first = if interleaved {
                rows(vec![c]);
                during_account_read(&ctx, &state, cancel).await
            } else {
                cancel.await;
                ctx.reconcile_account_recovery().await
            };
            // No other history query before these checks.
            let verify = || {
                let pending = ctx.recovery_status().native_unconfirmed_count;
                let held = gate.status().total_open_notional;
                eprintln!(
                    "CANCEL interleaved={interleaved} first={first:?} U={pending} held={held}"
                );
                assert_eq!(pending, 1);
                assert_eq!(held, Decimal::from(103));
                let orders = gate.close_reservations(id, OrderSide::Buy);
                assert_eq!(orders.len(), 1);
                assert_eq!(orders[0].client_order_id, original);
                let plans = state.native_twap.lock().unwrap();
                assert_eq!((plans.submits, plans.cancels), (1, 0));
            };
            verify();
            if interleaved {
                assert!(
                    first
                        .as_ref()
                        .unwrap_err()
                        .contains("TWAP progress changed")
                );
            }
            rows(vec![c]);
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                verify();
            }
            let err = other
                .execute_manual_command(&place, None)
                .await
                .unwrap_err();
            assert_eq!(err.code, "twap_unconfirmed");
            assert!(err.message.contains("ambiguous"));
            verify();
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn cancel_miss_invalidates_inflight_unique_terminal_binding() {
    cancel_only_evidence(true);
}

#[test]
fn cancel_miss_keeps_candidates_when_later_history_has_only_c() {
    cancel_only_evidence(false);
}

#[test]
fn nuke_history_keeps_ambiguous_candidates_without_canceling_terminal_orders() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let gate = ctx.risk_gate();
            let rows = |entries| state.native_twap.lock().unwrap().rows = Some(entries);
            rows(vec![]);
            let place = Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
            assert_eq!(
                ctx.execute_manual_command(&place, None)
                    .await
                    .unwrap_err()
                    .code,
                "twap_order_outcome_unknown"
            );
            ctx.reconcile_account_recovery().await.unwrap();
            // Only the initial cancellation scan sees these two candidates.
            rows(vec![(42, "terminated"), (43, "terminated")]);
            let report = velod::nuke_manager::execute_kill_switch(&ctx, None, false)
                .await
                .unwrap();
            assert!(report.canceled_orders.is_empty() && report.close_attempts.is_empty());
            assert!(report.latched && !report.force_close_all);
            rows(vec![(44, "terminated")]);
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            assert!(gate.emergency_latched() && !ctx.is_nuke_in_progress());
            let plans = state.native_twap.lock().unwrap();
            assert_eq!((plans.submits, plans.cancels), (1, 0));
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn nuke_progress_retains_slice_evidence_until_account_catches_up() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let gate = ctx.risk_gate();
            state.native_twap.lock().unwrap().ack = true;
            let place = Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
            ctx.execute_manual_command(&place, None).await.unwrap();
            *state.current_qty.lock().unwrap() = Some("0.001");
            {
                let mut plans = state.native_twap.lock().unwrap();
                plans.executed = Some("0.001");
                plans.terminate_on_cancel = true;
            }
            ctx.reconcile_account_recovery().await.unwrap();
            // Only the cancellation confirmation reads the merged slices.
            set_slice(&state, "0.002");
            let report = velod::nuke_manager::execute_kill_switch(&ctx, None, false)
                .await
                .unwrap();
            assert!(report.latched && !report.force_close_all && report.close_attempts.is_empty());
            assert_eq!(report.canceled_orders.len(), 1);
            let canceled = &report.canceled_orders[0];
            assert_eq!(canceled.venue_order_id.as_deref(), Some("twap:42"));
            assert_eq!(canceled.status, "canceled");
            assert_eq!(canceled.filled_qty, Decimal::new(2, 3));
            assert!(ctx.reconcile_account_recovery().await.is_err());
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            assert!(gate.reconcile_blocking());
            *state.current_qty.lock().unwrap() = Some("0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            assert!(gate.emergency_latched() && !ctx.is_nuke_in_progress());
            let plans = state.native_twap.lock().unwrap();
            assert_eq!((plans.submits, plans.cancels), (1, 1));
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn terminal_sell_requires_signed_change_from_existing_position() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let gate = ctx.risk_gate();
            *state.current_qty.lock().unwrap() = Some("0.010");
            ctx.reconcile_account_recovery().await.unwrap();
            {
                let mut plans = state.native_twap.lock().unwrap();
                plans.ack = true;
                plans.reduction = true;
            }
            let place =
                Command::parse_repl("twap sell 0.006 --minutes 5 --reduce-only -s BTC").unwrap();
            ctx.execute_manual_command(&place, None).await.unwrap();
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let held = || gate.close_reservations(id, OrderSide::Sell).len();
            {
                let mut plans = state.native_twap.lock().unwrap();
                plans.rows = Some(vec![(42, "terminated")]);
                plans.executed = Some("0.006");
            }
            for qty in ["0.010", "0.008", "0.008"] {
                *state.current_qty.lock().unwrap() = Some(qty);
                assert!(ctx.reconcile_account_recovery().await.is_err());
                assert!(gate.reconcile_blocking());
                assert_eq!(held(), 1);
            }
            *state.current_qty.lock().unwrap() = Some("0.004");
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                assert!(!gate.reconcile_blocking());
                assert_eq!(held(), 0);
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
