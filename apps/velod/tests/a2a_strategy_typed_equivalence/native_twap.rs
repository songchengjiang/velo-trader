//! Exercise the real WS timeout, account reconciliation and cancel ACK.
use super::*;

#[path = "native_twap_g1.rs"]
mod g1;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::identifiers::ClientOrderId;
use velo_command::{command::Command, protocol::ExchangeResult};
use velo_engine_core::risk_guard::ProposedRiskOrder;
use velod::live_host::LiveNodeContext;

#[derive(Default)]
pub(super) struct MockPlans {
    pub cancel_frame: Option<(Vec<Value>, Arc<tokio::sync::Notify>)>,
    pub private_ack: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    pub startup_stall: Option<&'static str>,
    pub startup_entered: Arc<tokio::sync::Notify>,
    pub metas: usize,
    pub history_reads: usize,
    pub slice_reads: usize,
    pub history_barrier: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    pub mark_jump: Option<usize>,
    pub transfer: bool,
    pub history_field: Option<(&'static str, Value)>,
    history_updates: std::collections::HashMap<u64, (&'static str, u64)>,
    pub history_row: Option<(usize, u64, &'static str)>,
    pub history_offset_ms: Option<u64>,
    pub start: Option<u64>,
    pub sides: std::collections::HashMap<u64, &'static str>,
    pub coins: std::collections::HashMap<u64, &'static str>,
    pub starts: std::collections::HashMap<u64, u64>,
    pub rest_fill_time_ms: Option<u64>,
    pub rest_fill_start_position: Option<&'static str>,
    pub executed_by_id: std::collections::HashMap<u64, &'static str>,
    pub exits: Vec<Decimal>,
    pub fill_next_limit: bool,
    pub position_after_limit: Option<&'static str>,
    // Arm the next slice barrier only once the exchange has seen a cancel.
    pub post_cancel_pause: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    pub slice_pause: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    pub ack: bool,
    pub ack_pause: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    pub submits: usize,
    pub cancels: usize,
    pub ordinary_cancels: usize,
    pub pause: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    pub reduction: bool,
    pub non_reducing_sell: bool,
    pub terminate_on_cancel: bool,
    pub rows_after_cancel: Option<Vec<(u64, &'static str)>>,
    pub rows: Option<Vec<(u64, &'static str)>>,
    pub executed: Option<&'static str>,
    pub slices: Vec<Value>,
    pub account_reads: usize,
    pub after_snapshot: Option<Vec<Value>>,
    pub snapshot_slices: Option<Vec<Value>>,
    pub historical_fills: Vec<Value>,
    pub fill_requests: Vec<Value>,
    pub echo_orders: bool,
    // Opening sampled during the pre-submit history read, before a mock
    // account update can project the reduction into the venue net.
    reduction_opening: Option<&'static str>,
    pub orders: Vec<Value>,
}

pub(super) fn history(state: &MockLiveState, user: &Value) -> Value {
    let plans = &mut *state.native_twap.lock().unwrap();
    let Some(start) = plans.start else {
        plans.reduction_opening = *state.current_qty.lock().unwrap();
        return json!([]);
    };
    // In echo mode the default active reduction has one native execution.
    // Explicit history rows always use exactly the supplied evidence, so a
    // summary-only fixture can never acquire an implicit slice.
    if plans.echo_orders
        && plans.reduction
        && plans.rows.is_none()
        && plans.slices.is_empty()
        && plans.historical_fills.is_empty()
        && let (Some(size), Some(opening)) = (plans.executed, plans.reduction_opening)
        && size.parse::<Decimal>().is_ok_and(|qty| qty > Decimal::ZERO)
    {
        let fill = json!({"coin":"BTC","side":"A","px":"50000","sz":size,"oid":700,"tid":800,
            "time":start,"startPosition":opening,"dir":"Close Long","closedPnl":"0",
            "hash":"0xabc","crossed":true,"fee":"0.01","feeToken":"USDC"});
        plans.historical_fills.push(fill.clone());
        plans.slices.push(json!({"twapId":42,"fill":fill}));
    }
    let reduce = plans.reduction;
    let rows = plans.rows.as_deref().unwrap_or(&[(42, "activated")]);
    let (side, size) = if reduce || plans.non_reducing_sell {
        ("A", "0.006")
    } else {
        ("B", "0.002")
    };
    Value::Array(
        rows.iter()
            .enumerate()
            .map(|(index, &(id, status))| {
                let side = plans.sides.get(&id).copied().unwrap_or(side);
                let start = plans.starts.get(&id).copied().unwrap_or(start);
                let executed = plans
                    .executed_by_id
                    .get(&id)
                    .copied()
                    .or(plans.executed)
                    .unwrap_or("0");
                // Default snapshots model successive updates. Reuse the time
                // on replay, but give a changed cumulative its own event.
                // Explicit offsets below can force ties or out-of-order reads.
                let time = if let Some(ms) = plans.history_offset_ms {
                    start + ms
                } else {
                    let (last, time) = plans
                        .history_updates
                        .entry(id)
                        .or_insert((executed, start / 1000 * 1000));
                    if *last != executed {
                        *last = executed;
                        *time += 1;
                    }
                    *time
                };
                let mut event = json!({
                    "twapId":id,"time":time,"status":{"status":status},
                    "state":{"user":user,"coin":"BTC","side":side,"sz":size,
                        "executedSz":executed,"executedNtl":"0",
                        "reduceOnly":reduce,"minutes":5,"randomize":false,"timestamp":start}
                });
                if let Some((i, ms, qty)) = plans.history_row
                    && i == index
                {
                    event["time"] = json!(start + ms);
                    event["state"]["executedSz"] = json!(qty);
                }
                if let Some((field, value)) = &plans.history_field {
                    event["state"][*field] = value.clone();
                }
                if let Some(coin) = plans.coins.get(&id) {
                    event["state"]["coin"] = json!(coin);
                }
                event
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
        if let Some(gate) = &ctx.venue.recovery_gate {
            gate.subscribe().wait_for(|s| s.ready).await.unwrap();
        }
        ctx.wait_for_reconciliation().await;
        ctx.require_current_account().unwrap();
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
                assert!(gate.reconcile_blocking());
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

fn ordinary_fill_during_native_plan(reverse: bool) {
    run_isolated_local_test(move || async move {
        let limit = (!reverse).then(|| Decimal::from(225));
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, limit).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let gate = ctx.risk_gate();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            if reverse {
                *state.current_qty.lock().unwrap() = Some("0.010");
                ctx.reconcile_account_recovery().await.unwrap();
            }
            {
                let mut p = state.native_twap.lock().unwrap();
                p.ack = true;
                p.reduction = reverse;
            }
            let text = if reverse {
                "twap sell 0.006 --minutes 5 --reduce-only -s BTC"
            } else {
                "twap buy 0.002 --minutes 5 -s BTC"
            };
            ctx.execute_manual_command(&Command::parse_repl(text).unwrap(), None)
                .await
                .unwrap();
            let held = gate.status().total_open_notional;
            if !reverse {
                assert_eq!(held, Decimal::from(103));
            }
            state.native_twap.lock().unwrap().fill_next_limit = true;
            state
                .ioc_time_ms
                .store(get_atomic_clock_realtime().get_time_ms(), Ordering::Release);
            open_limit(&ctx, "0.002").await.unwrap();
            let net = || {
                ctx.node
                    .cache
                    .borrow()
                    .positions_open_refs(None, Some(&id), None, Some(&ctx.account_id), None)
                    .iter()
                    .map(|p| p.signed_decimal_qty())
                    .sum::<Decimal>()
            };
            timeout(Duration::from_secs(3), async {
                loop {
                    let filled = ctx
                        .node
                        .cache
                        .borrow()
                        .orders(None, Some(&id), None, None, None)
                        .iter()
                        .any(|o| {
                            !o.init_event().reconciliation
                                && o.order_side() == OrderSide::Buy
                                && o.filled_qty().as_decimal() == Decimal::new(2, 3)
                        });
                    if filled
                        && net() == Decimal::new(if reverse { 12 } else { 2 }, 3)
                        && gate.status().total_open_notional == held
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.executed = Some(if reverse { "0.006" } else { "0.002" });
                p.rows = Some(vec![(42, "terminated")]);
            }
            if !reverse {
                *state.current_qty.lock().unwrap() = Some("0.002");
                for _ in 0..2 {
                    let sync = ctx.reconcile_account_recovery().await;
                    let held = gate.status().total_open_notional;
                    let add = open_limit(&ctx, "0.001").await;
                    eprintln!(
                        "ORDINARY_ONLY net={} sync={sync:?} held={held} add50={add:?}",
                        net()
                    );
                    assert!(sync.is_err() && gate.reconcile_blocking());
                    assert_eq!(held, Decimal::from(103));
                    assert_eq!(add.unwrap_err(), "recovery_in_progress");
                }
            }
            *state.current_qty.lock().unwrap() = Some(if reverse { "0.006" } else { "0.004" });
            for _ in 0..2 {
                let sync = ctx.reconcile_account_recovery().await;
                eprintln!(
                    "ORDINARY_SYNC reverse={reverse} net={} sync={sync:?} held={}",
                    net(),
                    gate.status().total_open_notional
                );
                sync.unwrap();
                assert_eq!(net(), Decimal::new(if reverse { 6 } else { 4 }, 3));
                assert!(!gate.reconcile_blocking());
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            }
            if !reverse {
                let add = open_limit(&ctx, "0.001").await;
                let small = open_limit(&ctx, "0.0004").await;
                eprintln!("ORDINARY_RECOVER add50={add:?} add20={small:?}");
                assert_eq!(add.unwrap_err(), "risk_market_limit");
                small.unwrap();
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
fn ordinary_fill_cannot_cover_native_buy() {
    ordinary_fill_during_native_plan(false);
}

#[test]
fn ordinary_fill_offsets_native_sell_without_locking() {
    ordinary_fill_during_native_plan(true);
}

#[derive(Clone, Copy, Debug)]
enum SliceEnd {
    Success,
    Error,
    Cancel,
}

#[test]
fn parsed_history_waiting_for_slices_blocks_stale_binding() {
    interleave_slices(SliceEnd::Success);
}
#[test]
fn parsed_history_survives_slice_error() {
    interleave_slices(SliceEnd::Error);
}
#[test]
fn parsed_history_survives_query_cancellation() {
    interleave_slices(SliceEnd::Cancel);
}

fn interleave_slices(end: SliceEnd) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let gate = ctx.risk_gate();
            let rows = |v| state.native_twap.lock().unwrap().rows = Some(v);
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
            let cid = gate.close_reservations(id, OrderSide::Buy)[0].client_order_id;
            let c = (44, "terminated");
            rows(vec![c]);
            let other = ctx.clone();
            let (entered, account) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            let (parsed, slices) = tokio::sync::oneshot::channel();
            let (cancel, canceled) = tokio::sync::oneshot::channel();
            let (complete, respond) = tokio::sync::oneshot::channel();
            state.native_twap.lock().unwrap().pause = Some((entered, wait));
            let (old, query, ()) = timeout(Duration::from_secs(5), async {
                tokio::join!(
                    async {
                        let old = ctx.reconcile_account_recovery().await;
                        let pending = ctx.recovery_status().native_unconfirmed_count;
                        let held = gate.status().total_open_notional;
                        eprintln!("SLICE_WAIT old={old:?} U={pending} held={held}");
                        if matches!(end, SliceEnd::Cancel) {
                            cancel.send(()).unwrap();
                        }
                        complete.send(()).unwrap();
                        (old, pending, held)
                    },
                    async {
                        account.await.unwrap();
                        rows(vec![(42, "terminated"), (43, "terminated"), c]);
                        state.native_twap.lock().unwrap().slice_pause = Some((parsed, respond));
                        if matches!(end, SliceEnd::Error) {
                            state.native_twap.lock().unwrap().slices =
                                vec![json!({"malformed":true})];
                        }
                        let cmd = Command::parse_repl("query twap 44").unwrap();
                        tokio::select! {
                            biased;
                            Ok(()) = canceled => None,
                            result = other.execute_manual_command(&cmd,None)=>Some(result)
                        }
                    },
                    async {
                        slices.await.unwrap();
                        rows(vec![c]);
                        resume.send(()).unwrap();
                    }
                )
            })
            .await
            .unwrap();
            match end {
                SliceEnd::Success => assert!(query.unwrap().is_ok()),
                SliceEnd::Error => assert!(query.unwrap().is_err()),
                SliceEnd::Cancel => assert!(query.is_none()),
            }
            eprintln!(
                "SLICE_DONE U={} held={}",
                ctx.recovery_status().native_unconfirmed_count,
                gate.status().total_open_notional
            );
            assert!(old.0.is_err());
            assert_eq!((old.1, old.2), (1, Decimal::from(103)));
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                let orders = gate.close_reservations(id, OrderSide::Buy);
                assert_eq!(orders.len(), 1);
                assert_eq!(orders[0].client_order_id, cid);
            }
            let err = other
                .execute_manual_command(&place, None)
                .await
                .unwrap_err();
            assert_eq!(err.code, "twap_unconfirmed");
            assert!(err.message.contains("ambiguous"));
            let p = state.native_twap.lock().unwrap();
            assert_eq!((p.submits, p.cancels), (1, 0));
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn ordinary_and_first_parent_cannot_also_cover_second_parent() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) =
            mock_live_host(None, false, None, Some(325.into())).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id=ctx.resolve_instrument("BTC").unwrap().id();
            let gate=ctx.risk_gate();
            let _market=ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001,true);
            state.native_twap.lock().unwrap().ack=true;
            let place=Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
            for expected in [42,43] {
                let ack=ctx.execute_manual_command(&place,None).await.unwrap();
                assert!(matches!(ack.exchange,Some(ExchangeResult::TwapPlaced(r)) if r.twap_id==expected));
            }
            assert_eq!(gate.status().total_open_notional,Decimal::from(206));
            state.native_twap.lock().unwrap().fill_next_limit=true;
            state.ioc_time_ms.store(get_atomic_clock_realtime().get_time_ms(),Ordering::Release);
            open_limit(&ctx,"0.002").await.unwrap();
            timeout(Duration::from_secs(3),async{
                while !ctx.node.cache.borrow().orders_refs(None,Some(&id),None,Some(&ctx.account_id),None).iter()
                    .any(|o|!o.init_event().reconciliation && o.filled_qty().as_decimal()==Decimal::new(2,3)){
                    tokio::task::yield_now().await;
                }
            }).await.unwrap();
            {
                let mut p=state.native_twap.lock().unwrap();
                p.rows=Some(vec![(42,"terminated"),(43,"activated")]);
                p.executed_by_id.insert(42,"0.002");
            }
            *state.current_qty.lock().unwrap()=Some("0.004");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(gate.status().total_open_notional,Decimal::from(103));
            let cid=gate.close_reservations(id,OrderSide::Buy)[0].client_order_id;
            {
                let mut p=state.native_twap.lock().unwrap();
                p.rows=Some(vec![(42,"terminated"),(43,"terminated")]);
                p.executed_by_id.insert(43,"0.002");
            }
            for _ in 0..2{
                let err=ctx.reconcile_account_recovery().await.unwrap_err();
                eprintln!("SECOND_PARENT {err} held={}",gate.status().total_open_notional);
                assert!(err.contains("expected 0.006"),"{err}");
                assert_eq!(gate.status().total_open_notional,Decimal::from(103));
                assert_eq!(gate.close_reservations(id,OrderSide::Buy)[0].client_order_id,cid);
            }
            *state.current_qty.lock().unwrap()=Some("0.006");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(gate.status().total_open_notional,Decimal::ZERO);
            assert_eq!(open_limit(&ctx,"0.001").await.unwrap_err(),"risk_market_limit");
            open_limit(&ctx,"0.0004").await.unwrap();
            Ok(())
        }).await.unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn nuke_confirmation_preserves_candidates_when_slice_query_fails() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let gate = ctx.risk_gate();
            state.native_twap.lock().unwrap().rows = Some(vec![]);
            let place = Command::parse_repl("twap buy 0.002 --minutes 5 -s BTC").unwrap();
            assert_eq!(
                ctx.execute_manual_command(&place, None)
                    .await
                    .unwrap_err()
                    .code,
                "twap_order_outcome_unknown"
            );
            ctx.reconcile_account_recovery().await.unwrap();
            let c = (44, "terminated");
            {
                let mut p = state.native_twap.lock().unwrap();
                // 80 predates U. Only its cancellation confirmation sees A+B.
                let start = p.start.unwrap();
                p.starts.insert(80, start - 10000);
                p.rows = Some(vec![(80, "activated")]);
                p.rows_after_cancel = Some(vec![
                    (80, "terminated"),
                    (42, "terminated"),
                    (43, "terminated"),
                    c,
                ]);
                p.slices = vec![json!({"malformed":true})];
            }
            let report = velod::nuke_manager::execute_kill_switch(&ctx, None, false)
                .await
                .unwrap();
            assert_eq!(report.canceled_orders.len(), 1);
            assert_eq!(
                report.canceled_orders[0].venue_order_id.as_deref(),
                Some("twap:80")
            );
            assert_eq!(report.canceled_orders[0].status, "unconfirmed");
            assert!(
                !report.failure_reasons.is_empty()
                    && report.latched
                    && report.close_attempts.is_empty()
            );
            state.native_twap.lock().unwrap().rows = Some(vec![c]);
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            assert!(gate.emergency_latched() && !ctx.is_nuke_in_progress());
            let p = state.native_twap.lock().unwrap();
            assert_eq!((p.submits, p.cancels), (1, 1));
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

// Register a real order without a CLOID via the same mass-status import as a
// reconnect. Only the subsequent private userEvents message fills its leaves.
const CLAIMED: &str = "43";

async fn import_limit(ctx: &LiveNodeContext, state: &MockLiveState, sell: bool, partial: bool) {
    let id = ctx.resolve_instrument("BTC").unwrap().id();
    let side = if sell {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let cid = ClientOrderId::from(CLAIMED);
    if partial {
        *state.current_qty.lock().unwrap() = Some("0.001");
        *state.entry_price.lock().unwrap() = "49000";
    }
    let ts = get_atomic_clock_realtime().get_time_ms();
    {
        let mut p = state.native_twap.lock().unwrap();
        p.orders.push(json!({"coin":"BTC","side":if sell {"A"}else{"B"},
            "limitPx":if sell {"50000"}else{"49000"},"sz":if partial {"0.001"}else{"0.002"},
            "origSz":"0.002","timestamp":ts,"oid":43,"orderType":"Limit","tif":"Gtc","reduceOnly":false}));
        if sell {
            p.orders.push(json!({"coin":"BTC","side":"B","limitPx":"40000","sz":"0.001",
                "origSz":"0.001","timestamp":ts,"oid":44,"orderType":"Limit","tif":"Gtc","reduceOnly":false}));
        }
    }
    let handle = ctx
        .venue
        .adapter
        .as_ref()
        .unwrap()
        .execution_handle()
        .unwrap();
    handle.gates.mark_disconnected();
    handle.gates.mark_connected();
    handle.gates.mark_recovery_ready();
    ctx.reconcile_account_recovery().await.unwrap();
    let cache = ctx.node.cache.borrow();
    let o = cache.order(&cid).expect("missing imported order");
    assert!(o.is_open() && !o.is_reduce_only());
    assert_eq!(o.venue_order_id().unwrap().as_str(), CLAIMED);
    assert_eq!(o.instrument_id(), id);
    assert_eq!(o.account_id(), Some(ctx.account_id));
    assert_eq!(
        o.strategy_id().as_str(),
        velod::manual_desk::MANUAL_DESK_STRATEGY_ID
    );
    assert_eq!(o.order_side(), side);
    assert_eq!(o.order_type(), OrderType::Limit);
    assert_eq!(
        o.price().unwrap().as_decimal(),
        Decimal::from(if sell { 50000 } else { 49000 })
    );
    assert_eq!(o.time_in_force(), TimeInForce::Gtc);
    assert!(o.init_event().reconciliation);
    assert!(o.tags().is_none());
    assert_eq!(
        o.filled_qty().as_decimal(),
        if partial {
            Decimal::new(1, 3)
        } else {
            Decimal::ZERO
        }
    );
    let gate = ctx.risk_gate();
    let holds = gate.close_reservations(id, side);
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].client_order_id, cid);
    assert_eq!(holds[0].remaining_qty, o.leaves_qty().as_decimal());
    eprintln!(
        "IMPORT side={side:?} cid=oid=43 sid={} recon=true tags={:?} filled={} held={}",
        o.strategy_id(),
        o.tags(),
        o.filled_qty(),
        gate.status().total_open_notional
    );
}

async fn fill_claimed_after_ack(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    sell: bool,
    partial: bool,
) -> ClientOrderId {
    let id = ctx.resolve_instrument("BTC").unwrap().id();
    let gate = ctx.risk_gate();
    let side = if sell {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let command = if sell {
        "twap sell 0.006 --minutes 5 --reduce-only -s BTC"
    } else {
        "twap buy 0.002 --minutes 5 -s BTC"
    };
    let reply = ctx
        .execute_manual_command(&Command::parse_repl(command).unwrap(), None)
        .await
        .unwrap();
    assert!(matches!(reply.exchange,Some(ExchangeResult::TwapPlaced(p)) if p.twap_id==42));
    let holds = gate.close_reservations(id, side);
    assert_eq!(holds.len(), 2);
    let cid = ClientOrderId::from(CLAIMED);
    let original = holds
        .iter()
        .find(|r| r.client_order_id != cid)
        .unwrap()
        .client_order_id;
    let before = gate.status().total_open_notional;
    if !sell {
        assert_eq!(before, Decimal::from(if partial { 152 } else { 201 }));
    }
    {
        let mut p = state.native_twap.lock().unwrap();
        p.orders.retain(|o| o["oid"] != 43);
    }
    *state.current_qty.lock().unwrap() = Some(if sell { "0.006" } else { "0.002" });
    if !sell {
        *state.entry_price.lock().unwrap() = "49000";
    }
    let time = get_atomic_clock_realtime().get_time_ms();
    let (changed, _sub) = order_changes();
    state.claimed_fill.send_replace(json!({
        "coin":"BTC","px":if sell{"50000"}else{"49000"},"sz":if partial{"0.001"}else{"0.002"},
        "side":if sell{"A"}else{"B"},"time":time,"oid":43,"tid":4301,
        "startPosition":if sell{"0.008"}else if partial{"0.001"}else{"0"},
        "dir":if sell{"Close Long"}else{"Open Long"},"closedPnl":"0","hash":"0x43",
        "crossed":false,"fee":"0.01","feeToken":"USDC"
    }));
    timeout(Duration::from_secs(4), async {
        while !ctx
            .node
            .cache
            .borrow()
            .order(&cid)
            .is_some_and(|o| o.is_closed() && o.filled_qty() == o.quantity())
        {
            changed.notified().await;
        }
    })
    .await
    .expect("OID 43 did not fill from private stream");
    let cache = ctx.node.cache.borrow();
    let order = cache.order(&cid).unwrap();
    let pid = order.position_id().expect("claimed fill PID");
    let position = cache.position(&pid).unwrap();
    assert_eq!(position.strategy_id, order.strategy_id());
    assert_eq!(
        position.signed_decimal_qty(),
        Decimal::new(if sell { -2 } else { 2 }, 3)
    );
    let event = position.events.last().unwrap();
    assert_eq!(event.client_order_id, cid);
    assert_eq!(event.venue_order_id, order.venue_order_id().unwrap());
    assert_eq!(event.ts_event.as_millis(), time);
    assert_eq!(event.last_px, order.price().unwrap());
    assert_eq!(
        event.last_qty.as_decimal(),
        Decimal::new(if partial { 1 } else { 2 }, 3)
    );
    // The live adapter also reconciles private FillReports against the
    // imported order. Only the initial partial, if any, was inferred.
    assert!(event.reconciliation);
    let inferred =
        nautilus_execution::reconciliation::inferred_reconciliation_trade_ids(&order).unwrap();
    assert_eq!(inferred.len(), usize::from(partial));
    assert!(!inferred.contains(&event.trade_id));
    let holds = gate.close_reservations(id, side);
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].client_order_id, original);
    eprintln!(
        "PRIVATE side={side:?} cid=43 pid={pid} tid={} fill={} recon={} cumulative={} pre={before} post={}",
        event.trade_id,
        event.last_qty,
        event.reconciliation,
        order.filled_qty(),
        gate.status().total_open_notional
    );
    let mut p = state.native_twap.lock().unwrap();
    p.rows = Some(vec![(42, "terminated")]);
    p.executed = Some("0.002");
    original
}

async fn wait_for_limit(state: &MockLiveState) {
    timeout(Duration::from_secs(3), async {
        while state.native_twap.lock().unwrap().orders.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("missing limit order on loopback");
}

fn imported_buy(partial: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) =
            mock_live_host(None, false, None, Some(225.into())).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50000, true);
            let gate = ctx.risk_gate();
            {
                let mut p = state.native_twap.lock().unwrap();
                p.ack = true;
                p.echo_orders = true;
            }
            import_limit(&ctx, &state, false, partial).await;
            let original = fill_claimed_after_ack(&ctx, &state, false, partial).await;
            for _ in 0..2 {
                let sync = g1::recover_when_stable(&ctx).await;
                let held = gate.status().total_open_notional;
                let add = open_limit(&ctx, "0.001").await;
                if add.is_ok() {
                    wait_for_limit(&state).await;
                }
                eprintln!(
                    "CLAIM_BUY partial={partial} net=0.002 sync={sync:?} held={held} add50={add:?} orders={:?}", state.native_twap.lock().unwrap().orders
                );
                assert!(sync.unwrap_err().contains("expected 0.004"));
                assert_eq!(held, Decimal::from(103));
                assert_eq!(add.unwrap_err(), "recovery_in_progress");
                let holds = gate.close_reservations(id, OrderSide::Buy);
                assert_eq!(holds.len(), 1);
                assert_eq!(holds[0].client_order_id, original);
                assert!(state.native_twap.lock().unwrap().orders.is_empty());
            }
            *state.current_qty.lock().unwrap() = Some("0.004");
            *state.entry_price.lock().unwrap() = "49500";
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                assert!(!gate.reconcile_blocking());
            }
            // Center the live BBO at 50000 exactly for the exposure check.
            state.spread.store(2, Ordering::Release);
            state.btc_tick(50001, true);
            timeout(Duration::from_secs(3), async {
                while !ctx.node.cache.borrow().quote(&id).is_some_and(|q| {
                    q.bid_price.as_decimal() == Decimal::from(49999)
                        && q.ask_price.as_decimal() == Decimal::from(50001)
                }) {
                    tokio::task::yield_now().await;
                }
            }).await?;
            let large = ctx
                .execute_manual_command(
                    &Command::parse_repl("limit buy 0.001 50000 -s BTC").unwrap(),
                    None,
                )
                .await
                .unwrap_err();
            let small = open_limit(&ctx, "0.0004").await;
            eprintln!(
                "CLAIM_CAUGHT_UP partial={partial} net=0.004 held=0 add50={large:?} add20={small:?}"
            );
            assert_eq!(large.code, "risk_market_limit");
            assert!(large.message.contains("Market exposure 250") && large.message.contains("exceeds limit 225"), "{large}");
            small.unwrap();
            wait_for_limit(&state).await;
            let p = state.native_twap.lock().unwrap();
            assert_eq!(p.submits, 1);
            assert_eq!(p.orders.len(), 1);
            let submitted = Decimal::from_str_exact(p.orders[0]["sz"].as_str().unwrap()).unwrap();
            assert_eq!(submitted, Decimal::new(4, 4));
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn imported_buy_fill_does_not_cover_twap() {
    imported_buy(false);
}
#[test]
fn imported_buy_counts_only_new_fill_after_partial_import() {
    imported_buy(true);
}

async fn check_imported_sell(
    ctx: LiveNodeContext,
    state: Arc<MockLiveState>,
    all: bool,
    paused: bool,
) -> anyhow::Result<()> {
    use nautilus_model::enums::TradingState;
    use velo_command::protocol::CloseBatchOutcome;
    ready(&ctx).await;
    let inst = ctx.resolve_instrument("BTC").unwrap();
    let id = inst.id();
    let gate = ctx.risk_gate();
    let _market = ctx.subscribe_manual_market(id).unwrap();
    {
        let mut p = state.native_twap.lock().unwrap();
        p.ack = true;
        p.reduction = true;
        p.echo_orders = true;
    }
    state.btc_tick(50000, true);
    timeout(Duration::from_secs(3), async {
        while ctx.node.cache.borrow().quote(&id).is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    state
        .ioc_time_ms
        .store(get_atomic_clock_realtime().get_time_ms(), Ordering::Release);
    manual_close::open_strategy(&ctx, &inst, "VELO-FIRST", "0.008", OrderSide::Buy);
    let sid = StrategyId::from("VELO-FIRST");
    let (pid, opening) = timeout(Duration::from_secs(3), async {
        loop {
            if let Some(p) = ctx
                .node
                .cache
                .borrow()
                .positions_open_refs(None, Some(&id), Some(&sid), Some(&ctx.account_id), None)
                .first()
            {
                assert_eq!(p.signed_decimal_qty(), Decimal::new(8, 3));
                break (p.id, p.opening_order_id);
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    *state.current_qty.lock().unwrap() = Some("0.008");
    import_limit(&ctx, &state, true, false).await;
    let original = fill_claimed_after_ack(&ctx, &state, true, false).await;
    gate.set_paused_in_memory(paused, Some(&ctx.node.risk_engine));
    let expected = if paused {
        TradingState::Reducing
    } else {
        TradingState::Active
    };
    let close = Command::parse_repl(if all { "close --all" } else { "close -s BTC" }).unwrap();
    for lag in [true, false] {
        if !lag {
            *state.current_qty.lock().unwrap() = Some("0.004");
        }
        let sync = g1::recover_when_stable(&ctx).await;
        let held = gate.close_reservations(id, OrderSide::Sell);
        let err = match ctx.execute_manual_command(&close, None).await {
            Err(err) => Some(err),
            Ok(reply) => match reply.exchange {
                Some(ExchangeResult::CloseBatch(mut batch)) => {
                    assert_eq!(batch.items.len(), 1);
                    match batch.items.pop().unwrap().outcome {
                        CloseBatchOutcome::Failed(e) => Some(e),
                        CloseBatchOutcome::Submitted(_) => None,
                        other => panic!("unexpected outcome {other:?}"),
                    }
                }
                Some(ExchangeResult::Order(_)) => None,
                _ => panic!("unexpected response"),
            },
        };
        if err.is_none() {
            timeout(Duration::from_secs(3), async {
                while state.native_twap.lock().unwrap().exits.is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("submitted close did not reach loopback");
        }
        let plans = state.native_twap.lock().unwrap();
        eprintln!(
            "CLAIM_SELL all={all} paused={paused} lag={lag} sync={sync:?} err={err:?} held={} exits={:?}",
            held.len(),
            plans.exits
        );
        assert!(
            plans.exits.is_empty(),
            "unexpected close: {:?}",
            plans.exits
        );
        assert_eq!(
            (plans.submits, plans.cancels, plans.ordinary_cancels),
            (1, 0, 0)
        );
        let err = err.expect("expected refusal");
        if lag {
            assert!(sync.unwrap_err().contains("expected 0.004"));
            assert_eq!(err.code, "recovery_in_progress");
            assert_eq!(held.len(), 1);
            assert_eq!(held[0].client_order_id, original);
        } else {
            sync.unwrap();
            assert!(held.is_empty());
            assert_eq!(err.code, "invalid_close_target");
            assert!(
                err.message.contains("opposing") && err.message.contains("residual net=0.004"),
                "{err}"
            );
        }
        let cache = ctx.node.cache.borrow();
        let owner = cache.position(&pid).unwrap();
        assert_eq!((owner.strategy_id, owner.opening_order_id), (sid, opening));
        assert_eq!(owner.signed_decimal_qty(), Decimal::new(8, 3));
        let manual = cache.order(&ClientOrderId::from(CLAIMED)).unwrap();
        let short = cache.position(&manual.position_id().unwrap()).unwrap();
        assert_eq!(short.strategy_id, manual.strategy_id());
        assert_eq!(
            short.signed_decimal_qty(),
            Decimal::new(if lag { -2 } else { -4 }, 3)
        );
        assert_eq!(short.opening_order_id, manual.client_order_id());
        assert!(cache.order(&ClientOrderId::from("44")).unwrap().is_open());
        assert_eq!(gate.is_paused(), paused);
        assert_eq!(ctx.node.risk_engine.borrow().trading_state(), expected);
        assert!(!ctx.is_nuke_in_progress() && ctx.latest_nuke_report().is_none());
    }
    Ok(())
}

fn imported_sell(all: bool, paused: bool) {
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| check_imported_sell(ctx, state, all, paused))
            .await
            .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn imported_sell_blocks_close_active() {
    imported_sell(false, false);
}
#[test]
fn imported_sell_blocks_close_reducing() {
    imported_sell(false, true);
}
#[test]
fn imported_sell_blocks_close_all_active() {
    imported_sell(true, false);
}
#[test]
fn imported_sell_blocks_close_all_reducing() {
    imported_sell(true, true);
}
