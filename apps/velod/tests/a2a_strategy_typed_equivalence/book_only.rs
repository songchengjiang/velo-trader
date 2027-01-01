//! One real L2 frame from the loopback feed, no BBO, trade, or bar.
use super::*;
use nautilus_model::enums::{AggregationSource, OrderStatus};
use velo_command::{
    command::Command as Manual,
    protocol::{ExchangeResult, NukeTaskState},
};
use velo_strategy_step::{Session, StepBatch, StepReply, StepRequest, StrategyMarketSnapshot};
use velod::{bridge::MarketMailbox, live_host::LiveNodeContext};

#[derive(Debug, Clone, Copy)]
enum Case {
    Reduce,
    Bracket,
    Strategy,
    Close,
    CloseExpired(Refresh),
    Force,
    Expired,
    Reconnected,
}

#[derive(Debug, Clone, Copy)]
enum Refresh {
    Fresh,
    FreshAll,
    Stale,
    Empty,
    Cached,
}

#[test]
fn reduce_only_sell() {
    exercise(Case::Reduce);
}

#[test]
fn market_buy_with_both_protection_legs() {
    exercise(Case::Bracket);
}

#[test]
fn ts_market_without_a_synthetic_quote_callback() {
    exercise(Case::Strategy);
}

#[test]
fn manual_close() {
    exercise(Case::Close);
}

#[test]
fn manual_close_refreshes_expired_l2_once_without_a_quote_callback() {
    exercise(Case::CloseExpired(Refresh::Fresh));
}

#[test]
fn manual_close_all_refreshes_expired_l2_once() {
    exercise(Case::CloseExpired(Refresh::FreshAll));
}

#[test]
fn manual_close_rejects_expired_or_empty_rest_books_without_caching() {
    exercise(Case::CloseExpired(Refresh::Stale));
    exercise(Case::CloseExpired(Refresh::Empty));
}

#[test]
fn manual_close_keeps_static_cached_quotes_without_rest() {
    exercise(Case::CloseExpired(Refresh::Cached));
}

#[test]
fn nuke_force() {
    exercise(Case::Force);
}

#[test]
fn stale_and_previous_connection_books_never_seed_risk_prices() {
    exercise(Case::Expired);
    exercise(Case::Reconnected);
}

fn exercise(case: Case) {
    run_node_fixture(matches!(case, Case::CloseExpired(_)), move || async move {
        let (host, dir, http, ws, state) =
            mock_host(None, false, None, None, true, BookFeedMode::Compact).await;
        // Host shutdown must finish persisting risk before TempDir drops.
        let strategy_dir = dir.path().to_owned();
        host.run_hosted(move |ctx| run_case(ctx, case, strategy_dir, state))
            .await
            .unwrap();
        http.abort();
        ws.abort();
    });
}

async fn run_case(
    ctx: LiveNodeContext,
    case: Case,
    dir: std::path::PathBuf,
    state: Arc<MockLiveState>,
) -> anyhow::Result<()> {
    ctx.wait_until_running(Duration::from_secs(5)).await?;
    let inst = ctx.resolve_instrument("BTC").unwrap();
    let id = inst.id();
    let sid = StrategyId::from("VELO-BOOK-ONLY");
    let mailbox = MarketMailbox::new(vec![id]);
    let telemetry = BridgeTelemetry::default();
    ctx.attach_strategy(VeloStrategyBridge::new(
        sid,
        BridgeSubscriptions {
            instrument_id: id,
            extra_instruments: vec![],
            quotes: true,
            trades: false,
            book_deltas: true,
            bar_types: vec![],
            mark_funding: false,
            timer_ms: None,
            role_gate: None,
        }
        .with_quote_depth(),
        MailboxDriver::new(mailbox.clone()),
        ctx.risk_gate().into_guard(),
        telemetry.clone(),
    ))
    .unwrap();
    use nautilus_common::msgbus::{self, TypedHandler};
    let changed = Arc::new(tokio::sync::Notify::new());
    let wake = changed.clone();
    let book =
        TypedHandler::from(move |_: &nautilus_model::data::OrderBookDeltas| wake.notify_one());
    msgbus::subscribe_book_deltas("data.book.deltas.*".into(), book.clone(), None);
    let _market = ctx.subscribe_manual_market(id).unwrap();
    timeout(Duration::from_secs(5), async {
        while state.btc_l2_subscriptions.load(Ordering::SeqCst) == 0 {
            state.resubscribed.notified().await;
        }
        state.btc_tick(50_001, false);
        while ctx.cached_quote(&inst).is_err() {
            changed.notified().await;
        }
    })
    .await?;
    msgbus::unsubscribe_book_deltas("data.book.deltas.*".into(), &book);
    let top = ctx.cached_quote(&inst).unwrap();
    let reads = state.book_reads.load(Ordering::SeqCst);
    let manual = |s| Manual::parse_repl(s).unwrap();
    if !matches!(case, Case::Bracket | Case::Strategy) {
        let (changed, _orders) = order_changes();
        // Open with a marketable limit. This must leave Cache.quote empty.
        ctx.execute_manual_command(&manual("limit buy 0.01 50002 -t ioc"), Some("BTC"))
            .await
            .unwrap();
        timeout(Duration::from_secs(3), async {
            while ctx
                .node
                .cache
                .borrow()
                .positions_open_count(None, Some(&id), None, None, None)
                == 0
            {
                changed.notified().await;
            }
        })
        .await?;
    }
    {
        let cache = ctx.node.cache.borrow();
        assert_eq!(cache.order_book(&id).unwrap().ts_last, top.ts_event);
        assert!(cache.quote(&id).is_none());
        assert!(cache.trade(&id).is_none());
        assert!(
            cache
                .bar_types(Some(&id), None, AggregationSource::External)
                .is_empty()
        );
    }
    match case {
        Case::CloseExpired(refresh) => {
            check_expired_close(&ctx, &inst, &state, top, refresh).await?;
            assert_eq!(telemetry.quotes_seen.load(Ordering::SeqCst), 0);
            return Ok(());
        }
        Case::Reduce | Case::Close | Case::Bracket => {
            let line = match case {
                Case::Reduce => "sell 0.01 --reduce-only",
                Case::Close => "close",
                _ => "buy 0.01 --sl 40000 --tp 60000",
            };
            let result = ctx
                .execute_manual_command(&manual(line), Some("BTC"))
                .await
                .unwrap();
            if matches!(case, Case::Bracket) {
                assert!(
                    matches!(result.exchange, Some(ExchangeResult::Orders(ref legs)) if legs.len() == 3),
                    "{result:?}"
                );
            } else {
                assert!(
                    matches!(result.exchange, Some(ExchangeResult::Order(ref order)) if order.reduce_only),
                    "{result:?}"
                );
            }
        }
        Case::Strategy => {
            let trade = ts_market(&dir, id, &mailbox).await;
            ctx.dispatch_strategy_trade_fire_and_forget(sid, &trade, &inst)
                .unwrap();
        }
        Case::Force | Case::Expired | Case::Reconnected => {
            if matches!(case, Case::Expired) {
                ctx.risk_gate()
                    .set_price_freshness_budget(Some(Duration::ZERO));
                assert_eq!(ctx.cached_quote(&inst).unwrap_err().code, "quote_stale");
            }
            if matches!(case, Case::Reconnected) {
                let gate = ctx.venue.market_gate.as_ref().unwrap();
                gate.close();
                gate.open(gate.state().generation);
                assert!(gate.state().opened_ns > top.ts_init.as_u64());
                assert_eq!(
                    ctx.cached_quote(&inst).unwrap_err().code,
                    "quote_unavailable"
                );
            }
            let report = velod::nuke_manager::execute_kill_switch(&ctx, None, true)
                .await
                .unwrap();
            assert_eq!(report.close_attempts.len(), 1, "{report:?}");
            if !matches!(case, Case::Force) {
                assert_eq!(report.close_attempts[0].status, "failed", "{report:?}");
                assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
                assert!(ctx.node.cache.borrow().quote(&id).is_none());
                return Ok(());
            }
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.close_attempts[0].filled_qty, Decimal::new(1, 2));
        }
    }
    wait_for_market_fill(&ctx, id).await?;
    let cache = ctx.node.cache.borrow();
    assert_eq!(cache.quote_count(&id), 1);
    let seeded = cache.quote(&id).unwrap();
    assert_eq!(seeded, &top);
    assert_eq!(seeded.ts_init, top.ts_init);
    assert_eq!(seeded.ts_event, top.ts_event);
    assert_eq!(telemetry.quotes_seen.load(Ordering::SeqCst), 0);
    assert_eq!(state.book_reads.load(Ordering::SeqCst), reads);
    Ok(())
}

async fn check_expired_close(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    state: &MockLiveState,
    top: QuoteTick,
    refresh: Refresh,
) -> anyhow::Result<()> {
    let id = inst.id();
    let budget = Duration::from_millis(200);
    ctx.risk_gate().set_price_freshness_budget(Some(budget));
    VenueClock::advance(210);
    assert_eq!(ctx.cached_quote(inst).unwrap_err().code, "quote_stale");
    assert!(ctx.node.cache.borrow().quote(&id).is_none());

    match refresh {
        Refresh::Fresh | Refresh::FreshAll => {}
        Refresh::Cached => ctx.node.cache.borrow_mut().add_quote(top)?,
        Refresh::Stale | Refresh::Empty => {
            // Newer than the WS book, but already outside the budget.
            let mut book = MockLiveState::rest_book(top.ts_event.as_millis() + 1);
            if matches!(refresh, Refresh::Empty) {
                book["levels"] = json!([[], []]);
            }
            *state.rest_book_override.lock().unwrap() = Some(book);
        }
    }

    let reads = state.book_reads.load(Ordering::SeqCst);
    let all = matches!(refresh, Refresh::FreshAll);
    let command = Manual::parse_repl(if all { "close --all" } else { "close" }).unwrap();
    let result = ctx
        .execute_manual_command(&command, (!all).then_some("BTC"))
        .await;
    let cached = matches!(refresh, Refresh::Cached);
    assert_eq!(
        state.book_reads.load(Ordering::SeqCst),
        reads + usize::from(!cached)
    );
    if matches!(refresh, Refresh::Stale | Refresh::Empty) {
        let err = result.unwrap_err();
        let expected = if matches!(refresh, Refresh::Stale) {
            "quote_stale"
        } else {
            "venue_snapshot_invalid"
        };
        assert_eq!(err.code, expected, "{err:?}");
        let cache = ctx.node.cache.borrow();
        assert!(cache.quote(&id).is_none());
        assert_eq!(
            cache.positions_open_count(None, Some(&id), None, None, None),
            1
        );
        assert!(
            cache
                .orders(None, Some(&id), None, None, None)
                .iter()
                .all(|o| o.order_type() != OrderType::Market)
        );
        return Ok(());
    }

    match result.unwrap().exchange {
        Some(ExchangeResult::CloseBatch(batch)) if all => {
            assert_eq!(batch.items.len(), 1);
            assert!(!batch.is_incomplete(), "{batch:?}");
        }
        Some(ExchangeResult::Order(order)) if !all => assert!(order.reduce_only),
        other => panic!("unexpected close result: {other:?}"),
    }
    wait_for_market_fill(ctx, id).await?;
    let cache = ctx.node.cache.borrow();
    assert_eq!(
        cache.positions_open_count(None, Some(&id), None, None, None),
        0
    );
    assert_eq!(cache.quote_count(&id), 1);
    let quote = cache.quote(&id).unwrap();
    if cached {
        assert_eq!(quote.ts_event, top.ts_event);
    } else {
        assert!(quote.ts_event > top.ts_event);
        assert_eq!(quote.ask_price, Price::from("50000.0"));
    }
    Ok(())
}

async fn wait_for_market_fill(ctx: &LiveNodeContext, id: InstrumentId) -> anyhow::Result<()> {
    let (changed, _orders) = order_changes();
    timeout(Duration::from_secs(3), async {
        loop {
            let status = ctx
                .node
                .cache
                .borrow()
                .orders(None, Some(&id), None, None, None)
                .iter()
                .find(|o| o.order_type() == OrderType::Market && o.is_closed())
                .map(|o| o.status());
            if let Some(status) = status {
                assert_eq!(status, OrderStatus::Filled);
                break;
            }
            changed.notified().await;
        }
    })
    .await?;
    Ok(())
}

async fn ts_market(dir: &Path, id: InstrumentId, mailbox: &MarketMailbox) -> StrategyTrade {
    let path = dir.join("book-only");
    velo_command::test_project::write_test_strategy_project(
        &path,
        r#"
        export default {
            on_quote() { throw Error("unexpected BBO"); },
            on_book_deltas(ctx) { ctx.trade.market({ side: "BUY", amount: "0.01" }); }
        };
    "#,
    )
    .unwrap();
    let ready = velo_ts_runtime::driver::spawn_strategy(
        &velo_command::test_project::bundle(&path).path,
        None,
        128,
    )
    .await
    .unwrap();
    let mut driver = ready.driver;
    driver
        .send(
            StepRequest::Start {
                market: Box::new(StrategyMarketSnapshot::default()),
                session: Session::single(id, ready.callbacks),
                bar_type: None,
                indicator_bars: Default::default(),
                bar_type_table: vec![],
                initial_params: Default::default(),
            },
            1,
            0,
        )
        .unwrap();
    assert!(matches!(
        driver.receive().await.unwrap(),
        StepReply::StepDone { .. }
    ));
    let mut batch = StepBatch::default();
    assert!(mailbox.drain_into_batch(&mut batch));
    assert!(batch.quotes.is_empty());
    assert_eq!(batch.book_deltas.len(), 1);
    driver
        .send(StepRequest::StepBatch(Box::new(batch)), 1, 0)
        .unwrap();
    let reply = driver.receive().await.unwrap();
    let StepReply::StepDone { mut trades, .. } = reply else {
        panic!("{reply:?}");
    };
    assert_eq!(trades.len(), 1);
    trades.pop().unwrap().trade
}
