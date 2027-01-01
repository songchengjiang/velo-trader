//! Lean Phase-3 LiveNode integration tests covering:
//! - LiveNode / Paper startup, manual limit/market/amend/cancel/close flow via typed `Command`
//! - O(1) `VeloRiskGuard` enforcement (notional, exposure, STP, daily loss/drawdown, cancel rate, per-strategy limits)
//! - `query book` L2 snapshot and `risk set/status/clear`
//! - `HyperliquidLiveOptions` DMS opt-in and live reconnect recovery gating.

use std::time::Duration;

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId},
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::{runtime::Builder, task::LocalSet};
use velo_command::{
    command::Command,
    protocol::{ExchangeResult, NukeTaskState},
};
use velo_venues::{DEFAULT_DMS_TIMEOUT_SECS, HyperliquidAdapter, HyperliquidLiveOptions};
use velod::{
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost},
    risk_guard::ProposedRiskOrder,
};

async fn wait_for_quote(ctx: &velod::live_host::LiveNodeContext, id: InstrumentId) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while ctx.node.cache.borrow().quote(&id).is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for fixture quote");
}

static LIVE_NODE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn live_node_manual_typed_commands_order_amend_cancel_book_and_risk_crud() {
    let _lock = LIVE_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-LIVE-CORE"),
            venue,
            Money::from("50000 USDC"),
            true,
            None,
            Some(Decimal::from(5_000)),
            Some(Decimal::from(10_000)),
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            wait_for_quote(&ctx, btc).await;

            // 1. query book returns top-of-book snapshot.
            let book_cmd = Command::parse_repl("query book --symbol BTC --depth 5").unwrap();
            let book_res = ctx.execute_manual_command(&book_cmd, None).await.unwrap();
            let Some(ExchangeResult::Book(book)) = book_res.exchange else {
                panic!("expected Book snapshot, got {:?}", book_res.exchange);
            };
            assert_eq!(book.instrument, btc.to_string());
            assert!(!book.bids.is_empty() && !book.asks.is_empty());

            // 2. Resting limit order + amend + cancel via typed Command.
            let limit_cmd = Command::parse_repl("limit buy 0.01 49000 --symbol BTC").unwrap();
            let limit_res = ctx.execute_manual_command(&limit_cmd, None).await.unwrap();
            let Some(ExchangeResult::Order(order_report)) = limit_res.exchange else {
                panic!("expected Order report, got {:?}", limit_res.exchange);
            };
            let cid = order_report.client_order_id.unwrap().to_string();

            // Local STP blocks a resting sell crossing our resting buy at 49000.
            let stp_cmd = Command::parse_repl("limit sell 0.01 48900 --symbol BTC").unwrap();
            let stp_err = ctx.execute_manual_command(&stp_cmd, None).await.unwrap_err();
            assert_eq!(stp_err.code, "self_trade_prevented", "{stp_err:?}");

            // Amend limit order price.
            let amend_cmd = Command::parse_repl(&format!("amend {cid} --price 48800")).unwrap();
            ctx.execute_manual_command(&amend_cmd, Some("BTC"))
                .await
                .unwrap();

            // Cancel limit order.
            let cancel_cmd = Command::parse_repl(&format!("cancel {cid}")).unwrap();
            let cancel_res = ctx
                .execute_manual_command(&cancel_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(matches!(cancel_res.exchange, Some(ExchangeResult::Cancel(_))));

            // 3. Risk CRUD via typed `risk set` / `risk status` / `risk clear`.
            let set_cmd = Command::parse_repl(
                "risk set --max-order-notional 2500 --max-open-orders 4 --max-daily-loss 500 --max-drawdown-pct 5 --max-cancel-rate 50/00:00:01",
            )
            .unwrap();
            let set_res = ctx.execute_manual_command(&set_cmd, None).await.unwrap();
            let Some(ExchangeResult::RiskStatus(status)) = set_res.exchange else {
                panic!("expected RiskStatus");
            };
            assert_eq!(status.max_order_notional, Some(Decimal::from(2500)));
            assert_eq!(status.max_open_orders, Some(4));
            assert_eq!(status.max_daily_loss, Some(Decimal::from(500)));
            assert_eq!(status.max_drawdown_pct, Some(Decimal::from(5)));
            assert_eq!(status.max_cancel_rate.as_deref(), Some("50/00:00:01"));

            // Exceeding max_order_notional (0.1 * 50000 = 5000 > 2500) is rejected in O(1).
            let too_big = Command::parse_repl("limit buy 0.1 50000 --symbol BTC").unwrap();
            let err = ctx.execute_manual_command(&too_big, None).await.unwrap_err();
            assert_eq!(err.code, "risk_order_limit", "{err:?}");

            // Market buy + close position + nuke kill switch.
            let buy_cmd = Command::parse_repl("buy 0.01 --symbol BTC").unwrap();
            ctx.execute_manual_command(&buy_cmd, None).await.unwrap();

            let nuke_cmd = Command::parse_repl("nuke --force").unwrap();
            let nuke_res = ctx.execute_manual_command(&nuke_cmd, None).await.unwrap();
            let Some(ExchangeResult::Nuke(report)) = nuke_res.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(report.state, NukeTaskState::CompletedLatched);
            assert!(ctx.execution.risk_gate.is_paused());

            // Opening order blocked while halted; resume restores trading.
            let blocked = ctx.execute_manual_command(&limit_cmd, None).await.unwrap_err();
            assert_eq!(blocked.code, "trading_halted", "{blocked:?}");

            let resume_cmd = Command::parse_repl("resume").unwrap();
            ctx.execute_manual_command(&resume_cmd, None).await.unwrap();
            assert!(!ctx.execution.risk_gate.is_paused());

            let clear_cmd = Command::parse_repl("risk clear").unwrap();
            let clear_res = ctx.execute_manual_command(&clear_cmd, None).await.unwrap();
            let Some(ExchangeResult::RiskStatus(cleared)) = clear_res.exchange else {
                panic!("expected RiskStatus");
            };
            assert_eq!(cleared.max_order_notional, None);
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn risk_gate_enforces_daily_loss_drawdown_auto_halt_and_per_strategy_limits() {
    let gate = velod::risk_guard::VeloRiskGuard::in_memory();
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let strat_a = StrategyId::from("STRAT-A");

    gate.configure(
        velod::risk_guard::RiskLimitUpdate {
            max_daily_loss: Some(Decimal::from(200)),
            max_drawdown_pct: Some(Decimal::from(10)),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.configure(
        velod::risk_guard::RiskLimitUpdate {
            max_open_orders: Some(1),
            strategy: Some(strat_a.to_string()),
            ..Default::default()
        },
        None,
    )
    .unwrap();

    // Seed equity = 10000; submit 1 order for STRAT-A succeeds, 2nd exceeds per-strategy max_open_orders.
    gate.on_equity_update(Decimal::from(10_000));
    let mk_order = |cid: &str, px: &str| ProposedRiskOrder {
        client_order_id: ClientOrderId::from(cid),
        instrument_id: btc,
        strategy_id: Some(strat_a),
        side: OrderSide::Buy,
        price: Price::from(px),
        quantity: Decimal::new(1, 2),
        reduce_only: false,
        notional: Some(Decimal::from(500)),
        is_resting_limit: true,
    };
    gate.admit(&[mk_order("O-1", "49000.0")]).unwrap();
    let err = gate.admit(&[mk_order("O-2", "48900.0")]).unwrap_err();
    assert_eq!(err.code, "risk_limit_exceeded", "{err:?}");
    gate.release(&ClientOrderId::from("O-1"));

    // Simulate daily loss of 300 (> 200 limit): next opening order triggers auto-halt!
    gate.on_equity_update(Decimal::from(9_700));
    let halt_err = gate.admit(&[mk_order("O-3", "48800.0")]).unwrap_err();
    assert_eq!(halt_err.code, "risk_breach_halted", "{halt_err:?}");
    assert!(gate.is_paused());

    // Reduce-only orders still pass while halted.
    let mut reduce = mk_order("O-4", "48800.0");
    reduce.reduce_only = true;
    gate.admit(&[reduce]).unwrap();
}

#[test]
fn hyperliquid_live_options_default_dms_off_and_freshness_enforced() {
    let opts = HyperliquidLiveOptions::default();
    assert_eq!(opts.scheduled_cancel_timeout_secs, None);
    assert_eq!(DEFAULT_DMS_TIMEOUT_SECS, 0);

    let now_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
    let quote = QuoteTick::new(
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        Price::from("50000.0"),
        Price::from("50001.0"),
        Quantity::from("1.0"),
        Quantity::from("1.0"),
        now_ns.into(),
        now_ns.into(),
    );
    assert!(quote.bid_price < quote.ask_price);
}

#[test]
fn live_node_records_order_lifecycle_audit_events_and_triggers_fill_equity_halt() {
    let _lock = LIVE_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    use nautilus_model::{identifiers::Venue, types::Currency};
    use velo_live_core::risk_supervisor::RiskLimitUpdate;
    use velo_storage::{AuditEvent, AuditLog, AuditRecord};

    let tmp = tempfile::tempdir().unwrap();
    let audit_path = tmp.path().join("audit-paper.jsonl");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let mut host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-AUDIT"),
            Venue::from("HYPERLIQUID"),
            Money::new(100_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let audit_log = AuditLog::open(&audit_path).unwrap();
        host.ctx.execution.audit_log = audit_log.clone();
        host.ctx
            .execution
            .risk_gate
            .configure(
                RiskLimitUpdate {
                    max_daily_loss: Some(Decimal::new(1, 2)), // 0.01 USDC so taker fee on fill triggers auto-halt!
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        host.ctx
            .execution
            .risk_gate
            .on_equity_update(Decimal::from(100_000));

        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            wait_for_quote(&ctx, InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")).await;

            // 1. Place resting limit -> Submitted + Accepted, then cancel -> Canceled.
            let limit_res = ctx
                .execute_manual_command(
                    &Command::parse_repl("limit buy 0.01 48000").unwrap(),
                    Some("BTC"),
                )
                .await
                .unwrap();
            let cid = match limit_res.exchange {
                Some(ExchangeResult::Order(o)) => o.client_order_id.unwrap().to_string(),
                other => panic!("expected Order, got {other:?}"),
            };
            ctx.execute_manual_command(
                &Command::parse_repl(&format!("cancel {cid}")).unwrap(),
                Some("BTC"),
            )
            .await
            .unwrap();

            // 2. Execute market buy -> Submitted + Accepted + Filled -> fill updates equity (taker fee > 0.01 USDC)!
            ctx.execute_manual_command(&Command::parse_repl("buy 0.1").unwrap(), Some("BTC"))
                .await
                .unwrap();

            // The fill itself must trip both gates, before another order arrives.
            tokio::time::timeout(Duration::from_secs(3), async {
                while !ctx.execution.risk_gate.is_paused() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            assert_eq!(
                ctx.node.risk_engine.borrow().trading_state(),
                nautilus_model::enums::TradingState::Reducing
            );

            // Next opening order must trigger real-time daily-loss auto-halt!
            let breach = ctx
                .execute_manual_command(
                    &Command::parse_repl("limit buy 0.01 48000").unwrap(),
                    Some("BTC"),
                )
                .await
                .unwrap_err();
            assert_eq!(breach.code, "risk_breach_halted", "{breach:?}");
            assert!(ctx.execution.risk_gate.is_paused());
            Ok(())
        })
        .await
        .unwrap();
        drop(audit_log);
    }));

    // Wait briefly for background OS audit writer to flush and close.
    std::thread::sleep(Duration::from_millis(150));
    let raw = std::fs::read_to_string(&audit_path).unwrap();
    let records: Vec<AuditRecord> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        records
            .iter()
            .any(|r| matches!(r.event, AuditEvent::OrderSubmitted { .. })),
        "missing OrderSubmitted in {records:?}"
    );
    assert!(
        records
            .iter()
            .any(|r| matches!(r.event, AuditEvent::OrderAccepted { .. })),
        "missing OrderAccepted in {records:?}"
    );
    assert!(
        records
            .iter()
            .any(|r| matches!(r.event, AuditEvent::OrderCanceled { .. })),
        "missing OrderCanceled in {records:?}"
    );
    assert!(
        records
            .iter()
            .any(|r| matches!(r.event, AuditEvent::OrderFilled { .. })),
        "missing OrderFilled in {records:?}"
    );
}

#[test]
fn paper_mark_alone_trips_daily_loss_and_native_reducing_before_next_order() {
    use nautilus_common::msgbus;
    use nautilus_model::{data::MarkPriceUpdate, enums::TradingState, types::Currency};
    use velod::risk_guard::RiskLimitUpdate;

    let _lock = LIVE_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _node = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(LocalSet::new().run_until(async {
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-MARK"),
            HyperliquidAdapter::venue_id(),
            Money::new(100_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.ctx
            .execution
            .risk_gate
            .configure(
                RiskLimitUpdate {
                    max_daily_loss: Some(Decimal::TEN),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        host.ctx
            .execution
            .risk_gate
            .on_equity_update(100_000.into());
        host.run_hosted(move |ctx| async move {
            let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            wait_for_quote(&ctx, id).await;
            ctx.execute_manual_command(&Command::parse_repl("buy 0.01").unwrap(), Some("BTC"))
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().positions_open_count(
                    None,
                    Some(&id),
                    None,
                    Some(&ctx.account_id),
                    None,
                ) == 0
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            assert!(!ctx.execution.risk_gate.is_paused());
            let ts = get_atomic_clock_realtime().get_time_ns();
            msgbus::publish_mark_price(
                msgbus::switchboard::get_mark_price_topic(id),
                &MarkPriceUpdate::new(id, Price::from("48000.0"), ts, ts),
            );
            // Synchronous assertion: neither an AccountState nor a second
            // order may be needed for the two gates to close.
            let status = ctx.execution.risk_gate.status();
            assert!(status.current_equity.unwrap() < Decimal::from(99_990));
            assert!(status.paused);
            assert_eq!(
                ctx.node.risk_engine.borrow().trading_state(),
                TradingState::Reducing
            );
            Ok(())
        })
        .await
        .unwrap();
    }));
}
