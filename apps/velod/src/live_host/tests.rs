use nautilus_model::orders::Order;
use std::sync::atomic::{AtomicBool, Ordering};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, Symbol},
    instruments::{Instrument, InstrumentAny},
    orders::{OrderAny, limit::LimitOrder},
    types::{Money, Price, Quantity},
};
use tokio::{
    runtime::Builder,
    sync::{oneshot, watch},
    task::LocalSet,
};
use velo_command::{
    command::Command,
    protocol::{NukeTaskState, RecoveryState},
};
use velo_storage::AuditLog;
use velo_strategy_step::{StrategyBatchOrder, StrategyTrade};

use super::{lifecycle::WatcherGuard, *};

mod fault_cleanup;
pub(super) mod resume_races;
pub(super) mod startup_risk;

mod account_burst {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use nautilus_model::enums::TradingState;
    use serde_json::{Value, json};
    use std::sync::{Arc, atomic::AtomicU32};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        sync::broadcast,
    };
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    use velo_live_core::risk_supervisor::RiskLimitUpdate;

    const WAIT: Duration = Duration::from_secs(8);

    #[derive(Clone, Copy)]
    enum Case {
        StartupRetry,
        Queue(usize),
        LateLoss(usize),
        LatePosition,
        Matching,
        RoundTrip { fee: u32, late: bool, reset: bool },
        CashGap { today: bool, covered: bool },
        DeferredAlerts { if_needed: bool },
        Fill(Gap, FillTiming),
    }

    #[derive(Default)]
    struct Exchange {
        start_flat: bool,
        http_equity: AtomicU32,
        http_liquidation: std::sync::Mutex<Option<(u64, Option<u32>)>>,
        filled_position_value: AtomicU32,
        startup_history: AtomicU32,
        hold: AtomicBool,
        waiting: tokio::sync::Notify,
        release: tokio::sync::Notify,
        buys: AtomicU32,
    }

    impl Exchange {
        // Initial 0.001 BTC at 50,000 plus a buy of 0.001 at 45,000.
        // Serve the same position to private reports and recovery reads.
        fn account(&self, equity: u32) -> Value {
            let mut image = clearinghouse(equity);
            if self.start_flat {
                image["assetPositions"] = json!([]);
                image["withdrawable"] = json!(equity.to_string());
                for summary in ["marginSummary", "crossMarginSummary"] {
                    image[summary]["totalNtlPos"] = json!("0");
                    image[summary]["totalMarginUsed"] = json!("0");
                }
                return image;
            }
            let value = self.filled_position_value.load(Ordering::SeqCst);
            if value != 0 {
                let position = &mut image["assetPositions"][0]["position"];
                position["szi"] = json!("0.002");
                position["entryPx"] = json!("47500");
                position["positionValue"] = json!(value.to_string());
                position["unrealizedPnl"] = json!((i64::from(value) - 95).to_string());
                for summary in ["marginSummary", "crossMarginSummary"] {
                    image[summary]["totalNtlPos"] = json!(value.to_string());
                }
            }
            image
        }
    }

    fn clearinghouse(equity: u32) -> Value {
        let margin = json!({"accountValue":equity.to_string(),"totalMarginUsed":"10",
            "totalNtlPos":"50","totalRawUsd":equity.to_string()});
        json!({
            "time":get_atomic_clock_realtime().get_time_ms(),
            "assetPositions":[{"type":"oneWay","position":{
                "coin":"BTC","szi":"0.001","entryPx":"50000","positionValue":"50",
                "unrealizedPnl":"0","returnOnEquity":"0","marginUsed":"10",
                "leverage":{"type":"cross","value":5},
                "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
            }}],
            "withdrawable":(equity-10).to_string(), "crossMaintenanceMarginUsed":"0",
            "marginSummary":margin, "crossMarginSummary":margin
        })
    }

    async fn serve_snapshot(
        stream: tokio::net::TcpStream,
        case: Case,
        exchange: Arc<Exchange>,
    ) -> anyhow::Result<()> {
        let mut io = BufReader::new(stream);
        let mut length = 0;
        loop {
            let mut line = String::new();
            if io.read_line(&mut line).await? == 0 {
                return Ok(());
            }
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse()?;
            }
        }
        let mut buf = vec![0; length];
        io.read_exact(&mut buf).await?;
        let request: Value = serde_json::from_slice(&buf)?;
        let meta = json!({"universe":[{"name":"BTC","szDecimals":5,
            "maxLeverage":50,"onlyIsolated":false}]});
        let reply = match request["type"].as_str().unwrap_or_default() {
            "meta" => meta,
            "allPerpMetas" => json!([meta]),
            "metaAndAssetCtxs" => json!([meta,[{"funding":"0","openInterest":"1",
                "prevDayPx":"50000","dayNtlVlm":"1000000","premium":"0",
                "oraclePx":"50000","markPx":"50000","midPx":"50000"}]]),
            "perpDexs" => json!([null]),
            "spotMeta" => json!({"tokens":[],"universe":[]}),
            "spotMetaAndAssetCtxs" => json!([{"tokens":[],"universe":[]},[]]),
            "spotClearinghouseState" => json!({"balances":[]}),
            "clearinghouseState" => {
                let mut state = exchange.account(exchange.http_equity.load(Ordering::SeqCst));
                if let Some((time, price)) = *exchange.http_liquidation.lock().unwrap() {
                    state["time"] = json!(time);
                    state["assetPositions"][0]["position"]["liquidationPx"] =
                        json!(price.map(|p| p.to_string()));
                }
                state
            }
            "userAbstraction" => {
                if exchange.hold.swap(false, Ordering::SeqCst) {
                    exchange.waiting.notify_one();
                    timeout(WAIT, exchange.release.notified()).await?;
                }
                json!("disabled")
            }
            "twapHistory" if matches!(case, Case::StartupRetry) => {
                match exchange.startup_history.fetch_add(1, Ordering::SeqCst) {
                    // Fail the initial pass so IPC is serving during the retry loop.
                    0 => json!({}),
                    1 | 2 => {
                        exchange.waiting.notify_one();
                        timeout(WAIT, exchange.release.notified()).await?;
                        json!([])
                    }
                    _ => json!([]),
                }
            }
            "userRateLimit" => json!({"nRequestsCap":10000,"nRequestsUsed":0}),
            _ => json!([]),
        }
        .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        );
        io.get_mut().write_all(response.as_bytes()).await?;
        Ok(())
    }

    async fn serve_feed(
        stream: tokio::net::TcpStream,
        mut bursts: broadcast::Receiver<(usize, u32)>,
        case: Case,
        exchange: Arc<Exchange>,
    ) -> anyhow::Result<()> {
        let mut ws = accept_async(stream).await?;
        let mut user = None;
        loop {
            tokio::select! {
                message = ws.next() => {
                    let Some(Ok(Message::Text(text))) = message else { return Ok(()) };
                    let request: Value = serde_json::from_str(&text)?;
                    let sub = &request["subscription"];
                    if sub["type"] == "clearinghouseState" {
                        user = Some(sub["user"].clone());
                    }
                    let mut accepted = None;
                    let response = match request["method"].as_str() {
                        Some("ping") => json!({"channel":"pong"}),
                        Some("post") => {
                            let action = &request["request"]["payload"]["action"];
                            let result = if action["type"] == "order" {
                                let order = &action["orders"][0];
                                if order["b"] == true {
                                    exchange.buys.fetch_add(1, Ordering::SeqCst);
                                }
                                // Only acknowledge a reduce-only sell on the wire.
                                if order["r"] == true && order["b"] == false {
                                    let now = get_atomic_clock_realtime().get_time_ms();
                                    accepted = Some(json!({"channel":"orderUpdates","data":[{
                                        "order":{"coin":"BTC","side":"A","limitPx":order["p"],
                                            "sz":order["s"],"origSz":order["s"],"oid":701,
                                            "cloid":order["c"],"timestamp":now},
                                        "status":"open","statusTimestamp":now}]}));
                                    json!({"type":"order","data":{"statuses":[{"resting":{
                                        "oid":701,"cloid":order["c"]}}]}})
                                } else {
                                    json!({"type":"order","data":{"statuses":[{"error":"not a reduction"}]}})
                                }
                            } else {
                                json!({"type":"default"})
                            };
                            json!({"channel":"post","data":{"id":request["id"],
                                "response":{"type":"action","payload":{"status":"ok","response":result}}}})
                        }
                        _ => json!({"channel":"subscriptionResponse","data":request}),
                    };
                    ws.send(Message::Text(response.to_string().into())).await?;
                    if sub["type"] == "allDexsClearinghouseState" {
                        let account = exchange.account(exchange.http_equity.load(Ordering::SeqCst));
                        let frame = json!({"channel":"allDexsClearinghouseState","data":{
                            "user":sub["user"],"clearinghouseStates":[["",account]]
                        }});
                        ws.send(Message::text(frame.to_string())).await?;
                    }
                    if let Some(update) = accepted {
                        ws.send(Message::Text(update.to_string().into())).await?;
                    }
                }
                batch = bursts.recv() => {
                    let (count, last) = batch?;
                    let Some(ref user) = user else { continue };
                    for i in 0..count {
                        let equity = if i == 0 && matches!(case, Case::Queue(_)) {
                            70
                        } else if i+1 == count { last } else { 100 };
                        let mut state = exchange.account(equity);
                        if matches!(case, Case::LatePosition) && count == 1 {
                            state["assetPositions"][0]["position"]["szi"] = json!("0.002");
                            state["assetPositions"][0]["position"]["positionValue"] = json!("100");
                        }
                        if let Case::RoundTrip { fee, .. } = case {
                            let day = 86_400_000;
                            let midnight = (get_atomic_clock_realtime().get_time_ms() / day + 1) * day;
                            let cash = 101 - 2 * fee;
                            let value = 50 + equity - cash;
                            state["time"] = json!(midnight + if equity == cash { 0 } else { 4 });
                            let p = &mut state["assetPositions"][0]["position"];
                            p["positionValue"] = json!(value.to_string());
                            p["unrealizedPnl"] = json!((i64::from(value) - 50).to_string());
                            for key in ["marginSummary", "crossMarginSummary"] {
                                state[key]["totalNtlPos"] = json!(value.to_string());
                                state[key]["totalRawUsd"] = json!(cash.to_string());
                            }
                        }
                        let msg = json!({"channel":"clearinghouseState","data":{
                            "user":user,"dex":"","clearinghouseState":state}});
                        ws.feed(Message::Text(msg.to_string().into())).await?;
                    }
                    ws.flush().await?;
                }
            }
        }
    }

    async fn fixture(
        audit: AuditLog,
        case: Case,
        exchange: Arc<Exchange>,
    ) -> (LiveNodeHost, broadcast::Sender<(usize, u32)>) {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http.local_addr().unwrap();
        let ws_addr = ws.local_addr().unwrap();
        let (feed, _) = broadcast::channel(8);
        let subscriptions = feed.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    Ok((stream, _)) = http.accept() => { tokio::spawn(serve_snapshot(stream, case, exchange.clone())); }
                    Ok((stream, _)) = ws.accept() => { tokio::spawn(serve_feed(stream, subscriptions.subscribe(), case, exchange.clone())); }
                }
            }
        });
        let account_id = AccountId::from("HYPERLIQUID-001");
        let host = LiveNodeHost::build(LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-BURST"),
            venue: HyperliquidAdapter::venue_id(),
            venue_env: VenueEnvironment::Testnet,
            account_id,
            live_options: HyperliquidLiveOptions {
                account_id: Some(account_id),
                base_url_http: Some(format!("http://{http_addr}/info")),
                base_url_exchange: Some(format!("http://{http_addr}/exchange")),
                base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                normalize_prices: true,
                ..Default::default()
            },
            credentials: Some(VenueCredentials {
                api_secret: "01".repeat(32),
                api_key: None,
                account_address: None,
                vault_address: None,
            }),
            risk_config_store: None,
            audit_log: Some(audit),
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        })
        .unwrap();
        (host, feed)
    }

    async fn until(mut condition: impl FnMut() -> bool) {
        timeout(WAIT, async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    fn order(reduce_only: bool) -> ProposedRiskOrder {
        ProposedRiskOrder {
            client_order_id: ClientOrderId::from("BURST-001"),
            instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            strategy_id: None,
            side: if reduce_only {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            },
            price: Price::from("50000"),
            quantity: Decimal::new(1, 3),
            reduce_only,
            notional: None,
            is_resting_limit: true,
        }
    }

    fn spin_until(mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < WAIT, "recovery barrier timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    // Drive only the real recovery future. Socket readers and loopback servers
    // keep running, while the LocalSet cannot drain account callbacks.
    fn finish<F: std::future::Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(tokio::task::unconstrained(future));
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        let mut result = None;
        spin_until(|| {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut cx) {
                result = Some(value);
            }
            result.is_some()
        });
        result.unwrap()
    }

    async fn during_recovery(
        ctx: LiveNodeContext,
        case: Case,
        feed: broadcast::Sender<(usize, u32)>,
        exchange: Arc<Exchange>,
        path: std::path::PathBuf,
    ) -> anyhow::Result<()> {
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let gates = &handle.gates;
        let risk = ctx.risk_gate();
        let revision = gates.private_revision();
        // The initial gap contains no low. Only a subsequent report can trip the limit.
        feed.send((65, 101)).unwrap();
        spin_until(|| gates.latest_equity_usdc() == Some(101.into()));
        assert!(gates.valuation_overflow());
        assert_eq!(gates.private_revision(), revision + 1);
        if let Case::DeferredAlerts { if_needed } = case {
            let recover = || {
                if if_needed {
                    risk.set_reconcile_blocking(true);
                    finish(ctx.reconcile_account_recovery_if_needed()).unwrap();
                } else {
                    finish(ctx.reconcile_account_recovery()).unwrap();
                }
                assert!(ctx.require_current_account().is_ok());
            };
            recover();
            feed.send((65, 102)).unwrap();
            spin_until(|| gates.latest_equity_usdc() == Some(102.into()));
            assert_eq!(gates.private_revision(), revision + 2);
            assert!(gates.valuation_overflow());
            if if_needed {
                // Both incidents are historical when the observer first runs.
                recover();
            }
            ctx.observe_valuation_overflow();
            assert_eq!(risk.reconcile_blocking(), !if_needed);
            if !if_needed {
                recover();
            }
            ctx.observe_valuation_overflow();
            let alerts = || {
                std::fs::read_to_string(&path)
                    .unwrap_or_default()
                    .matches("valuation_overflow")
                    .count()
            };
            until(|| alerts() >= 2).await;
            assert_eq!(alerts(), 2);
            assert!(!risk.reconcile_blocking());
            assert!(ctx.recovery_status().last_error.is_none());
            assert!(gates.acquire_order_guard(true).is_ok());
            return Ok(());
        }

        let account = || {
            ctx.node
                .cache
                .borrow()
                .account(&ctx.account_id)
                .unwrap()
                .last_event()
                .unwrap()
        };
        let balance = || account().balances[0].total.as_decimal();
        exchange.hold.store(true, Ordering::SeqCst);
        let mut recovery = Box::pin(tokio::task::unconstrained(ctx.reconcile_account_recovery()));
        tokio::select! {
            result = recovery.as_mut() => panic!("early recovery {result:?}"),
            () = async {
                timeout(WAIT, exchange.waiting.notified()).await.unwrap();
                until(|| balance() == Decimal::from(101)).await;
            } => {}
        }
        match case {
            Case::Matching => {
                let events = || {
                    ctx.node
                        .cache
                        .borrow()
                        .account(&ctx.account_id)
                        .unwrap()
                        .events()
                        .len()
                };
                let original = events();
                feed.send((250, 100)).unwrap();
                until(|| events() >= original + 250).await;
                exchange.release.notify_one();
                finish(recovery).unwrap();
                assert_eq!(gates.private_revision(), revision + 1);
                assert!(ctx.require_current_account().is_ok());
                assert!(!gates.valuation_overflow());
                assert!(gates.acquire_order_guard(true).is_ok());
                return Ok(());
            }
            Case::LatePosition => {
                // Hold publication after the preliminary position check. Use a
                // separate observer to prove that the new position was accepted
                // before releasing the lock, without a timing-based sleep.
                assert!(!gates.take_position_discrepancy(
                    &ctx.node.cache.borrow(),
                    ctx.account_id,
                    ctx.primary_venue
                ));
                let peer = gates.clone();
                let (id, venue) = (ctx.account_id, ctx.primary_venue);
                let (ready, rx) = std::sync::mpsc::channel();
                let writer = std::thread::spawn(move || {
                    let _hold = peer.latest_equity_usdc.read();
                    ready.send(()).unwrap();
                    spin_until(|| peer.latest_equity_usdc.try_read().is_none());
                    feed.send((1, 100)).unwrap();
                    let cache = nautilus_common::cache::Cache::default();
                    spin_until(|| peer.take_position_discrepancy(&cache, id, venue));
                });
                rx.recv_timeout(WAIT).unwrap();
                exchange.release.notify_one();
                let err = finish(recovery).unwrap_err();
                writer.join().unwrap();
                assert!(err.contains("Private positions disagree"), "{err}");
            }
            Case::LateLoss(count) => {
                feed.send((count, 70)).unwrap();
                spin_until(|| gates.latest_equity_usdc() == Some(70.into()));
                assert_eq!(balance(), Decimal::from(101));
                exchange.release.notify_one();
                let err = finish(recovery).unwrap_err();
                assert_eq!(
                    err,
                    "Account ledger changed during snapshot collection, retrying"
                );
                assert_eq!(gates.latest_equity_usdc(), Some(70.into()));
            }
            _ => unreachable!(),
        }
        assert_eq!(gates.private_revision(), revision + 1);
        assert!(risk.reconcile_blocking());
        assert!(gates.valuation_overflow());
        assert!(!gates.opening.account_snapshot_current());
        assert!(gates.acquire_order_guard(true).is_err());
        assert!(gates.acquire_order_guard(false).is_ok());
        assert!(risk.admit(&[order(false)]).is_err());
        // A fresh request returning the same stale image cannot consume the conflict.
        finish(ctx.reconcile_account_recovery()).unwrap_err();
        assert!(!gates.opening.account_snapshot_current());
        let ts = get_atomic_clock_realtime().get_time_ns();
        ctx.node
            .cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                order(false).instrument_id,
                Price::from("49999.0"),
                Price::from("50001.0"),
                Quantity::from("1.0"),
                Quantity::from("1.0"),
                ts,
                ts,
            ))
            .unwrap();
        let buy = Command::parse_repl("limit buy 0.001 49000").unwrap();
        ctx.execute_manual_command(&buy, Some("BTC"))
            .await
            .unwrap_err();
        assert_eq!(exchange.buys.load(Ordering::SeqCst), 0);
        if let Case::LateLoss(_) = case {
            exchange.http_equity.store(70, Ordering::SeqCst);
            ctx.reconcile_account_recovery().await.unwrap();
            until(|| balance() == Decimal::from(70)).await;
            assert!(!risk.reconcile_blocking());
            assert_eq!(risk.status().current_equity, Some(70.into()));
            assert!(
                risk.status()
                    .halt_reason
                    .unwrap()
                    .contains("max_daily_loss")
            );
            assert!(gates.acquire_order_guard(true).is_err());
            let sell = Command::parse_repl("limit sell 0.001 52000 --reduce-only").unwrap();
            let ack = ctx
                .execute_manual_command(&sell, Some("BTC"))
                .await
                .unwrap();
            assert!(matches!(ack.exchange, Some(ExchangeResult::Order(_))));
            assert_eq!(exchange.buys.load(Ordering::SeqCst), 0);
        }
        Ok(())
    }

    fn run(case: Case) {
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        LocalSet::new().block_on(&rt, async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("audit.jsonl");
            let exchange = Arc::new(Exchange::default());
            exchange.http_equity.store(100, Ordering::SeqCst);
            let (host, feed) =
                fixture(AuditLog::open(&path).unwrap(), case, exchange.clone()).await;
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(WAIT).await?;
                let handle = ctx
                    .venue
                    .adapter
                    .as_ref()
                    .unwrap()
                    .execution_handle()
                    .unwrap();
                let gates = &handle.gates;
                let risk = ctx.risk_gate();
                if matches!(case, Case::StartupRetry) {
                    // The retry has sampled its target but is waiting for TWAP
                    // history, before the snapshot observes the book.
                    timeout(WAIT, exchange.waiting.notified()).await?;
                    let target = risk.reconcile_dirty_seq();
                    assert!(!gates.recovery.state().ready);
                    assert!(ctx.execution.last_reconcile_error.borrow().is_some());
                    risk.mark_reconcile_dirty();
                    exchange.release.notify_one();

                    // The retry succeeded, but it could only confirm its own
                    // target. Hold the next read to observe the closed gate.
                    timeout(WAIT, exchange.waiting.notified())
                        .await
                        .unwrap_or_else(|_| {
                            panic!(
                                "No follow-up startup read: {:?}",
                                ctx.execution.last_reconcile_error.borrow()
                            )
                        });
                    assert!(ctx.execution.last_reconcile_error.borrow().is_none());
                    assert_eq!(ctx.execution.twaps.borrow().completed_target, target);
                    assert!(risk.reconcile_dirty_seq() > target && risk.reconcile_blocking());
                    assert!(!gates.recovery.state().ready);
                    assert!(ctx.require_current_account().is_err());
                    exchange.release.notify_one();
                    until(|| gates.recovery.state().ready).await;
                    assert_eq!(exchange.startup_history.load(Ordering::SeqCst), 3);
                    assert!(ctx.require_current_account().is_ok());
                    assert!(!risk.reconcile_blocking());
                    return Ok(());
                }
                until(|| ctx.require_current_account().is_ok()).await;
                assert_eq!(risk.status().current_equity, Some(100.into()));
                assert!(risk.has_positions());
                assert!(gates.acquire_order_guard(true).is_ok());
                if let Case::RoundTrip { fee, late, reset } = case {
                    return round_trip(ctx, exchange, feed, fee, late, reset).await;
                }
                if let Case::CashGap { today, covered } = case {
                    verify_cash_gap(&ctx, &exchange, today, covered);
                    return Ok(());
                }
                if let Case::Fill(gap, timing) = case {
                    return fill_at_snapshot_gap(ctx, exchange, feed, gap, timing, path).await;
                }
                let daily = !matches!(case, Case::Queue(64 | 65 | 250));
                risk.configure(
                    RiskLimitUpdate {
                        max_daily_loss: daily.then_some(20.into()),
                        max_drawdown_pct: (!daily).then_some(20.into()),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
                let Case::Queue(count) = case else {
                    return during_recovery(ctx, case, feed, exchange, path).await;
                };
                // The actual socket reader runs on a separate runtime. Hold this
                // LocalSet until the final distinct equity proves all reports
                // arrived, so no spawn_local risk callback can drain the queue.
                let burst = |n, last: u32| {
                    feed.send((n, last)).unwrap();
                    spin_until(|| gates.latest_equity_usdc() == Some(last.into()));
                };
                if count <= 64 {
                    burst(count, 101);
                    assert!(gates.opening.account_snapshot_current());
                    assert!(!gates.valuation_overflow());
                    until(|| risk.status().current_equity == Some(101.into())).await;
                    let rule = if count == 63 {
                        "max_daily_loss"
                    } else {
                        "max_drawdown_pct"
                    };
                    assert!(risk.status().halt_reason.unwrap().contains(rule));
                    assert!(!risk.reconcile_blocking());
                    assert_eq!(
                        risk.admit(&[order(false)]).unwrap_err().code,
                        "risk_breach_halted"
                    );
                    assert_eq!(
                        ctx.node.risk_engine.borrow().trading_state(),
                        TradingState::Reducing
                    );
                    return Ok(());
                }
                if count == 250 {
                    let _permit = ctx.execution.reconcile_lock.lock().await;
                    let delayed = ctx
                        .node
                        .cache
                        .borrow()
                        .account(&ctx.account_id)
                        .unwrap()
                        .last_event()
                        .unwrap();
                    burst(count, 101);
                    // Force the delayed consumer to run before the watcher.
                    ctx.update_risk_equity(Some(&delayed), delayed.ts_event.as_millis());
                    assert!(risk.reconcile_blocking());
                    assert_eq!(
                        ctx.node.risk_engine.borrow().trading_state(),
                        TradingState::Reducing
                    );
                    let sell = Command::parse_repl("limit sell 0.001 52000 --reduce-only").unwrap();
                    let ack = ctx
                        .execute_manual_command(&sell, Some("BTC"))
                        .await
                        .unwrap();
                    assert!(matches!(ack.exchange, Some(ExchangeResult::Order(_))));
                    assert!(gates.valuation_overflow());
                    return Ok(());
                }
                for (n, last) in [(65, 101), (250, 102)] {
                    let mut old_read = Box::pin(ctx.reconcile_account_recovery());
                    let permit = if n == 65 {
                        Some(ctx.execution.reconcile_lock.lock().await)
                    } else {
                        // Stop the real recovery after it sampled this connection
                        // and revision, before the first HTTP response.
                        assert!(futures::poll!(old_read.as_mut()).is_pending());
                        assert!(risk.reconcile_blocking());
                        None
                    };
                    let revision = gates.private_revision();
                    let generation = gates.connection.state().generation;
                    let reduction = gates.acquire_order_guard(false).unwrap();
                    burst(n, last);
                    assert!(gates.valuation_overflow());
                    assert!(!gates.opening.account_snapshot_current());
                    assert!(gates.acquire_order_guard(true).is_err());
                    reduction.check().unwrap();
                    assert!(!gates.confirm_account_snapshot_if_current(generation, revision));
                    until(|| ctx.execution.last_reconcile_error.borrow().is_some()).await;
                    assert!(risk.reconcile_blocking());
                    assert!(
                        ctx.recovery_status()
                            .last_error
                            .unwrap()
                            .contains("overflow")
                    );
                    assert_eq!(
                        ctx.node.risk_engine.borrow().trading_state(),
                        TradingState::Reducing
                    );
                    assert_eq!(
                        risk.admit(&[order(false)]).unwrap_err().code,
                        "recovery_in_progress"
                    );
                    risk.admit(&[order(true)]).unwrap();
                    risk.release(&order(true).client_order_id);
                    assert!(gates.acquire_order_guard(false).is_ok());
                    assert!(gates.valuation_overflow());
                    assert!(!gates.opening.account_snapshot_current());
                    let delayed = ctx
                        .node
                        .cache
                        .borrow()
                        .account(&ctx.account_id)
                        .unwrap()
                        .last_event()
                        .unwrap();
                    if n == 250 {
                        risk.set_paused_in_memory(true, Some(&ctx.node.risk_engine));
                        let failure = old_read.await.unwrap_err();
                        assert!(failure.contains("Execution changed"), "{failure}");
                        assert!(risk.reconcile_blocking());
                        assert!(gates.valuation_overflow());
                    }
                    drop(permit);
                    until(|| ctx.require_current_account().is_ok()).await;
                    ctx.update_risk_equity(Some(&delayed), delayed.ts_event.as_millis());
                    assert!(!gates.valuation_overflow());
                    assert!(!risk.reconcile_blocking());
                    assert!(ctx.recovery_status().last_error.is_none());
                    assert_eq!(risk.status().current_equity, Some(100.into()));
                    assert_eq!(gates.acquire_order_guard(true).is_ok(), n == 65);
                    assert_eq!(risk.is_paused(), n == 250);
                    assert_eq!(
                        ctx.node.risk_engine.borrow().trading_state(),
                        if n == 65 {
                            TradingState::Active
                        } else {
                            TradingState::Reducing
                        },
                    );
                    if n == 65 {
                        risk.admit(&[order(false)]).unwrap();
                        risk.release(&order(false).client_order_id);
                    }
                }
                until(|| {
                    std::fs::read_to_string(&path)
                        .unwrap_or_default()
                        .matches("valuation_overflow")
                        .count()
                        == 2
                })
                .await;
                Ok(())
            })
            .await
            .unwrap();
        });
    }

    #[test]
    fn startup_retry_drains_new_dirty_sequence_before_recovery_opens() {
        run(Case::StartupRetry);
    }

    #[test]
    fn daily_loss_survives_63_queued_reports() {
        run(Case::Queue(63));
    }

    #[test]
    fn drawdown_survives_64_queued_reports() {
        run(Case::Queue(64));
    }

    #[test]
    fn overflow_blocks_openings_until_full_recovery_and_rearms() {
        run(Case::Queue(65));
    }

    #[test]
    fn overflow_allows_a_reduce_only_sell_through_the_live_order_path() {
        run(Case::Queue(250));
    }

    #[test]
    fn latest_loss_blocks_stale_recovery_before_the_callback_runs() {
        run(Case::LateLoss(1));
    }

    #[test]
    fn latest_loss_after_250_reports_blocks_stale_recovery() {
        run(Case::LateLoss(250));
    }

    #[test]
    fn same_equity_position_change_between_check_and_publish_stays_blocked() {
        run(Case::LatePosition);
    }

    #[test]
    fn matching_reports_during_collection_allow_recovery() {
        run(Case::Matching);
    }

    #[test]
    fn two_incidents_before_observer_are_both_audited() {
        run(Case::DeferredAlerts { if_needed: false });
    }

    #[test]
    fn two_incidents_before_observer_are_both_audited_if_needed() {
        run(Case::DeferredAlerts { if_needed: true });
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Gap {
        OvernightOverflow,
        Overflow,
        Revoked,
        Disconnected,
    }

    #[derive(Clone, Copy, PartialEq)]
    enum FillTiming {
        BeforeRevocation,
        BeforeObserver,
        AlreadyBlocked,
    }

    fn pending_fill(
        ctx: &LiveNodeContext,
        ts: nautilus_core::UnixNanos,
        fee: u32,
    ) -> OrderEventAny {
        pending_leg(ctx, ts, fee, OrderSide::Buy, 45_000.)
    }

    fn pending_leg(
        ctx: &LiveNodeContext,
        ts: nautilus_core::UnixNanos,
        fee: u32,
        side: OrderSide,
        price: f64,
    ) -> OrderEventAny {
        pending_trade(ctx, ts, fee, side, price, false)
    }

    fn pending_trade(
        ctx: &LiveNodeContext,
        ts: nautilus_core::UnixNanos,
        fee: u32,
        side: OrderSide,
        price: f64,
        second: bool,
    ) -> OrderEventAny {
        let sid = StrategyId::from(if second { "SECOND-2" } else { "BUYER-1" });
        pending_trade_for(ctx, ts, fee, side, price, second, sid)
    }

    fn pending_trade_for(
        ctx: &LiveNodeContext,
        ts: nautilus_core::UnixNanos,
        fee: u32,
        side: OrderSide,
        price: f64,
        second: bool,
        sid: StrategyId,
    ) -> OrderEventAny {
        use nautilus_model::{
            enums::{LiquiditySide, OmsType, OrderType},
            events::OrderFilled,
            identifiers::{TradeId, VenueOrderId},
            types::Currency,
        };
        let mut leg = order(false);
        let id = leg.instrument_id;
        let inst = ctx.node.cache.borrow().instrument(&id).unwrap().clone();
        let qty = Quantity::new(0.001, inst.size_precision());
        leg.strategy_id = Some(sid);
        leg.price = Price::new(price, inst.price_precision());
        leg.side = side;
        let (venue, trade) = if second && side == OrderSide::Sell {
            leg.client_order_id = ClientOrderId::from("BURST-004");
            ("705", "SELL-705")
        } else if second {
            leg.client_order_id = ClientOrderId::from("BURST-003");
            ("704", "BUY-704")
        } else if side == OrderSide::Sell {
            leg.client_order_id = ClientOrderId::from("BURST-002");
            ("703", "SELL-703")
        } else {
            ("702", "BUY-702")
        };
        ctx.risk_gate().admit(std::slice::from_ref(&leg)).unwrap();
        ctx.node
            .exec_engine
            .borrow_mut()
            .register_oms_type(sid, OmsType::Netting);
        submit_pending_limit(ctx, &inst, sid, leg.client_order_id, qty, leg.price, side);
        OrderEventAny::Filled(OrderFilled::new(
            ctx.trader_id,
            sid,
            id,
            leg.client_order_id,
            VenueOrderId::from(venue),
            ctx.account_id,
            TradeId::from(trade),
            side,
            OrderType::Limit,
            qty,
            leg.price,
            Currency::USDC(),
            LiquiditySide::Maker,
            nautilus_core::UUID4::new(),
            ts,
            ts,
            false,
            None,
            Some(Money::new(f64::from(fee), Currency::USDC())),
            None,
        ))
    }

    fn check_openings(ctx: &LiveNodeContext, rejection: Option<&str>) {
        let mut other = order(false);
        other.client_order_id = ClientOrderId::from("FOLLOW-1");
        other.strategy_id = Some(StrategyId::from("OTHER-2"));
        let risk = ctx.risk_gate();
        let result = risk.admit(std::slice::from_ref(&other));
        risk.release(&other.client_order_id);
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        assert_eq!(
            handle.gates.acquire_order_guard(true).is_err(),
            rejection.is_some()
        );
        assert_eq!(result.err().map(|e| e.code).as_deref(), rejection);
    }

    // Only the risk timestamp is synthetic. Verify and commit the real
    // loopback account image while the LocalSet is still holding callbacks.
    fn commit_after_midnight(ctx: &LiveNodeContext, at: u64, price: &str) {
        publish_image(ctx, at, price, false);
        ctx.risk_gate().set_reconcile_blocking(false);
    }

    fn publish_image(ctx: &LiveNodeContext, at: u64, price: &str, revoke: bool) {
        publish_with_buffer(ctx, at, price, revoke, None);
    }

    fn publish_with_buffer(
        ctx: &LiveNodeContext,
        at: u64,
        price: &str,
        revoke: bool,
        liquidation: Option<i64>,
    ) {
        use nautilus_model::{data::MarkPriceUpdate, identifiers::ClientId};
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let gates = &handle.gates;
        let generation = gates.connection.state().generation;
        let revision = gates.private_revision();
        let id = order(false).instrument_id;
        let image = finish(handle.reconnect_snapshot(ClientId::from(id.venue.as_str()))).unwrap();
        let read = image.verification(generation, revision, image.account.ts_event);
        let mut cache = ctx.node.cache.borrow_mut();
        handle.check_reconnect_cache(&cache, &image.mass).unwrap();
        gates.check_reconciled_account(&read, &cache).unwrap();
        let time = nautilus_core::UnixNanos::from(at);
        let mark = MarkPriceUpdate::new(id, Price::from(price), time, time);
        if liquidation.is_some() {
            cache.add_mark_price(mark).unwrap();
        }
        let risk = ctx.risk_gate();
        let receipt = gates.commit_reconciled_account(&read, &cache, |_, _| {
            risk.sync_verified_account(
                &cache,
                &id.venue,
                &ctx.account_id,
                time.as_millis(),
                image.equity,
                &[mark],
            )?;
            if let Some(px) = liquidation {
                risk.set_liquidation_prices(std::collections::HashMap::from([(id, px.into())]));
            }
            if revoke {
                gates.mark_disconnected();
            }
            Ok(())
        });
        if !revoke {
            receipt.unwrap();
            assert!(gates.opening.account_snapshot_current());
        } else {
            assert!(receipt.unwrap_err().contains("Execution changed"));
            assert!(!gates.opening.account_snapshot_current());
        }
    }

    #[test]
    fn delayed_lot_requires_review_before_opening_either_gate() {
        run_reset_cases(|ctx, exchange, many_marks, adverse| {
            const MS: u64 = 1_000_000;
            const DAY: u64 = 86_400_000 * MS;
            let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
            let risk = ctx.risk_gate();
            let id = order(false).instrument_id;
            risk.on_mark(id, 50_000.into(), t - 60 * MS);
            let add = pending_leg(ctx, (t - MS).into(), 0, OrderSide::Buy, 50_000.);
            let sale = pending_leg(ctx, (t + 300 * MS).into(), 0, OrderSide::Sell, 58_000.);
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let gates = &handle.gates;
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, t, "50000");
            risk.reset_drawdown_watermarks().unwrap();
            risk.configure(
                RiskLimitUpdate {
                    max_drawdown_pct: Some(10.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            if many_marks {
                for i in 1..=260 {
                    risk.on_mark(id, (50_000 + (i % 2) * 100).into(), t + i * MS);
                }
            }
            let dip = if adverse { 59000 } else { 60000 };
            for (i, p) in [66000, dip, 66000].into_iter().enumerate() {
                risk.on_mark(id, p.into(), t + (270 + i as u64) * MS);
            }
            risk.set_reconcile_blocking(true);
            for event in [&sale, &add] {
                ctx.node.exec_engine.borrow_mut().process(event);
            }
            assert!(gates.acquire_order_guard(true).is_err());
            exchange.http_equity.store(124, Ordering::SeqCst);
            for step in [301, 302] {
                let at = t + step * MS;
                publish_image(ctx, at, "66000", false);
                risk.confirm_reset_publication(at / MS, at / MS);
                risk.set_reconcile_blocking(false);
                risk.sync_to_risk_engine(&ctx.node.risk_engine);
                let st = risk.status();
                assert!(!st.recovering);
                assert_eq!(st.current_equity, Some(124.into()));
                assert_eq!(st.peak_equity, Some(124.into()));
                check_openings(ctx, Some("risk_breach_halted"));
                assert!(gates.acquire_order_guard(false).is_ok());
                assert!(st.halt_reason.unwrap().contains("manual reset"));
                risk.set_reconcile_blocking(true);
            }
            risk.set_reconcile_blocking(false);
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
            risk.on_mark(id, 50_000.into(), t + 303 * MS);
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(gates.acquire_order_guard(false).is_ok());
        });
    }

    #[test]
    fn covered_pair_never_latches_a_hypothetical_overnight_loss() {
        run_reset_cases(|ctx, exchange, wrap, adverse| {
            const MS: u64 = 1_000_000;
            const DAY: u64 = 86_400_000 * MS;
            let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
            let risk = ctx.risk_gate();
            risk.on_mark(order(false).instrument_id, 50_000.into(), t - 60 * MS);
            let buy = pending_trade(ctx, (t - 40 * MS).into(), 2, OrderSide::Buy, 48_000., false);
            let sell = pending_trade(
                ctx,
                (t - 39 * MS).into(),
                2,
                OrderSide::Sell,
                52_000.,
                false,
            );
            let px = if adverse { 48_500. } else { 49_000. };
            let exit = pending_trade(ctx, (t + MS).into(), 0, OrderSide::Sell, px, true);
            let reopen = pending_trade(
                ctx,
                (t + 2 * MS).into(),
                0,
                OrderSide::Buy,
                px - 1000.,
                true,
            );
            exchange.http_equity.store(99, Ordering::SeqCst);
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, t, "49000");
            risk.reset_drawdown_watermarks().unwrap();
            risk.configure(
                RiskLimitUpdate {
                    max_drawdown_pct: Some(1.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            risk.set_reconcile_blocking(true);
            let last = if wrap {
                [&reopen, &sell]
            } else {
                [&sell, &reopen]
            };
            for event in [&buy, &exit, last[0], last[1]] {
                ctx.node.exec_engine.borrow_mut().process(event);
                assert!(risk.status().halt_reason.is_none());
                check_openings(ctx, Some("recovery_in_progress"));
                assert!(handle.gates.acquire_order_guard(false).is_ok());
            }
            exchange.http_equity.store(100, Ordering::SeqCst);
            commit_after_midnight(ctx, t + 3 * MS, "49000");
            assert_eq!(risk.status().current_equity, Some(100.into()));
            assert!(!risk.status().recovering);
            assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(handle.gates.acquire_order_guard(false).is_ok());
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
        });
    }

    #[test]
    fn reset_receipt_uses_publication_day_even_when_the_request_predates_midnight() {
        run_reset_cases(verify_reset_receipt);
    }

    #[test]
    fn revoked_marks_never_set_the_cost_of_a_recovery_sale() {
        run_reset_cases(|ctx, exchange, covered, loss| {
            verify_recovery_sale(ctx, exchange, covered, loss, false, false);
        });
    }

    #[test]
    fn recovery_drawdown_is_measured_from_the_committed_peak() {
        run_reset_cases(|ctx, exchange, covered, revoke| {
            verify_recovery_sale(ctx, exchange, covered, revoke, true, false);
        });
    }

    #[test]
    fn yesterday_fees_after_the_rebound_preserve_both_drawdown_gates() {
        run_reset_cases(|ctx, exchange, covered, split| {
            verify_recovery_sale(ctx, exchange, covered, split, true, true);
        });
    }

    #[test]
    fn reconciled_liquidations_use_clearinghouse_time_for_both_opening_gates() {
        run_reset_cases(|ctx, exchange, missing, inside| {
            use std::collections::HashMap;
            let risk = ctx.risk_gate();
            let id = order(false).instrument_id;
            risk.set_price_freshness_budget(None);
            risk.configure(
                RiskLimitUpdate {
                    min_liquidation_buffer_bps: Some(500),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            let time = get_atomic_clock_realtime().get_time_ms() + 60_000;
            let price = (!missing).then_some(if inside { 47_501 } else { 47_499 });
            *exchange.http_liquidation.lock().unwrap() = Some((time, price));
            finish(ctx.reconcile_account_recovery()).unwrap();
            let breached = "liquidation_buffer_breached";
            let verified = if missing {
                Some("liquidation_price_unavailable")
            } else {
                inside.then_some(breached)
            };
            check_openings(ctx, verified);
            // Request < first private state < verified HTTP state < second private state.
            let incoming = if inside { 47_499 } else { 47_501 };
            for (ms, expected) in [
                (time - 1, verified),
                (time + 1, (!inside).then_some(breached)),
            ] {
                risk.update_liquidation_snapshot(
                    HashMap::from([(id, incoming.into())]),
                    HashMap::from([(id, 50_000.into())]),
                    ms * 1_000_000,
                );
                risk.sync_to_risk_engine(&ctx.node.risk_engine);
                check_openings(ctx, expected);
                let exit = order(true);
                risk.admit(std::slice::from_ref(&exit)).unwrap();
                risk.release(&exit.client_order_id);
            }
        });
    }

    #[test]
    fn verified_liquidations_and_later_private_updates_drive_both_opening_gates() {
        run_reset_cases(|ctx, exchange, covered, inside| {
            use std::collections::HashMap;
            const MS: u64 = 1_000_000;
            const DAY: u64 = 86_400_000 * MS;
            let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
            let risk = ctx.risk_gate();
            let id = order(false).instrument_id;
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            let lease = handle.gates.acquire_order_guard(true).unwrap();
            risk.on_mark(id, 50_000.into(), t - 60 * MS);
            let buy = pending_trade(ctx, (t - 40 * MS).into(), 1, OrderSide::Buy, 40_000., false);
            let sell = pending_trade(
                ctx,
                (t - 39 * MS).into(),
                1,
                OrderSide::Sell,
                41_000.,
                false,
            );
            exchange
                .http_equity
                .store(if covered { 99 } else { 100 }, Ordering::SeqCst);
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, t, "50000");
            risk.reset_drawdown_watermarks().unwrap();
            ctx.node.exec_engine.borrow_mut().process(&buy);
            ctx.node.exec_engine.borrow_mut().process(&sell);
            risk.set_reconcile_blocking(true);
            risk.set_price_freshness_budget(None);
            risk.configure(
                RiskLimitUpdate {
                    min_liquidation_buffer_bps: Some(500),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            exchange.http_equity.store(99, Ordering::SeqCst);
            let at = t + 4 * MS;
            let (confirmed, incoming) = if inside {
                (49_500, 40_000)
            } else {
                (40_000, 49_500)
            };
            publish_with_buffer(ctx, at, "50000", false, Some(confirmed));
            risk.confirm_reset_publication(at / MS, at / MS);
            risk.set_reconcile_blocking(false);
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            for (ns, blocked) in [(t + 2 * MS, inside), (t + 6 * MS, !inside)] {
                risk.update_liquidation_snapshot(
                    HashMap::from([(id, incoming.into())]),
                    HashMap::from([(id, 50_000.into())]),
                    ns,
                );
                risk.sync_to_risk_engine(&ctx.node.risk_engine);
                check_openings(ctx, blocked.then_some("liquidation_buffer_breached"));
                assert!(handle.gates.acquire_order_guard(false).is_ok());
                assert!(lease.check().is_err());
            }
        });
    }

    #[test]
    fn a_fee_already_in_yesterdays_balance_is_not_a_second_loss() {
        run_reset_cases(|ctx, exchange, paid, wrong| {
            const MS: u64 = 1_000_000;
            const DAY: u64 = 86_400_000 * MS;
            let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
            let risk = ctx.risk_gate();
            risk.on_mark(order(false).instrument_id, 50_000.into(), t - 60 * MS);
            let buy = pending_trade(ctx, (t - 40 * MS).into(), 2, OrderSide::Buy, 48_000., false);
            let sell = pending_trade(
                ctx,
                (t - 39 * MS).into(),
                2,
                OrderSide::Sell,
                51_000.,
                false,
            );
            let publish = |time, amount| {
                exchange.http_equity.store(amount, Ordering::SeqCst);
                risk.set_reconcile_blocking(true);
                commit_after_midnight(ctx, time, "50000");
                risk.sync_to_risk_engine(&ctx.node.risk_engine);
            };
            publish(t - 10 * MS, if paid { 99 } else { 100 });
            publish(t, 99);
            risk.reset_drawdown_watermarks().unwrap();
            check_openings(ctx, None);
            risk.set_reconcile_blocking(true);
            for leg in [&buy, &sell] {
                ctx.node.exec_engine.borrow_mut().process(leg);
            }
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            for n in 1..=3 {
                let conflict = wrong && n == 1;
                publish(t + n * MS, if conflict { 98 } else { 99 });
                let st = risk.status();
                assert_eq!(
                    st.current_equity,
                    Some(if conflict { 98.into() } else { 99.into() })
                );
                assert!(!st.recovering && st.paused);
                assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
                check_openings(ctx, Some("risk_breach_halted"));
                assert!(handle.gates.acquire_order_guard(false).is_ok());
            }
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
        });
    }

    #[test]
    fn a_late_native_lot_behind_yesterdays_sample_still_requires_review() {
        run_reset_cases(|ctx, exchange, buy_first, older| {
            const MS: u64 = 1_000_000;
            const DAY: u64 = 86_400_000 * MS;
            let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
            let risk = ctx.risk_gate();
            let id = order(false).instrument_id;
            risk.on_mark(id, 50_000.into(), t - 60 * MS);
            let add = pending_trade(ctx, (t - 40 * MS).into(), 0, OrderSide::Buy, 50_000., false);
            let sale = pending_trade(ctx, (t + MS).into(), 0, OrderSide::Sell, 51_000., false);
            let handle = ctx
                .venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap();
            for at in [t - if older { 50 } else { 10 } * MS, t] {
                risk.set_reconcile_blocking(true);
                commit_after_midnight(ctx, at, "50000");
            }
            risk.reset_drawdown_watermarks().unwrap();
            risk.configure(
                RiskLimitUpdate {
                    max_drawdown_pct: Some(10.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            if buy_first {
                risk.set_reconcile_blocking(true);
            }
            let legs = if buy_first {
                [&add, &sale]
            } else {
                [&sale, &add]
            };
            ctx.node.exec_engine.borrow_mut().process(legs[0]);
            risk.set_reconcile_blocking(true);
            ctx.node.exec_engine.borrow_mut().process(legs[1]);
            assert!(risk.status().halt_reason.is_none());
            check_openings(ctx, Some("recovery_in_progress"));
            assert!(handle.gates.acquire_order_guard(false).is_ok());
            exchange.http_equity.store(101, Ordering::SeqCst);
            for i in [5, 6] {
                risk.set_reconcile_blocking(true);
                commit_after_midnight(ctx, t + i * MS, "50000");
                let st = risk.status();
                assert_eq!(st.current_equity, Some(101.into()));
                assert!(!st.recovering && st.halt_reason.unwrap().contains("manual reset"));
                check_openings(ctx, Some("risk_breach_halted"));
                assert!(handle.gates.acquire_order_guard(false).is_ok());
            }
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
            risk.on_mark(id, 38_000.into(), t + 7 * MS);
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(handle.gates.acquire_order_guard(false).is_ok());
        });
    }

    fn run_reset_cases(check: fn(&LiveNodeContext, &Exchange, bool, bool)) {
        run_position_cases(false, check);
    }

    fn run_position_cases(start_flat: bool, check: fn(&LiveNodeContext, &Exchange, bool, bool)) {
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        LocalSet::new().block_on(&rt, async {
            for (first, second) in [(false, false), (false, true), (true, false), (true, true)] {
                let dir = tempfile::tempdir().unwrap();
                let exchange = Arc::new(Exchange {
                    start_flat,
                    ..Exchange::default()
                });
                exchange.http_equity.store(100, Ordering::SeqCst);
                let (host, _feed) = fixture(
                    AuditLog::open(dir.path().join("audit.jsonl")).unwrap(),
                    Case::Matching,
                    exchange.clone(),
                )
                .await;
                host.run_hosted(move |ctx| async move {
                    ctx.wait_until_running(WAIT).await?;
                    until(|| ctx.require_current_account().is_ok()).await;
                    check(&ctx, &exchange, first, second);
                    Ok(())
                })
                .await
                .unwrap();
            }
        });
    }

    #[test]
    fn reported_strategy_fees_survive_an_account_only_resume() {
        for fee in [4, 6, 7] {
            match fee {
                4 => run_reset_cases(check_strategy_receipt::<4>),
                6 => run_reset_cases(check_strategy_receipt::<6>),
                _ => run_reset_cases(check_strategy_receipt::<7>),
            }
        }
    }

    fn post_execution(ctx: &LiveNodeContext, leg: &OrderEventAny, reported: bool, copies: usize) {
        use nautilus_model::reports::FillReport;
        let OrderEventAny::Filled(f) = leg else {
            unreachable!()
        };
        if reported {
            let r = FillReport::new(
                f.account_id,
                f.instrument_id,
                f.venue_order_id,
                f.trade_id,
                f.order_side,
                f.last_qty,
                f.last_px,
                f.commission.unwrap(),
                f.liquidity_side,
                Some(f.client_order_id),
                None,
                f.ts_event,
                f.ts_init,
                None,
            );
            for _ in 0..copies {
                ctx.node.exec_engine.borrow_mut().reconcile_fill_report(&r);
            }
        } else {
            ctx.node.exec_engine.borrow_mut().process(leg);
        }
    }

    #[test]
    fn a_connected_fee_at_the_strategy_limit_is_not_cleared_by_a_duplicate() {
        run_position_cases(true, |ctx, _, reported, repeat| {
            let risk = ctx.risk_gate();
            let ts = get_atomic_clock_realtime().get_time_ns();
            let event = pending_trade(ctx, ts, 10, OrderSide::Buy, 50_000., false);
            risk.configure(
                RiskLimitUpdate {
                    strategy: Some("BUYER-1".into()),
                    max_daily_loss: Some(10.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            post_execution(ctx, &event, reported, if repeat { 2 } else { 1 });
            risk.on_mark(order(false).instrument_id, 50_000.into(), ts.as_u64() + 1);
            let st = risk.status();
            let buyer = &st.per_strategy["BUYER-1"];
            assert!(!st.recovering && !st.paused && buyer.paused);
            assert_eq!(buyer.daily_pnl, -Decimal::TEN);
            assert!(risk.set_strategy_paused("BUYER-1", false).is_err());
        });
    }

    #[test]
    fn a_reopened_native_position_preserves_the_closed_cycles_realized_result() {
        run_position_cases(true, |ctx, _, reported, repeat| {
            let risk = ctx.risk_gate();
            let before = risk.status().current_equity.unwrap();
            let ts = get_atomic_clock_realtime().get_time_ns();
            let sid = StrategyId::from("BUYER-1");
            let legs = [
                pending_trade(ctx, ts, 1, OrderSide::Buy, 48_000., false),
                pending_trade(ctx, ts, 3, OrderSide::Sell, 51_000., false),
                pending_trade_for(ctx, ts, 0, OrderSide::Buy, 48_000., true, sid),
            ];
            risk.configure(
                RiskLimitUpdate {
                    strategy: Some("BUYER-1".into()),
                    max_daily_loss: Some(10.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            for (i, leg) in legs.iter().enumerate() {
                post_execution(ctx, leg, reported, if repeat { 2 } else { 1 });
                if i == 1 {
                    let st = risk.status();
                    assert_eq!(st.current_equity, Some(before - Decimal::ONE));
                    assert_eq!(st.per_strategy["BUYER-1"].daily_pnl, -Decimal::ONE);
                }
            }
            let id = order(false).instrument_id;
            risk.on_mark(id, 50_000.into(), ts.as_u64() + 1);
            let st = risk.status();
            assert!(!st.recovering);
            assert_eq!(st.current_equity, Some(before + Decimal::ONE));
            assert_eq!(st.per_strategy["BUYER-1"].daily_pnl, Decimal::ONE);
        });
    }

    #[test]
    fn a_connected_native_report_applies_the_opening_mark_and_fee_once() {
        run_position_cases(true, |ctx, _, reported, repeat| {
            let risk = ctx.risk_gate();
            let gate = risk.status();
            let id = order(false).instrument_id;
            let event = pending_trade(
                ctx,
                get_atomic_clock_realtime().get_time_ns(),
                1,
                OrderSide::Buy,
                50_000.,
                false,
            );
            risk.configure(
                RiskLimitUpdate {
                    strategy: Some("BUYER-1".into()),
                    max_daily_loss: Some(10.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            let top = ctx.current_top(id).filter(|q| ctx.fresh_for_valuation(q));
            let entry = Decimal::from(50_000);
            let mark = top.map_or(entry, |q| {
                (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
            });
            let pnl = (mark - entry) / Decimal::from(1000) - Decimal::ONE;
            assert!(ctx.require_current_account().is_ok());
            post_execution(ctx, &event, reported, if repeat { 2 } else { 1 });
            let after = risk.status();
            assert!(!after.recovering);
            assert_eq!(
                after.current_equity,
                Some(gate.current_equity.unwrap() + pnl)
            );
            assert_eq!(after.per_strategy["BUYER-1"].daily_pnl, pnl);
        });
    }

    #[test]
    fn verified_reports_trip_both_circuits_before_the_rebound() {
        run_position_cases(true, check_intraday_reports::<6, 1, false>);
        run_position_cases(true, check_intraday_reports::<7, 1, false>);
        run_position_cases(true, check_intraday_reports::<6, 2, false>);
        run_position_cases(true, check_intraday_reports::<7, 2, false>);
    }

    #[test]
    fn mixed_live_and_reported_legs_cross_the_same_limits() {
        run_position_cases(true, check_intraday_reports::<6, 2, true>);
        run_position_cases(true, check_intraday_reports::<7, 2, true>);
    }

    fn check_intraday_reports<const F: u32, const COPIES: usize, const MIXED: bool>(
        ctx: &LiveNodeContext,
        exchange: &Exchange,
        reset: bool,
        report_rebound: bool,
    ) {
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
        let risk = ctx.risk_gate();
        let sid = StrategyId::from("BUYER-1");
        risk.on_mark(order(false).instrument_id, 50_000.into(), t - 60 * MS);
        let legs = [
            pending_trade(ctx, (t + MS).into(), F, OrderSide::Buy, 48_000., false),
            pending_trade(ctx, (t + 2 * MS).into(), F, OrderSide::Sell, 51_000., false),
            pending_trade_for(
                ctx,
                (t + 3 * MS).into(),
                0,
                OrderSide::Buy,
                48_000.,
                true,
                sid,
            ),
            pending_trade_for(
                ctx,
                (t + 4 * MS).into(),
                0,
                OrderSide::Sell,
                51_000.,
                true,
                sid,
            ),
        ];
        exchange.http_equity.store(99, Ordering::SeqCst);
        for at in [t - 10 * MS, t] {
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, at, "50000");
        }
        if reset {
            risk.reset_drawdown_watermarks().unwrap();
        }
        for strategy in [None, Some("BUYER-1".to_owned())] {
            risk.configure(
                RiskLimitUpdate {
                    strategy,
                    max_daily_loss: Some(10.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        }
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        risk.set_reconcile_blocking(true);
        let fee = i64::from(F);
        let low = 3 - 2 * fee;
        let end = low + 3;
        for (i, leg) in legs.iter().enumerate() {
            let reported = if MIXED {
                (i % 2 == 0) == report_rebound
            } else {
                i < 2 || report_rebound
            };
            post_execution(ctx, leg, reported, COPIES);
            let st = risk.status();
            let hit = i > 0 && low <= -10;
            assert!(st.recovering);
            assert_eq!(st.paused, hit);
            assert_eq!(
                st.per_strategy["BUYER-1"].daily_pnl,
                [-fee, low, low, end][i].into()
            );
            assert_eq!(st.per_strategy["BUYER-1"].paused, hit);
            check_openings(
                ctx,
                Some(if hit {
                    "risk_breach_halted"
                } else {
                    "recovery_in_progress"
                }),
            );
            assert!(handle.gates.acquire_order_guard(false).is_ok());
        }
        exchange
            .http_equity
            .store((99 + end) as u32, Ordering::SeqCst);
        for ms in [5, 6] {
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, t + ms * MS, "50000");
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
            let st = risk.status();
            assert!(!st.recovering);
            assert_eq!(st.current_equity, Some((99 + end).into()));
            assert_eq!(st.per_strategy["BUYER-1"].daily_pnl, end.into());
            assert_eq!(st.per_strategy["BUYER-1"].paused, low <= -10);
            check_openings(ctx, (low <= -10).then_some("risk_breach_halted"));
            assert!(handle.gates.acquire_order_guard(false).is_ok());
        }
        if low <= -10 {
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
        }
        check_openings(ctx, None);
        let mut q = order(false);
        q.strategy_id = Some(sid);
        q.client_order_id = ClientOrderId::from("AFTER-RECOVERY");
        let err = risk.admit(std::slice::from_ref(&q)).err().map(|e| e.code);
        risk.release(&q.client_order_id);
        assert_eq!(err.as_deref(), (low <= -10).then_some("strategy_halted"));
    }

    fn check_strategy_receipt<const F: u32>(
        ctx: &LiveNodeContext,
        exchange: &Exchange,
        old_report: bool,
        new_report: bool,
    ) {
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
        let risk = ctx.risk_gate();
        let sid = StrategyId::from("BUYER-1");
        risk.on_mark(order(false).instrument_id, 50_000.into(), t - 60 * MS);
        let legs = [
            pending_trade(ctx, (t - 40 * MS).into(), 2, OrderSide::Buy, 48_000., false),
            pending_trade(
                ctx,
                (t - 39 * MS).into(),
                2,
                OrderSide::Sell,
                51_000.,
                false,
            ),
            pending_trade_for(ctx, (t + MS).into(), F, OrderSide::Buy, 48_000., true, sid),
            pending_trade_for(
                ctx,
                (t + 2 * MS).into(),
                F,
                OrderSide::Sell,
                51_000.,
                true,
                sid,
            ),
        ];
        exchange.http_equity.store(99, Ordering::SeqCst);
        for at in [t - 10 * MS, t] {
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, at, "50000");
        }
        risk.reset_drawdown_watermarks().unwrap();
        risk.configure(
            RiskLimitUpdate {
                strategy: Some("BUYER-1".into()),
                max_daily_loss: Some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        risk.set_reconcile_blocking(true);
        let expected = 3 - 2 * i64::from(F);
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        for (i, leg) in legs.iter().enumerate() {
            post_execution(ctx, leg, if i < 2 { old_report } else { new_report }, 2);
            check_openings(ctx, Some("recovery_in_progress"));
            assert!(handle.gates.acquire_order_guard(false).is_ok());
            let state = &risk.status().per_strategy["BUYER-1"];
            assert_eq!(
                state.daily_pnl,
                match i {
                    0 | 1 => 0,
                    2 => -i64::from(F),
                    _ => expected,
                }
                .into()
            );
            assert_eq!(state.paused, i == 3 && expected <= -10);
        }
        exchange
            .http_equity
            .store((99 + expected) as _, Ordering::SeqCst);
        for ms in [4, 5] {
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, t + ms * MS, "50000");
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
            let st = risk.status();
            assert!(!st.recovering);
            assert_eq!(st.current_equity, Some((99 + expected).into()));
            assert_eq!(st.per_strategy["BUYER-1"].daily_pnl, expected.into());
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(handle.gates.acquire_order_guard(false).is_ok());
        }
        risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
        check_openings(ctx, None);
        // The fixture also has external BTC. Use another market so that
        // unassigned BTC cannot mask an independent strategy circuit.
        let mut trade = order(false);
        trade.strategy_id = Some(sid);
        trade.instrument_id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        trade.client_order_id = ClientOrderId::from("FOLLOW-2");
        let reason = risk
            .admit(std::slice::from_ref(&trade))
            .err()
            .map(|e| e.code);
        assert_eq!(reason.as_deref(), Some("strategy_halted"));
        if expected <= -10 {
            assert!(risk.set_strategy_paused("BUYER-1", false).is_err());
        } else {
            assert!(
                risk.status().per_strategy["BUYER-1"]
                    .halt_reason
                    .as_ref()
                    .unwrap()
                    .contains("manual reset")
            );
            risk.set_strategy_paused("BUYER-1", false).unwrap();
            risk.admit(std::slice::from_ref(&trade)).unwrap();
            risk.release(&trade.client_order_id);
        }
    }

    #[test]
    fn native_fill_reports_require_the_same_reset_receipt_as_streamed_trades() {
        use nautilus_model::reports::FillReport;
        run_reset_cases(|ctx, exchange, report, blocked| {
            const MS: u64 = 1_000_000;
            const DAY: u64 = 86_400_000 * MS;
            let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
            let risk = ctx.risk_gate();
            let id = order(false).instrument_id;
            risk.on_mark(id, 50_000.into(), t - 60 * MS);
            let legs = [
                pending_trade(ctx, (t - 40 * MS).into(), 2, OrderSide::Buy, 48_000., false),
                pending_trade(
                    ctx,
                    (t - 39 * MS).into(),
                    2,
                    OrderSide::Sell,
                    51_000.,
                    false,
                ),
            ];
            exchange.http_equity.store(99, Ordering::SeqCst);
            for stamp in [t - 10 * MS, t] {
                risk.set_reconcile_blocking(true);
                commit_after_midnight(ctx, stamp, "50000");
            }
            risk.reset_drawdown_watermarks().unwrap();
            check_openings(ctx, None);
            if blocked {
                risk.set_reconcile_blocking(true);
            }
            for leg in &legs {
                let OrderEventAny::Filled(f) = leg else {
                    unreachable!()
                };
                if report {
                    let fill = FillReport::new(
                        f.account_id,
                        f.instrument_id,
                        f.venue_order_id,
                        f.trade_id,
                        f.order_side,
                        f.last_qty,
                        f.last_px,
                        f.commission.unwrap(),
                        f.liquidity_side,
                        Some(f.client_order_id),
                        None,
                        f.ts_event,
                        f.ts_init,
                        None,
                    );
                    ctx.node
                        .exec_engine
                        .borrow_mut()
                        .reconcile_fill_report(&fill);
                } else {
                    ctx.node.exec_engine.borrow_mut().process(leg);
                }
                assert!(ctx.node.cache.borrow().order(&f.client_order_id).unwrap().events().into_iter()
                    .any(|event|matches!(event,OrderEventAny::Filled(e) if e.trade_id==f.trade_id
                        && e.commission==f.commission && e.reconciliation==report)));
                check_openings(ctx, Some("recovery_in_progress"));
            }
            for ms in [1, 2] {
                risk.set_reconcile_blocking(true);
                commit_after_midnight(ctx, t + ms * MS, "50000");
                risk.sync_to_risk_engine(&ctx.node.risk_engine);
                assert!(!risk.status().recovering);
                assert_eq!(risk.status().current_equity, Some(99.into()));
                check_openings(ctx, Some("risk_breach_halted"));
            }
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
        });
    }

    fn verify_recovery_sale(
        ctx: &LiveNodeContext,
        exchange: &Exchange,
        covered: bool,
        adverse: bool,
        drawdown: bool,
        late: bool,
    ) {
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
        let risk = ctx.risk_gate();
        risk.configure(
            RiskLimitUpdate {
                max_daily_loss: (!drawdown).then_some(10.into()),
                max_drawdown_pct: drawdown.then_some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        risk.on_mark(order(false).instrument_id, 50_000.into(), t - 60 * MS);
        let loss = if drawdown { !covered } else { adverse };
        let sell = if drawdown {
            41_000.
        } else if loss {
            40_000.
        } else {
            51_000.
        };
        let old_buy = pending_trade(
            ctx,
            (t - 40 * MS).into(),
            1,
            OrderSide::Buy,
            sell - 1000.,
            false,
        );
        let old_sell = pending_trade(ctx, (t - 39 * MS).into(), 1, OrderSide::Sell, sell, false);
        let close = pending_trade(ctx, (t + 3 * MS).into(), 0, OrderSide::Sell, sell, true);
        let reopen = pending_trade(
            ctx,
            (t + 4 * MS).into(),
            0,
            OrderSide::Buy,
            sell - if drawdown { 2000. } else { 1000. },
            true,
        );
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let gates = &handle.gates;
        let lease = gates.acquire_order_guard(true).unwrap();
        let initial = if covered { 99 } else { 100 };
        exchange.http_equity.store(initial, Ordering::SeqCst);
        risk.set_reconcile_blocking(true);
        commit_after_midnight(ctx, t, "50000");
        risk.reset_drawdown_watermarks().unwrap();
        if !late {
            for leg in [&old_buy, &old_sell] {
                ctx.node.exec_engine.borrow_mut().process(leg);
            }
        }
        let (balance, mark) = if loss { (90, "41000") } else { (110, "61000") };
        risk.set_reconcile_blocking(true);
        if !late && (!drawdown || adverse) {
            exchange.http_equity.store(balance, Ordering::SeqCst);
            publish_image(ctx, t + MS, mark, true);
            risk.set_reconcile_blocking(true);
            gates.mark_connected();
            gates.mark_recovery_ready();
        }
        assert_eq!(risk.status().current_equity, Some(initial.into()));
        if late && adverse {
            ctx.node.exec_engine.borrow_mut().process(&old_buy);
        }
        ctx.node.exec_engine.borrow_mut().process(&close);
        if !late || !loss {
            assert_eq!(risk.status().halt_reason.is_some(), loss && !drawdown);
        }
        ctx.node.exec_engine.borrow_mut().process(&reopen);
        if late {
            if !adverse {
                ctx.node.exec_engine.borrow_mut().process(&old_buy);
            }
            ctx.node.exec_engine.borrow_mut().process(&old_sell);
        }
        let end = if drawdown { 101 } else { 100 };
        exchange.http_equity.store(end, Ordering::SeqCst);
        for at in [t + 5 * MS, t + 6 * MS] {
            risk.set_reconcile_blocking(true);
            publish_image(ctx, at, "50000", false);
            risk.confirm_reset_publication(at / MS, at / MS);
            risk.set_reconcile_blocking(false);
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
            let status = risk.status();
            assert_eq!(status.day_start_equity, Some(initial.into()));
            assert_eq!(status.current_equity, Some(end.into()));
            assert_eq!(status.peak_equity, Some(end.into()));
            assert!(!status.recovering);
            assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(gates.acquire_order_guard(false).is_ok());
        }
        risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
        check_openings(ctx, None);
        assert!(lease.check().is_err());
        assert_eq!(exchange.buys.load(Ordering::SeqCst), 0);
    }

    fn verify_reset_receipt(ctx: &LiveNodeContext, exchange: &Exchange, revoke: bool, late: bool) {
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
        let d2 = t + DAY;
        let risk = ctx.risk_gate();
        risk.configure(
            RiskLimitUpdate {
                max_daily_loss: Some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        risk.on_mark(order(false).instrument_id, 50_000.into(), t - 60 * MS);
        let pair = [
            pending_trade(ctx, (t - 40 * MS).into(), 1, OrderSide::Buy, 50_000., false),
            pending_trade(
                ctx,
                (t - 39 * MS).into(),
                1,
                OrderSide::Sell,
                51_000.,
                false,
            ),
        ];
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let gates = &handle.gates;
        let old = gates.acquire_order_guard(true).unwrap();
        risk.set_reconcile_blocking(true);
        commit_after_midnight(ctx, t, "50000");
        risk.reset_drawdown_watermarks().unwrap();
        for leg in &pair {
            ctx.node.exec_engine.borrow_mut().process(leg);
        }
        risk.set_reconcile_blocking(true);
        if revoke {
            for ms in [10, 8] {
                exchange.http_equity.store(99, Ordering::SeqCst);
                publish_image(ctx, d2 - ms * MS, "50000", true);
                risk.set_reconcile_blocking(false);
                check_openings(ctx, Some("recovery_in_progress"));
                assert_eq!(risk.status().current_equity, Some(100.into()));
                gates.mark_connected();
                gates.mark_recovery_ready();
                risk.set_reconcile_blocking(true);
            }
            risk.set_reconcile_blocking(true);
            exchange.http_equity.store(97, Ordering::SeqCst);
            publish_image(ctx, d2 - 6 * MS, "50000", true);
            risk.set_reconcile_blocking(false);
            ctx.venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap()
                .gates
                .mark_connected();
            ctx.venue
                .adapter
                .as_ref()
                .unwrap()
                .execution_handle()
                .unwrap()
                .gates
                .mark_recovery_ready();
            check_openings(ctx, Some("recovery_in_progress"));
            risk.set_reconcile_blocking(true);
        }
        exchange.http_equity.store(99, Ordering::SeqCst);
        let sample = d2 - 2 * MS;
        publish_image(ctx, sample, "50000", false);
        assert_eq!(risk.status().current_equity, Some(100.into()));
        let published = if late { d2 } else { d2 - MS };
        risk.confirm_reset_publication(sample / MS, published / MS);
        assert_eq!(risk.status().current_equity, Some(99.into()));
        // A published account can remain blocked for independent TWAP work.
        assert!(risk.reconcile_blocking());
        risk.set_reconcile_blocking(true);
        commit_after_midnight(ctx, d2 + MS, "50000");
        if !late {
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
        }
        let halt = late.then_some("risk_breach_halted");
        check_openings(ctx, halt);
        assert!(!risk.status().recovering);
        assert_eq!(
            risk.status()
                .halt_reason
                .is_some_and(|m| m.contains("reset cash")),
            late
        );
        assert!(gates.acquire_order_guard(false).is_ok());
        if late {
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
        }
        assert!(old.check().is_err());
        check_openings(ctx, None);
        assert_eq!(exchange.buys.load(Ordering::SeqCst), 0);
    }

    // The account can match the original BTC size before either native
    // execution reaches the subscriber. Its balance already includes both.
    async fn round_trip(
        ctx: LiveNodeContext,
        exchange: Arc<Exchange>,
        feed: broadcast::Sender<(usize, u32)>,
        fee: u32,
        late: bool,
        reset: bool,
    ) -> anyhow::Result<()> {
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
        let risk = ctx.risk_gate();
        risk.configure(
            RiskLimitUpdate {
                max_daily_loss: Some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        risk.on_mark(order(false).instrument_id, 50_000.into(), t - 40 * MS);
        let buy = pending_leg(&ctx, (t - 30 * MS).into(), fee, OrderSide::Buy, 50_000.);
        let sell = pending_leg(&ctx, (t - 10 * MS).into(), fee, OrderSide::Sell, 51_000.);
        let execute = || {
            ctx.node.exec_engine.borrow_mut().process(&buy);
            assert_eq!(risk.reconcile_blocking(), late);
            ctx.node.exec_engine.borrow_mut().process(&sell);
        };
        if !late {
            execute();
        }
        let balance = 101 - 2 * fee;
        exchange.http_equity.store(balance, Ordering::SeqCst);
        feed.send((1, balance)).unwrap();
        until(|| {
            risk.status().current_equity == Some(balance.into())
                && risk.status().day_start_equity
                    == Some(if late { 100.into() } else { balance.into() })
        })
        .await;
        ctx.require_current_account().unwrap();
        if reset {
            risk.reset_drawdown_watermarks().unwrap();
        }
        if late {
            execute();
        }
        for ms in [2, 3] {
            risk.set_reconcile_blocking(true);
            commit_after_midnight(&ctx, t + ms * MS, "50000");
            ctx.require_current_account().unwrap();
            let status = risk.status();
            assert_eq!(status.current_equity, Some(balance.into()));
            assert_eq!(status.day_start_equity, Some(balance.into()));
            assert_eq!(status.paused, late && reset);
            if late && reset {
                check_openings(&ctx, Some("risk_breach_halted"));
            }
        }
        if late && reset {
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(&ctx, None);
        }
        let next = if fee == 1 { 89 } else { 92 };
        feed.send((1, next)).unwrap();
        until(|| risk.status().current_equity == Some(next.into())).await;
        assert_eq!(risk.status().paused, fee == 1);
        check_openings(&ctx, (fee == 1).then_some("risk_breach_halted"));
        assert_eq!(exchange.buys.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[test]
    fn verified_round_trip_cash_survives_late_execution_and_reset() {
        for fee in [0, 1] {
            for (late, reset) in [(false, true), (true, false), (true, true)] {
                run(Case::RoundTrip { fee, late, reset });
            }
        }
    }

    fn verify_cash_gap(ctx: &LiveNodeContext, exchange: &Exchange, today: bool, covered: bool) {
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
        let risk = ctx.risk_gate();
        risk.configure(
            RiskLimitUpdate {
                max_daily_loss: Some(if today { 10.into() } else { 3.into() }),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let id = order(false).instrument_id;
        risk.on_mark(id, 50_000.into(), t - 60 * MS);
        let pair = |at: u64, second| {
            [
                pending_trade(ctx, at.into(), 1, OrderSide::Buy, 50_000., second),
                pending_trade(ctx, (at + MS).into(), 1, OrderSide::Sell, 51_000., second),
            ]
        };
        let first = pair(t - 40 * MS, false);
        let second = pair(if today { t + MS } else { t - 20 * MS }, true);
        let image = |at, equity| {
            exchange.http_equity.store(equity, Ordering::SeqCst);
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, at, "50000");
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
        };
        if !today {
            image(t - 50 * MS, 99);
        }
        let initial = if covered && !today { 97 } else { 99 };
        image(t, initial);
        risk.reset_drawdown_watermarks().unwrap();
        if today {
            image(t + 3 * MS, 98);
        }
        for leg in &first {
            ctx.node.exec_engine.borrow_mut().process(leg);
        }
        image(t + 4 * MS, if today { 98 } else { initial - 2 });
        assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
        check_openings(ctx, Some("risk_breach_halted"));
        risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
        check_openings(ctx, None);
        for leg in &second {
            ctx.node.exec_engine.borrow_mut().process(leg);
        }
        for i in [5, 6] {
            image(t + i * MS, if today { 98 } else { 97 });
        }
        if !today {
            assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
            check_openings(ctx, Some("risk_breach_halted"));
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
        }
        if today {
            assert!(risk.on_mark(id, 41_000.into(), t + 7 * MS));
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
        }
        let st = risk.status();
        assert!(!st.recovering);
        assert_eq!(st.day_start_equity, Some(initial.into()));
        assert_eq!(
            st.current_equity,
            Some(if today { 89.into() } else { 97.into() })
        );
        check_openings(ctx, today.then_some("risk_breach_halted"));
    }

    #[test]
    fn native_cash_evidence_can_arrive_between_two_reconciliations() {
        for (today, covered) in [(true, true), (false, true), (false, false)] {
            run(Case::CashGap { today, covered });
        }
    }

    #[test]
    fn verified_reset_cash_after_a_second_midnight_needs_manual_resume() {
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        LocalSet::new().block_on(&rt, async {
            for (flow, fee, early) in [
                (true, 1, false),
                (true, 0, false),
                (false, 0, false),
                (false, 1, false),
                (false, 1, true),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let exchange = Arc::new(Exchange::default());
                exchange.http_equity.store(100, Ordering::SeqCst);
                let (host, _feed) = fixture(
                    AuditLog::open(dir.path().join("audit.jsonl")).unwrap(),
                    Case::Matching,
                    exchange.clone(),
                )
                .await;
                host.run_hosted(move |ctx| async move {
                    ctx.wait_until_running(WAIT).await?;
                    until(|| ctx.require_current_account().is_ok()).await;
                    check_reset_boundary(&ctx, &exchange, flow, fee, early);
                    Ok(())
                })
                .await
                .unwrap();
            }
        });
    }

    fn check_reset_boundary(
        ctx: &LiveNodeContext,
        exchange: &Exchange,
        flow: bool,
        fee: u32,
        early: bool,
    ) {
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let t = (get_atomic_clock_realtime().get_time_ns().as_u64() / DAY + 1) * DAY;
        let risk = ctx.risk_gate();
        risk.configure(
            RiskLimitUpdate {
                max_daily_loss: Some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let id = order(false).instrument_id;
        risk.on_mark(id, 50_000.into(), t - 60 * MS);
        let pair = |at: u64, commission, second| {
            [
                pending_trade(ctx, at.into(), commission, OrderSide::Buy, 50_000., second),
                pending_trade(
                    ctx,
                    (at + MS).into(),
                    commission,
                    OrderSide::Sell,
                    51_000.,
                    second,
                ),
            ]
        };
        let first = pair(t - 40 * MS, if flow { 1 } else { fee }, false);
        let second = flow.then(|| pair(t + DAY + MS, fee, true));
        let image = |at, e| {
            exchange.http_equity.store(e, Ordering::SeqCst);
            risk.set_reconcile_blocking(true);
            commit_after_midnight(ctx, at, "50000");
            risk.sync_to_risk_engine(&ctx.node.risk_engine);
        };
        image(t, if flow { 99 } else { 100 });
        risk.reset_drawdown_watermarks().unwrap();
        for leg in &first {
            ctx.node.exec_engine.borrow_mut().process(leg);
        }
        risk.set_reconcile_blocking(true);
        exchange.http_equity.store(97, Ordering::SeqCst);
        publish_image(ctx, t + DAY - 3 * MS, "50000", true);
        risk.set_reconcile_blocking(false);
        ctx.venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap()
            .gates
            .mark_connected();
        ctx.venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap()
            .gates
            .mark_recovery_ready();
        check_openings(ctx, Some("recovery_in_progress"));
        if early {
            image(t + DAY - MS, 99);
            check_openings(ctx, Some("risk_breach_halted"));
            assert!(risk.status().halt_reason.unwrap().contains("manual reset"));
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
        }
        if let Some(next) = second {
            for leg in &next {
                ctx.node.exec_engine.borrow_mut().process(leg);
            }
        }
        let balance = if flow { 100 - 2 * fee } else { 101 - 2 * fee };
        let halt = (!early).then_some("risk_breach_halted");
        for ms in [3, 4] {
            image(t + DAY + ms * MS, balance);
            let st = risk.status();
            assert_eq!(st.current_equity, Some(balance.into()));
            assert!(!st.recovering);
            assert_eq!(
                st.halt_reason.is_some_and(|m| m.contains("reset cash")),
                !early
            );
            check_openings(ctx, halt);
        }
        let drop = if fee == 1 { 9 } else { 10 };
        risk.on_mark(
            id,
            Decimal::from(50_000u32 - 1_000 * drop),
            t + DAY + 5 * MS,
        );
        risk.sync_to_risk_engine(&ctx.node.risk_engine);
        assert_eq!(risk.status().current_equity, Some((balance - drop).into()));
        check_openings(ctx, halt);
        let mut exit = order(true);
        exit.client_order_id = ClientOrderId::from("EXIT-1");
        risk.admit(std::slice::from_ref(&exit)).unwrap();
        risk.release(&exit.client_order_id);
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        assert!(handle.gates.acquire_order_guard(false).is_ok());
        if !early {
            risk.reset_drawdown_watermarks().unwrap();
            check_openings(ctx, halt);
            risk.set_paused(false, Some(&ctx.node.risk_engine)).unwrap();
            check_openings(ctx, None);
        }
        assert_eq!(exchange.buys.load(Ordering::SeqCst), 0);
    }

    async fn fill_at_snapshot_gap(
        ctx: LiveNodeContext,
        exchange: Arc<Exchange>,
        feed: broadcast::Sender<(usize, u32)>,
        gap: Gap,
        timing: FillTiming,
        path: std::path::PathBuf,
    ) -> anyhow::Result<()> {
        use nautilus_common::msgbus;
        const MS: u64 = 1_000_000;
        const DAY: u64 = 86_400_000 * MS;
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let gates = &handle.gates;
        let risk = ctx.risk_gate();
        let overnight = gap == Gap::OvernightOverflow;
        let overflow = matches!(gap, Gap::OvernightOverflow | Gap::Overflow);
        // The reconnect control pays 1 in fees and recovers at 45,000.
        // A drawdown of 10/104 stays below 10%, unlike 12/105 at 44,000.
        let (fee, position_value, final_equity, halted) = if gap == Gap::Disconnected {
            (1, 90, 94, false)
        } else {
            (0, 88, 93, true)
        };
        risk.configure(
            RiskLimitUpdate {
                max_daily_loss: overnight.then_some(10.into()),
                max_drawdown_pct: (!overnight).then_some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let boundary = if overnight {
            (now / DAY + 1) * DAY
        } else {
            now + 4 * MS
        };
        let buy = order(false);
        risk.on_mark(buy.instrument_id, 50_000.into(), boundary - 4 * MS);
        let event = pending_fill(&ctx, (boundary - 2 * MS).into(), fee);
        let revoke = || {
            match gap {
                Gap::Overflow | Gap::OvernightOverflow => {
                    feed.send((65, 101)).unwrap();
                    spin_until(|| gates.latest_equity_usdc() == Some(101.into()));
                }
                Gap::Revoked => gates.opening.confirm_account_snapshot(u64::MAX),
                Gap::Disconnected => gates.mark_disconnected(),
            }
            assert_eq!(gates.valuation_overflow(), overflow);
            assert!(ctx.require_current_account().is_err());
        };
        if timing != FillTiming::BeforeRevocation {
            revoke();
            assert!(!risk.reconcile_blocking());
            if timing == FillTiming::AlreadyBlocked {
                if overflow {
                    ctx.observe_valuation_overflow();
                } else {
                    risk.set_reconcile_blocking(true);
                }
            }
        }
        let revision = ctx.execution.execution_revision.get();
        ctx.node.exec_engine.borrow_mut().process(&event);
        assert!(ctx.execution.execution_revision.get() > revision);
        if timing == FillTiming::BeforeRevocation {
            assert_eq!(risk.status().current_equity, Some((105 - fee).into()));
            assert!(!risk.reconcile_blocking());
            revoke();
        } else {
            assert!(risk.reconcile_blocking());
            assert_eq!(risk.status().current_equity, Some(100.into()));
            check_openings(&ctx, Some("recovery_in_progress"));
            if timing == FillTiming::BeforeObserver {
                assert_eq!(
                    ctx.node.risk_engine.borrow().trading_state(),
                    TradingState::Reducing
                );
            }
        }
        let topic = msgbus::switchboard::get_event_order_topic(StrategyId::from("BUYER-1"));
        let applied = ctx
            .node
            .cache
            .borrow()
            .order(&buy.client_order_id)
            .unwrap()
            .last_event()
            .clone();
        // A replay while already blocked must not start another recovery.
        if risk.reconcile_blocking() {
            let version = ctx.state_version().load(Ordering::Acquire);
            msgbus::publish_order_event(topic, &applied);
            // One order notification and one projection, no gate transition.
            assert_eq!(ctx.state_version().load(Ordering::Acquire) - version, 2);
        }
        exchange
            .filled_position_value
            .store(position_value, Ordering::SeqCst);
        exchange.http_equity.store(final_equity, Ordering::SeqCst);
        if overflow {
            feed.send((1, final_equity)).unwrap();
            spin_until(|| gates.latest_equity_usdc() == Some(final_equity.into()));
        }
        if overnight {
            ctx.observe_valuation_overflow();
            commit_after_midnight(&ctx, boundary + 2 * MS, "44000");
        } else {
            if gap == Gap::Disconnected {
                gates.mark_connected();
                gates.mark_recovery_ready();
            }
            if timing != FillTiming::BeforeObserver {
                // The other sequences model an already scheduled correction.
                gates.account_activity.notify_one();
            }
            // For a direct revocation between reads there is no report, no
            // connection change and no manual recovery request to wake this.
            until(|| ctx.require_current_account().is_ok()).await;
        }
        for repeat in [false, true] {
            if repeat {
                if overnight {
                    risk.set_reconcile_blocking(true);
                    commit_after_midnight(&ctx, boundary + 3 * MS, "44000");
                } else {
                    // Revoke again and let the replay wake the watcher. This
                    // time the verified account already contains the trade.
                    gates.opening.confirm_account_snapshot(u64::MAX);
                    msgbus::publish_order_event(topic, &applied);
                    assert!(risk.reconcile_blocking());
                    until(|| ctx.require_current_account().is_ok()).await;
                }
            }
            assert!(!risk.reconcile_blocking());
            assert!(!gates.valuation_overflow());
            ctx.require_current_account().unwrap();
            let state = risk.status();
            assert_eq!(state.peak_equity, Some((105 - fee).into()));
            assert_eq!(
                state.day_start_equity,
                Some(if overnight { 105.into() } else { 100.into() })
            );
            assert_eq!(state.current_equity, Some(final_equity.into()));
            assert_eq!(state.paused, halted);
            check_openings(&ctx, halted.then_some("risk_breach_halted"));
        }
        let alerts = || {
            std::fs::read_to_string(&path)
                .unwrap_or_default()
                .matches("valuation_overflow")
                .count()
        };
        if overflow {
            until(|| alerts() == 1).await;
        }
        assert_eq!(alerts(), usize::from(overflow));
        assert_eq!(exchange.buys.load(Ordering::SeqCst), 0);
        Ok(())
    }

    fn run_fill_gap(gap: Gap) {
        for timing in [
            FillTiming::BeforeObserver,
            FillTiming::BeforeRevocation,
            FillTiming::AlreadyBlocked,
        ] {
            run(Case::Fill(gap, timing));
        }
    }

    #[test]
    fn snapshot_gap_preserves_the_previous_close_on_overflow() {
        run_fill_gap(Gap::OvernightOverflow);
    }

    #[test]
    fn snapshot_gap_preserves_the_peak_on_overflow() {
        run_fill_gap(Gap::Overflow);
    }

    #[test]
    fn snapshot_gap_wakes_recovery_after_revocation_without_a_report() {
        run_fill_gap(Gap::Revoked);
    }

    #[test]
    fn snapshot_gap_disconnect_with_fee_recovers_below_the_drawdown_limit() {
        run_fill_gap(Gap::Disconnected);
    }

    #[test]
    fn paper_cached_fill_does_not_start_live_recovery() {
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        LocalSet::new().block_on(&rt, async {
            let venue = HyperliquidAdapter::venue_id();
            let host = LiveNodeHost::build_paper(
                TraderId::from("TRADER-PAPER"),
                venue,
                Money::from("1000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(WAIT).await?;
                let inst = velo_venues_core::default_decoder_for_venue(venue)
                    .unwrap()
                    .instrument()
                    .clone();
                ctx.node.cache.borrow_mut().add_instrument(inst).unwrap();
                let event = pending_fill(&ctx, get_atomic_clock_realtime().get_time_ns(), 0);
                ctx.node.exec_engine.borrow_mut().process(&event);
                assert!(ctx.risk_gate().has_positions());
                assert!(!ctx.risk_gate().reconcile_blocking());
                assert_eq!(
                    ctx.node.risk_engine.borrow().trading_state(),
                    TradingState::Active
                );
                Ok(())
            })
            .await
            .unwrap();
        });
    }
}

#[test]
fn live_position_queries_use_nautilus_cache_and_reject_stale_snapshots() {
    use nautilus_model::{
        enums::{LiquiditySide, OmsType, OrderType},
        events::OrderFilled,
        identifiers::{AccountId, PositionId, TradeId, VenueOrderId},
        position::Position,
    };
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let venue = HyperliquidAdapter::venue_id();
        let mut host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-CACHE"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        // Use the live command path without an adapter. Any venue read would fail.
        let ctx = &mut host.ctx;
        ctx.venue.live_execution_enabled = true;
        assert!(ctx.venue.adapter.is_none());
        let inst = velo_venues_core::default_decoder_for_venue(venue)
            .unwrap()
            .instrument()
            .clone();
        ctx.node
            .cache
            .borrow_mut()
            .add_instrument(inst.clone())
            .unwrap();
        let id = inst.id();
        let ts = get_atomic_clock_realtime().get_time_ns();
        let fill = |account, key: &str, side, qty| {
            OrderFilled::new(
                ctx.trader_id,
                StrategyId::from(format!("S-{key}").as_str()),
                id,
                ClientOrderId::from(key),
                VenueOrderId::from(key),
                account,
                TradeId::from(key),
                side,
                OrderType::Limit,
                Quantity::new(qty, inst.size_precision()),
                Price::new(100.0, inst.price_precision()),
                inst.quote_currency(),
                LiquiditySide::Maker,
                nautilus_core::UUID4::new(),
                ts,
                ts,
                true,
                Some(PositionId::from(key)),
                None,
                None,
            )
        };
        let add = |account, key, side, qty| {
            let pos = Position::new(&inst, fill(account, key, side, qty));
            ctx.node
                .cache
                .borrow_mut()
                .add_position_without_order(&pos, OmsType::Netting)
                .unwrap();
        };
        let query = Command::parse_repl("query positions").unwrap();
        assert!(ctx.query_positions_from_cache(None).unwrap().is_empty());
        add(
            AccountId::from("HYPERLIQUID-OTHER"),
            "1",
            OrderSide::Buy,
            9.0,
        );
        add(ctx.account_id, "2", OrderSide::Buy, 3.0);
        // The selected account has 300 of exposure. The other account's 900 must
        // not be added, and the selected account's own position must not be lost.
        let risk = LiveRiskSupervisor::in_memory_with_config(velo_storage::PersistedRiskConfig {
            max_market_exposure: Some(Decimal::from(400)),
            ..Default::default()
        })
        .unwrap();
        let proposed = |quantity: u32| ProposedRiskOrder {
            client_order_id: ClientOrderId::from("TEST-CACHE"),
            instrument_id: id,
            strategy_id: None,
            side: OrderSide::Buy,
            price: Price::from("100"),
            quantity: Decimal::from(quantity),
            reduce_only: false,
            notional: None,
            is_resting_limit: true,
        };
        risk.sync_account_from_cache(&ctx.node.cache.borrow(), &venue, &ctx.account_id)
            .unwrap();
        risk.admit(&[proposed(1)]).unwrap();
        risk.release(&proposed(1).client_order_id);
        assert_eq!(
            risk.admit(&[proposed(2)]).unwrap_err().code,
            "risk_market_limit"
        );
        for scope in [None, Some(id.to_string())] {
            let result = ctx
                .execute_manual_command(&query, scope.as_deref())
                .await
                .unwrap();
            let Some(ExchangeResult::PositionDetails(rows)) = result.exchange else {
                panic!("expected live position details")
            };
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].position.signed_qty, Decimal::from(3));
        }
        add(ctx.account_id, "3", OrderSide::Sell, 2.0);
        assert_eq!(
            ctx.query_positions_from_cache(Some(id)).unwrap()[0].signed_decimal_qty,
            Decimal::ONE
        );
        ctx.execution.risk_gate.set_reconcile_blocking(true);
        assert_eq!(
            ctx.execute_manual_command(&query, None)
                .await
                .unwrap_err()
                .code,
            "recovery_in_progress"
        );
        assert!(ctx.query_open_orders_from_cache(None).is_err());
        assert!(ctx.query_account_from_cache().is_err());
        ctx.execution.risk_gate.set_reconcile_blocking(false);
        let connection = OrderGate::new(velo_venues::OrderDenial::Disconnected);
        let opening = OrderGate::new(velo_venues::OrderDenial::Recovering);
        opening.bind_account_connection(&connection);
        ctx.venue.connection_gate = Some(connection.clone());
        ctx.venue.opening_gate = Some(opening.clone());
        connection.open(connection.state().generation);
        assert!(ctx.query_positions_from_cache(None).is_err());
        opening.confirm_account_snapshot(connection.state().generation);
        assert_eq!(ctx.query_positions_from_cache(None).unwrap().len(), 1);
        connection.close();
        assert!(ctx.query_positions_from_cache(None).is_err());
        connection.open(connection.state().generation);
        assert!(ctx.query_positions_from_cache(None).is_err());
        opening.confirm_account_snapshot(connection.state().generation);
        add(ctx.account_id, "4", OrderSide::Sell, 1.0);
        assert!(ctx.query_positions_from_cache(None).unwrap().is_empty());
        risk.sync_account_from_cache(&ctx.node.cache.borrow(), &venue, &ctx.account_id)
            .unwrap();
        risk.admit(&[proposed(4)]).unwrap();
    });
}

#[test]
fn cached_instrument_query_pages_sorted_markets_and_clamps_out_of_range_page() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let venue = Venue::from("HYPERLIQUID");
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-PAPER"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let fixture = velo_venues_core::default_decoder_for_venue(venue).unwrap();
        let InstrumentAny::CryptoPerpetual(template) = fixture.instrument() else {
            panic!("fixture must be a perpetual");
        };
        for index in (0..51).rev() {
            let symbol = format!("PAGE{index:02}");
            let mut instrument = template.clone();
            instrument.id = InstrumentId::new(Symbol::from(symbol.as_str()), venue);
            instrument.raw_symbol = Symbol::from(symbol.as_str());
            host.ctx
                .node
                .cache
                .borrow_mut()
                .add_instrument(InstrumentAny::CryptoPerpetual(instrument))
                .unwrap();
        }

        for (expression, expected_page, expected_symbols) in [
            ("query instruments", 1, 0..50),
            ("query instruments --page 2", 2, 50..51),
            ("query instruments --page 3", 2, 50..51),
        ] {
            let command = Command::parse_repl(expression).unwrap();
            let result = host
                .ctx
                .execute_manual_command(&command, None)
                .await
                .unwrap();
            let Some(ExchangeResult::Instruments(page)) = result.exchange else {
                panic!("expected instrument page for {expression}");
            };
            assert_eq!(page.page, expected_page);
            assert_eq!(page.page_size, 50);
            assert_eq!(page.total, 51);
            let symbols: Vec<_> = page.instruments.into_iter().map(|row| row.symbol).collect();
            assert_eq!(
                symbols,
                expected_symbols
                    .map(|index| format!("PAGE{index:02}"))
                    .collect::<Vec<_>>()
            );
        }
    });
}

#[test]
fn recovery_waits_for_joined_retry_before_reporting_ready() {
    let _live_node_guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(LocalSet::new().run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-RETRY"),
            venue,
            Money::from("1000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let retry = ctx.execution.reconcile_lock.lock().await;
            *ctx.execution.last_reconcile_error.borrow_mut() = Some("snapshot failed".into());
            assert!(!ctx.execution.risk_gate.reconcile_blocking());
            for status in [ctx.recovery_status(), ctx.recovery_status_async().await] {
                assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
                assert_eq!(status.last_error.as_deref(), Some("snapshot failed"));
            }
            *ctx.execution.last_reconcile_error.borrow_mut() = None;
            drop(retry);
            for status in [ctx.recovery_status(), ctx.recovery_status_async().await] {
                assert_eq!(status.state, RecoveryState::Ready);
                assert!(status.last_error.is_none());
            }
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn watcher_guard_aborts_in_flight_task_when_finish_is_cancelled() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let retained = Rc::new(());
        let weak_retained = Rc::downgrade(&retained);
        let opened_gate = Arc::new(AtomicBool::new(false));
        let opened_gate_task = Arc::clone(&opened_gate);

        let mut guard = WatcherGuard::new(tokio::task::spawn_local(async move {
            let _hold = retained;
            let _ = started_tx.send(());
            let _ = release_rx.await;
            opened_gate_task.store(true, Ordering::SeqCst);
        }));

        started_rx.await.unwrap();

        {
            let mut finish_fut = Box::pin(guard.finish(&cancel_tx));
            tokio::select! {
                biased;
                _ = &mut finish_fut => panic!("watcher should still be blocked in flight"),
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
        drop(guard);

        let _ = release_tx.send(());
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        assert!(weak_retained.upgrade().is_none());
        assert!(!opened_gate.load(Ordering::SeqCst));
    }));
}

#[test]
fn effective_reconcile_grace_respects_budgets() {
    let now = Instant::now();
    assert_eq!(
        compute_effective_reconcile_grace(Duration::from_secs(4), None, now),
        Duration::from_secs(4)
    );
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_secs(18)),
            now,
        ),
        Duration::from_secs(4)
    );
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_secs(2)),
            now,
        ),
        Duration::from_millis(1_500)
    );
    assert_eq!(
        compute_effective_reconcile_grace(
            Duration::from_secs(4),
            Some(now + Duration::from_millis(800)),
            now,
        ),
        Duration::ZERO
    );
}

#[test]
fn market_quote_seed_rechecks_the_connection_after_order_planning() {
    use crate::order_planner::{OrderPlanner, PlanContext, PlannedSubmission};
    use nautilus_model::{data::BookOrder, enums::BookType, orderbook::OrderBook};

    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let _runtime = rt.enter();
    let venue = HyperliquidAdapter::venue_id();
    let mut host = LiveNodeHost::build_paper(
        TraderId::from("TRADER-RECONNECT"),
        venue,
        Money::from("10000 USDC"),
        true,
        None,
        None,
        None,
    )
    .unwrap();
    let ctx = &mut host.ctx;
    let decoder = velo_venues_core::default_decoder_for_venue(venue).unwrap();
    let inst = decoder.instrument();
    let id = inst.id();
    let gate = OrderGate::new(velo_venues::OrderDenial::MarketDisconnected);
    ctx.venue.market_gate = Some(gate.clone());
    gate.open(gate.state().generation);
    let clock = get_atomic_clock_realtime();
    let ts = clock.get_time_ns();
    let mut book = OrderBook::new(id, BookType::L2_MBP);
    for (side, px) in [(OrderSide::Buy, "49999.0"), (OrderSide::Sell, "50000.0")] {
        book.add(
            BookOrder::new(side, Price::from(px), Quantity::from("1.00000"), 0),
            0,
            0,
            ts,
        );
    }
    ctx.node.cache.borrow_mut().add_order_book(book).unwrap();
    ctx.market.book_receipts.borrow_mut().insert(id, (ts, ts));
    let PlannedSubmission::Single { order, .. } = OrderPlanner::plan_command(
        &Command::parse_repl("market sell 0.01 --reduce-only").unwrap(),
        &PlanContext {
            trader_id: ctx.trader_id,
            strategy_id: StrategyId::from("MANUAL-001"),
            instrument: inst,
            quote: Some(ctx.cached_quote(inst).unwrap()),
            mark_price: None,
            available_quote_balance: None,
            open_position_qty: None,
            ts_init: ts,
        },
    )
    .unwrap() else {
        panic!("expected a single market order");
    };
    gate.close();
    gate.open(gate.state().generation);
    assert!(gate.state().opened_ns > ts.as_u64());
    assert_eq!(
        ctx.seed_market_quote(&[order]).unwrap_err().code,
        "quote_unavailable"
    );
    assert!(ctx.node.cache.borrow().quote(&id).is_none());
}

#[test]
fn strategy_order_amend_batch_fail_fast_without_http_fallback_when_quote_missing_or_stale() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-NO-HTTP"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let fixture = velo_venues_core::default_decoder_for_venue(venue).unwrap();
        let InstrumentAny::CryptoPerpetual(mut eth_perp) = fixture.instrument().clone() else {
            panic!("fixture must be a perpetual");
        };
        eth_perp.id = InstrumentId::new(Symbol::from("NOQUOTE-USD-PERP"), venue);
        eth_perp.raw_symbol = Symbol::from("NOQUOTE");
        let inst = InstrumentAny::CryptoPerpetual(eth_perp);
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.node
                .cache
                .borrow_mut()
                .add_instrument(inst.clone())
                .unwrap();
            ctx.execution
                .risk_gate
                .set_price_freshness_budget(Some(Duration::from_secs(5)));

            let strategy_id = StrategyId::from("STRAT-NO-HTTP");
            let cid = ClientOrderId::from("O-NO-HTTP-1");
            let existing = OrderAny::Limit(LimitOrder::new(
                ctx.trader_id,
                strategy_id,
                inst.id(),
                cid,
                OrderSide::Buy,
                Quantity::from("0.01"),
                Price::from("50000.0"),
                TimeInForce::Gtc,
                None,
                false,
                false,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                nautilus_core::UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
            ));
            ctx.node
                .cache
                .borrow_mut()
                .add_order(existing, None, None, false)
                .unwrap();

            let limit_trade = StrategyTrade::Limit {
                instrument_id: inst.id(),
                side: OrderSide::Buy,
                amount: "0.01".to_owned(),
                price: "50000".to_owned(),
                tif: None,
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            };
            let amend_trade = StrategyTrade::Amend {
                instrument_id: inst.id(),
                order_id: cid.to_string(),
                price: Some("49900".to_owned()),
                amount: None,
                ttl_ms: None,
            };
            let batch_trade = StrategyTrade::Batch {
                instrument_id: inst.id(),
                orders: vec![StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".to_owned(),
                    price: "50000".to_owned(),
                    tif: None,
                    reduce_only: false,
                }],
                ttl_ms: None,
                client_order_id: None,
            };

            // Case 1: Cache has no quote -> immediate quote_unavailable.
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &limit_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_unavailable"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &amend_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_unavailable"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &batch_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_unavailable"
            );

            // Case 2: Cache has stale quote (60s old > 5s budget) -> immediate quote_stale.
            let stale_ts = get_atomic_clock_realtime()
                .get_time_ns()
                .as_u64()
                .saturating_sub(60_000_000_000);
            ctx.node
                .cache
                .borrow_mut()
                .add_quote(QuoteTick::new(
                    inst.id(),
                    Price::from("50000.0"),
                    Price::from("50001.0"),
                    Quantity::from("1.0"),
                    Quantity::from("1.0"),
                    stale_ts.into(),
                    stale_ts.into(),
                ))
                .unwrap();

            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &limit_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_stale"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &amend_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_stale"
            );
            assert_eq!(
                ctx.dispatch_strategy_trade_fire_and_forget(strategy_id, &batch_trade, &inst)
                    .unwrap_err()
                    .code,
                "quote_stale"
            );
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn stateless_execute_kill_switch_halts_freezes_cancels_and_audits() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let audit_path = dir.path().join("audit.jsonl");

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-KILL-SWITCH"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let audit_log = AuditLog::open(&audit_path).unwrap();
        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.execution.audit_log = audit_log;
            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            tokio::time::timeout(Duration::from_secs(3), async {
                while ctx.node.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("fixture quote");
            let buy_cmd = Command::parse_repl("limit buy 0.01 49000").unwrap();
            ctx.execute_manual_command(&buy_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(
                !ctx.node
                    .cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );

            let report = crate::nuke_manager::execute_kill_switch(&ctx, None, false)
                .await
                .unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched);
            assert!(report.verified_at_ms.is_some());
            assert!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );
            assert!(ctx.execution.risk_gate.is_paused());
            assert!(!report.canceled_orders.is_empty());
            let _ = std::mem::replace(&mut ctx.execution.audit_log, AuditLog::noop());
            Ok(())
        })
        .await
        .unwrap();
    }));

    let audit_contents = std::fs::read_to_string(&audit_path).unwrap();
    assert!(
        audit_contents.contains("kill_switch"),
        "expected kill_switch audit entry, got: {audit_contents}"
    );
}

fn submit_pending_fixture(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    strategy_id: StrategyId,
    cid: ClientOrderId,
) {
    submit_pending_limit(
        ctx,
        inst,
        strategy_id,
        cid,
        Quantity::from("0.01"),
        Price::from("50000.0"),
        OrderSide::Buy,
    );
}

fn submit_pending_limit(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    strategy_id: StrategyId,
    cid: ClientOrderId,
    quantity: Quantity,
    price: Price,
    side: OrderSide,
) {
    use nautilus_model::events::{OrderEventAny, OrderSubmitted};
    let existing = OrderAny::Limit(LimitOrder::new(
        ctx.trader_id,
        strategy_id,
        inst.id(),
        cid,
        side,
        quantity,
        price,
        TimeInForce::Gtc,
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        nautilus_core::UUID4::new(),
        get_atomic_clock_realtime().get_time_ns(),
    ));
    ctx.node
        .cache
        .borrow_mut()
        .add_order(existing, None, None, false)
        .unwrap();

    let now = get_atomic_clock_realtime().get_time_ns();
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        ctx.trader_id,
        strategy_id,
        inst.id(),
        cid,
        ctx.account_id,
        nautilus_core::UUID4::new(),
        now,
        now,
    ));
    ctx.node
        .cache
        .borrow_mut()
        .update_order(&submitted)
        .unwrap();
}
#[test]
fn nuke_waits_for_submitted_orders_and_cancels_late_ack() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let audit_path = dir.path().join("audit.jsonl");

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    rt.block_on(local.run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-KILL-SWITCH"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let audit_log = AuditLog::open(&audit_path).unwrap();
        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.execution.audit_log = audit_log;
            use nautilus_model::events::OrderEventAny;
            let inst = velo_venues_core::default_decoder_for_venue(venue)
                .unwrap()
                .instrument()
                .clone();
            ctx.node
                .cache
                .borrow_mut()
                .add_instrument(inst.clone())
                .unwrap();
            let strategy_id = StrategyId::from("STRAT-NO-HTTP");
            let cid = ClientOrderId::from("O-NO-HTTP-1");
            submit_pending_fixture(&ctx, &inst, strategy_id, cid);
            assert_eq!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_inflight(None, None, None, None, None)
                    .len(),
                1
            );
            assert!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_open(None, None, None, None, None)
                    .is_empty()
            );
            let report = resume_races::nuke_after_write(&mut ctx, dir.path()).await;
            assert_eq!(
                ctx.node
                    .cache
                    .borrow()
                    .orders_inflight(None, None, None, None, None)
                    .len(),
                1
            );
            assert!(
                report.verified_at_ms.is_none(),
                "state={:?}, verified={:?}, canceled={}",
                report.state,
                report.verified_at_ms,
                report.canceled_orders.len()
            );
            assert_eq!(report.state, NukeTaskState::Canceling);
            assert_eq!(report.canceled_orders[0].status, "awaiting_ack");
            let assert_resume_blocked = async || {
                let err = ctx
                    .execute_manual_command(&Command::Resume, None)
                    .await
                    .expect_err("resume must not disable late cancellation");
                assert_eq!(err.code, "nuke_in_progress");
                assert!(ctx.execution.risk_gate.is_paused());
                assert!(ctx.latest_nuke_report().unwrap().latched);
            };
            assert_resume_blocked().await;
            let now = get_atomic_clock_realtime().get_time_ns();
            let ack = nautilus_model::events::OrderAccepted::new(
                ctx.trader_id,
                strategy_id,
                inst.id(),
                cid,
                nautilus_model::identifiers::VenueOrderId::from("707"),
                ctx.account_id,
                nautilus_core::UUID4::new(),
                now,
                now,
                false,
            );
            ctx.node
                .cache
                .borrow_mut()
                .update_order(&OrderEventAny::Accepted(ack))
                .unwrap();
            ctx.execution.nuke_state.cancel_late_ack(
                &ctx,
                strategy_id,
                inst.id(),
                cid,
                ack.venue_order_id,
            );
            let latest = ctx.latest_nuke_report().unwrap();
            assert_eq!(latest.canceled_orders[0].status, "cancel_sent");
            assert_eq!(
                latest.canceled_orders[0].venue_order_id.as_deref(),
                Some("707")
            );
            assert!(latest.verified_at_ms.is_none());
            assert_resume_blocked().await;
            let canceled = nautilus_model::events::OrderCanceled::new(
                ctx.trader_id,
                strategy_id,
                inst.id(),
                cid,
                nautilus_core::UUID4::new(),
                now,
                now,
                false,
                Some(ack.venue_order_id),
                Some(ctx.account_id),
                None,
            );
            ctx.node
                .cache
                .borrow_mut()
                .update_order(&OrderEventAny::Canceled(canceled))
                .unwrap();
            ctx.execution.nuke_state.confirm_late_terminal(&ctx, cid);
            let done = ctx.latest_nuke_report().unwrap();
            assert_eq!(done.state, NukeTaskState::CompletedLatched);
            assert!(done.verified_at_ms.is_some());
            assert_eq!(done.canceled_orders[0].status, "canceled");
            ctx.execute_manual_command(&Command::Resume, None)
                .await
                .unwrap();
            assert!(!ctx.execution.risk_gate.is_paused());
            assert!(!ctx.latest_nuke_report().unwrap().latched);
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn strategy_fault_tracks_late_and_replaced_ids_until_terminal_without_affecting_peers() {
    use nautilus_core::UUID4;
    use nautilus_model::{
        events::{OrderAccepted, OrderCanceled, OrderEventAny, OrderUpdated},
        identifiers::VenueOrderId,
    };
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(LocalSet::new().run_until(async {
        let venue = HyperliquidAdapter::venue_id();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-FAULT"),
            venue,
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let inst = velo_venues_core::default_decoder_for_venue(venue)
                .unwrap()
                .instrument()
                .clone();
            ctx.node
                .cache
                .borrow_mut()
                .add_instrument(inst.clone())
                .unwrap();
            let id = StrategyId::from("VELO-FAULT-01");
            let peer = StrategyId::from("VELO-HEALTHY-02");
            let manual = StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID);
            let cid = ClientOrderId::from("O-FAULT-01");
            let other = ClientOrderId::from("O-HEALTHY-02");
            let desk = ClientOrderId::from("O-MANUAL-03");
            for (sid, key) in [(id, cid), (peer, other), (manual, desk)] {
                submit_pending_fixture(&ctx, &inst, sid, key);
            }
            assert_eq!(ctx.cancel_strategy_orders_on_fault(id, 7), 1);
            assert!(ctx.ensure_fault_cleanup_complete(peer).is_ok());
            assert!(ctx.ensure_fault_cleanup_complete(manual).is_ok());
            assert_eq!(
                ctx.ensure_fault_cleanup_complete(id).unwrap_err().code,
                "strategy_cleanup_pending"
            );
            let now = get_atomic_clock_realtime().get_time_ns();
            let vid = VenueOrderId::from("707");
            let updated = VenueOrderId::from("708");
            let accept = |sid, key| {
                OrderEventAny::Accepted(OrderAccepted::new(
                    ctx.trader_id,
                    sid,
                    inst.id(),
                    key,
                    vid,
                    ctx.account_id,
                    UUID4::new(),
                    now,
                    now,
                    false,
                ))
            };
            let apply = |ev: OrderEventAny| {
                ctx.node.cache.borrow_mut().update_order(&ev).unwrap();
                ctx.observe_fault_order(&ev);
            };
            ctx.observe_fault_order(&accept(peer, cid));
            assert_eq!(ctx.fault_sent(id, cid), None);
            apply(accept(id, cid));
            assert_eq!(ctx.fault_sent(id, cid), Some(vid));
            apply(OrderEventAny::Updated(OrderUpdated::new(
                ctx.trader_id,
                id,
                inst.id(),
                cid,
                Quantity::from("0.01"),
                UUID4::new(),
                now,
                now,
                false,
                Some(updated),
                Some(ctx.account_id),
                Some(Price::from("50001.0")),
                None,
                None,
                false,
            )));
            assert_eq!(ctx.fault_sent(id, cid), Some(updated));
            assert!(ctx.ensure_fault_cleanup_complete(id).is_err());
            apply(OrderEventAny::Canceled(OrderCanceled::new(
                ctx.trader_id,
                id,
                inst.id(),
                cid,
                UUID4::new(),
                now,
                now,
                false,
                Some(updated),
                Some(ctx.account_id),
                None,
            )));
            assert!(ctx.ensure_fault_cleanup_complete(id).is_ok());
            for (owner, key) in [(peer, other), (manual, desk)] {
                let cache = ctx.node.cache.borrow();
                let open = cache.orders_inflight(None, None, Some(&owner), None, None);
                assert_eq!(open.len(), 1);
                assert_eq!(open[0].client_order_id(), key);
            }
            Ok(())
        })
        .await
        .unwrap();
    }));
}
