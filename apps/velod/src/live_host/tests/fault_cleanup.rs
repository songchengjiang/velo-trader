use super::*;
use nautilus_common::{
    messages::execution::{CancelOrder, TradingCommand},
    msgbus::{TypedIntoHandler, switchboard::MessagingSwitchboard},
};
use nautilus_core::UUID4;
use nautilus_model::{
    events::{OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderEventAny},
    identifiers::VenueOrderId,
};
use velo_command::protocol::RecoveryStatus;

struct Fixture {
    ctx: LiveNodeContext,
    inst: InstrumentAny,
    id: StrategyId,
    cid: ClientOrderId,
    vid: VenueOrderId,
    sent: Rc<RefCell<Vec<CancelOrder>>>,
}

fn run_test(f: impl AsyncFnOnce(Fixture)) {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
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
        let ctx = host.ctx.clone();
        let inst = velo_venues_core::default_decoder_for_venue(venue)
            .unwrap()
            .instrument()
            .clone();
        ctx.node
            .cache
            .borrow_mut()
            .add_instrument(inst.clone())
            .unwrap();
        let sent = Rc::new(RefCell::new(Vec::new()));
        let log = sent.clone();
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TypedIntoHandler::from(move |command: TradingCommand| {
                let TradingCommand::CancelOrder(cancel) = command else {
                    panic!("expected only individual cancels");
                };
                log.borrow_mut().push(cancel);
            }),
        );
        let fixture = Fixture {
            ctx,
            inst,
            sent,
            id: StrategyId::from("STRAT-FAULT"),
            cid: ClientOrderId::from("O-FAULT-1"),
            vid: VenueOrderId::from("701"),
        };
        fixture.open(fixture.id, fixture.cid, fixture.vid);
        fixture.open(
            StrategyId::from("STRAT-HEALTHY"),
            ClientOrderId::from("O-HEALTHY-1"),
            VenueOrderId::from("702"),
        );
        fixture.open(
            StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID),
            ClientOrderId::from("O-MANUAL-1"),
            VenueOrderId::from("703"),
        );
        f(fixture).await;
    }));
}

impl Fixture {
    fn open(&self, id: StrategyId, cid: ClientOrderId, vid: VenueOrderId) {
        submit_pending_fixture(&self.ctx, &self.inst, id, cid);
        let now = get_atomic_clock_realtime().get_time_ns();
        self.ctx
            .node
            .cache
            .borrow_mut()
            .update_order(&OrderEventAny::Accepted(OrderAccepted::new(
                self.ctx.trader_id,
                id,
                self.inst.id(),
                cid,
                vid,
                self.ctx.account_id,
                UUID4::new(),
                now,
                now,
                false,
            )))
            .unwrap();
    }

    fn finish(&self, cid: ClientOrderId, vid: VenueOrderId, notify: bool) -> OrderEventAny {
        let now = get_atomic_clock_realtime().get_time_ns();
        let event = OrderEventAny::Canceled(OrderCanceled::new(
            self.ctx.trader_id,
            self.id,
            self.inst.id(),
            cid,
            UUID4::new(),
            now,
            now,
            false,
            Some(vid),
            Some(self.ctx.account_id),
            None,
        ));
        self.ctx
            .node
            .cache
            .borrow_mut()
            .update_order(&event)
            .unwrap();
        if notify {
            self.ctx.observe_fault_order(&event);
        }
        event
    }

    fn rejection(&self, denied: bool) -> OrderEventAny {
        let now = get_atomic_clock_realtime().get_time_ns();
        if denied {
            OrderEventAny::CancelDenied(OrderCancelDenied::new(
                self.ctx.trader_id,
                self.id,
                self.inst.id(),
                self.cid,
                "denied".into(),
                UUID4::new(),
                now,
                now,
                Some(self.vid),
                Some(self.ctx.account_id),
            ))
        } else {
            OrderEventAny::CancelRejected(OrderCancelRejected::new(
                self.ctx.trader_id,
                self.id,
                self.inst.id(),
                self.cid,
                "rejected".into(),
                UUID4::new(),
                now,
                now,
                false,
                Some(self.vid),
                Some(self.ctx.account_id),
            ))
        }
    }

    fn assert_count(&self, count: usize) {
        let sent = self.sent.borrow();
        assert_eq!(sent.len(), count);
        for cancel in sent.iter() {
            assert_eq!(cancel.strategy_id, self.id);
            assert_eq!(cancel.client_order_id, self.cid);
            assert_eq!(cancel.venue_order_id, Some(self.vid));
        }
    }

    fn assert_pending(&self, count: usize) {
        assert_eq!(self.ctx.recovery_status().unverified_fault_orders, count);
        if count == 0 {
            self.ctx.ensure_fault_cleanup_complete(self.id).unwrap();
        } else {
            assert_eq!(
                self.ctx
                    .ensure_fault_cleanup_complete(self.id)
                    .unwrap_err()
                    .code,
                "strategy_cleanup_pending"
            );
        }
    }
}

async fn advance(ms: u64) {
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(ms)).await;
    tokio::task::yield_now().await;
}

#[test]
fn bus_causation_matches_only_the_current_cancel_and_retries_until_confirmed() {
    run_test(async |f| {
        let _subscriptions = lifecycle::subscribe_order_events_for_test(&f.ctx);
        let _monitor = WatcherGuard::new(tokio::task::spawn_local(
            f.ctx.clone().monitor_fault_orders(),
        ));
        let topic = msgbus::switchboard::get_event_order_topic(f.id);
        let reject = |denied, cause| {
            let mut event = f.rejection(denied);
            match &mut event {
                OrderEventAny::CancelRejected(e) => e.causation_id = Some(cause),
                OrderEventAny::CancelDenied(e) => e.causation_id = Some(cause),
                _ => unreachable!(),
            }
            msgbus::publish_order_event(topic, &event);
        };
        assert_eq!(f.ctx.cancel_strategy_orders_on_fault(f.id, 7), 1);
        f.assert_count(1);
        let first = f.sent.borrow()[0].command_id;
        reject(false, UUID4::new());
        advance(101).await;
        f.assert_count(1);
        reject(false, first);
        advance(99).await;
        f.assert_count(1);
        advance(1).await;
        f.assert_count(2);
        f.assert_pending(1);
        let second = f.sent.borrow()[1].command_id;
        assert_ne!(second, first);
        reject(true, first);
        advance(201).await;
        f.assert_count(2);
        reject(true, second);
        reject(true, second);
        advance(199).await;
        f.assert_count(2);
        advance(1).await;
        f.assert_count(3);
        f.assert_pending(1);
        let canceled = f.finish(f.cid, f.vid, false);
        msgbus::publish_order_event(topic, &canceled);
        f.assert_pending(0);
        reject(false, f.sent.borrow()[2].command_id);
        advance(500).await;
        f.assert_count(3);
    });
}

#[test]
fn sliding_window_shares_eight_slots_across_late_ack_retry_and_reconnect() {
    run_test(async |f| {
        let _subscriptions = lifecycle::subscribe_order_events_for_test(&f.ctx);
        let _monitor = WatcherGuard::new(tokio::task::spawn_local(
            f.ctx.clone().monitor_fault_orders(),
        ));
        let topic = msgbus::switchboard::get_event_order_topic(f.id);
        let mut late = Vec::new();
        for n in 1..=7 {
            let cid = ClientOrderId::from(format!("O-LATE-{n}").as_str());
            submit_pending_fixture(&f.ctx, &f.inst, f.id, cid);
            let now = get_atomic_clock_realtime().get_time_ns();
            late.push(OrderEventAny::Accepted(OrderAccepted::new(
                f.ctx.trader_id,
                f.id,
                f.inst.id(),
                cid,
                VenueOrderId::from((800 + n).to_string().as_str()),
                f.ctx.account_id,
                UUID4::new(),
                now,
                now,
                false,
            )));
        }
        let start = Instant::now();
        assert_eq!(f.ctx.cancel_strategy_orders_on_fault(f.id, 7), 8);
        f.assert_count(1);
        msgbus::publish_order_event(topic, &f.rejection(false));
        advance(99).await;
        for event in late {
            f.ctx.node.cache.borrow_mut().update_order(&event).unwrap();
            msgbus::publish_order_event(topic, &event);
        }
        assert_eq!(f.sent.borrow().len(), 8);
        f.ctx.reconcile_account_recovery().await.unwrap();
        assert_eq!(f.sent.borrow().len(), 8);
        let deadline = || f.ctx.execution.fault_orders.borrow().deadline();
        assert_eq!(deadline(), Some(start + Duration::from_millis(100)));
        advance(1).await;
        assert_eq!(f.sent.borrow().len(), 9);
        assert_eq!(deadline(), Some(start + Duration::from_millis(199)));
        advance(98).await;
        assert_eq!(f.sent.borrow().len(), 9);
        advance(1).await;
        assert_eq!(f.sent.borrow().len(), 16);
        assert_eq!(deadline(), Some(start + Duration::from_secs(4)));
        let mut counts = std::collections::HashMap::new();
        for cancel in f.sent.borrow().iter() {
            assert_eq!(cancel.strategy_id, f.id);
            *counts.entry(cancel.client_order_id).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 8);
        assert!(counts.values().all(|&n| n == 2));
        f.assert_pending(8);
    });
}

#[test]
fn rejected_and_denied_retry_same_vid_with_bounded_backoff_until_terminal() {
    run_test(async |f| {
        let _monitor = WatcherGuard::new(tokio::task::spawn_local(
            f.ctx.clone().monitor_fault_orders(),
        ));
        assert_eq!(f.ctx.cancel_strategy_orders_on_fault(f.id, 7), 1);
        f.assert_count(1);
        for (i, delay) in [100, 200, 400, 800, 1600, 2000, 2000]
            .into_iter()
            .enumerate()
        {
            let rejection = f.rejection(i % 2 == 1);
            for _ in 0..30 {
                f.ctx.observe_fault_order(&rejection);
            }
            advance(delay - 1).await;
            f.assert_count(i + 1);
            f.assert_pending(1);
            advance(1).await;
            f.assert_count(i + 2);
            f.ctx.observe_fault_order(&rejection);
        }
        f.ctx.observe_fault_order(&f.rejection(false));
        f.finish(f.cid, f.vid, true);
        f.assert_pending(0);
        let cid = ClientOrderId::from("O-FAULT-2");
        f.open(f.id, cid, VenueOrderId::from("705"));
        f.sent.borrow_mut().clear();
        assert_eq!(f.ctx.cancel_strategy_orders_on_fault(f.id, 8), 1);
        advance(3000).await;
        assert_eq!(f.sent.borrow().len(), 1);
        assert_eq!(f.sent.borrow()[0].client_order_id, cid);
    });
}

#[test]
fn one_account_budget_bounds_reconnect_and_duplicate_fault_bursts() {
    run_test(async |f| {
        let _monitor = WatcherGuard::new(tokio::task::spawn_local(
            f.ctx.clone().monitor_fault_orders(),
        ));
        for n in 1..12 {
            f.open(
                f.id,
                ClientOrderId::from(format!("O-BURST-{n}").as_str()),
                VenueOrderId::from((800 + n).to_string().as_str()),
            );
        }
        for _ in 0..10 {
            assert_eq!(f.ctx.cancel_strategy_orders_on_fault(f.id, 7), 12);
        }
        assert_eq!(f.sent.borrow().len(), 8);
        advance(101).await;
        assert_eq!(f.sent.borrow().len(), 12);
        f.ctx.reconcile_account_recovery().await.unwrap();
        assert_eq!(f.sent.borrow().len(), 16);
        advance(101).await;
        assert_eq!(f.sent.borrow().len(), 24);
        let mut counts = std::collections::HashMap::new();
        for cancel in f.sent.borrow().iter() {
            assert_eq!(cancel.strategy_id, f.id);
            *counts.entry(cancel.client_order_id).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 12);
        assert!(counts.values().all(|&n| n == 2));
    });
}

#[test]
fn reconciliation_drops_closed_orders_and_recancels_same_vid_without_waiting() {
    run_test(async |f| {
        let cid = ClientOrderId::from("O-FAULT-2");
        let vid = VenueOrderId::from("705");
        f.open(f.id, cid, vid);
        assert_eq!(f.ctx.cancel_strategy_orders_on_fault(f.id, 7), 2);
        f.assert_pending(2);
        f.sent.borrow_mut().clear();
        f.finish(cid, vid, false);
        f.ctx.observe_fault_order(&f.rejection(true));
        f.ctx.reconcile_account_recovery().await.unwrap();
        f.assert_pending(1);
        f.assert_count(1);
        f.finish(f.cid, f.vid, false);
        f.ctx.reconcile_account_recovery().await.unwrap();
        f.assert_pending(0);
        f.assert_count(1);
    });
}

#[test]
fn timeout_audits_once_and_status_stays_blocked_until_confirmed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fault.jsonl");
    run_test(async |mut f| {
        f.ctx.execution.audit_log = AuditLog::open(&path).unwrap();
        let _monitor = WatcherGuard::new(tokio::task::spawn_local(
            f.ctx.clone().monitor_fault_orders(),
        ));
        f.ctx.cancel_strategy_orders_on_fault(f.id, 77);
        advance(4001).await;
        f.assert_pending(1);
        f.ctx.reconcile_account_recovery().await.unwrap();
        advance(5000).await;
        f.assert_pending(1);
        f.assert_count(2);
        let mut old = serde_json::to_value(f.ctx.recovery_status()).unwrap();
        assert_eq!(
            old.as_object_mut()
                .unwrap()
                .remove("unverified_fault_orders"),
            Some(1.into())
        );
        assert_eq!(
            serde_json::from_value::<RecoveryStatus>(old)
                .unwrap()
                .unverified_fault_orders,
            0
        );
        f.finish(f.cid, f.vid, true);
        f.assert_pending(0);
    });
    let audit = std::fs::read_to_string(path).unwrap();
    assert_eq!(
        audit.matches("fault_cancel_unverified").count(),
        1,
        "{audit}"
    );
    assert!(audit.contains("STRAT-FAULT generation 77: 1 unverified"));
}
