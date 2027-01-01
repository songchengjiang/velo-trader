//! Planner reservations across cold starts and native execution callbacks.
use nautilus_common::cache::Cache;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderType},
    events::{
        OrderAccepted, OrderCanceled, OrderEventAny, OrderFilled, OrderPendingCancel,
        OrderPendingUpdate, OrderSubmitted, OrderTriggered,
    },
    identifiers::{AccountId, TradeId, Venue, VenueOrderId},
    types::Currency,
};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::ClientOrderId,
    instruments::Instrument,
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use velo_command::PersistedRiskConfig;
use velo_command::command::Amount;
use velo_engine_core::{
    order_planner::{fixtures::*, *},
    params::approved_order_price,
};
use velo_live_core::LiveRiskSupervisor;

fn accepted_conditional_order(order: OrderAny) -> (Cache, OrderTriggered) {
    accepted_conditional_order_for(
        order,
        AccountId::from("HYPERLIQUID-001"),
        VenueOrderId::from("101"),
    )
}

fn accepted_conditional_order_for(
    order: OrderAny,
    account: AccountId,
    venue_id: VenueOrderId,
) -> (Cache, OrderTriggered) {
    let (trader, sid, inst, cid) = (
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
    );
    let ts = UnixNanos::from(1_000_000_000);
    let mut cache = Cache::default();
    cache.add_order(order, None, None, false).unwrap();
    cache
        .update_order(&OrderEventAny::Submitted(OrderSubmitted::new(
            trader,
            sid,
            inst,
            cid,
            account,
            UUID4::new(),
            ts,
            ts,
        )))
        .unwrap();
    cache
        .update_order(&OrderEventAny::Accepted(OrderAccepted::new(
            trader,
            sid,
            inst,
            cid,
            venue_id,
            account,
            UUID4::new(),
            ts,
            ts,
            false,
        )))
        .unwrap();
    let triggered = OrderTriggered::new(
        trader,
        sid,
        inst,
        cid,
        UUID4::new(),
        ts,
        ts,
        false,
        Some(venue_id),
        Some(account),
    );
    (cache, triggered)
}

#[test]
fn triggered_limit_preserves_both_sides_and_blocks_later_orders_and_amends() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let (exit, bid) = (OrderSide::Sell, OrderSide::Buy);
    let qty = Quantity::from("0.01");
    let cid = ClientOrderId::from("STOP");
    let limit = Price::from("49994");
    let stop = make_trigger_order(
        &ctx,
        cid,
        exit,
        qty,
        (Price::from("49995"), Some(limit), true),
        true,
        None,
    );
    let pending = risk_for(&stop, limit, qty.as_decimal() * limit.as_decimal(), false);
    let contra = |name: &str, price: &str| {
        let px = Price::from(price);
        let order = make_limit_order(
            &ctx,
            ClientOrderId::from(name),
            bid,
            qty,
            px,
            (TimeInForce::Gtc, false, false),
            None,
        );
        risk_for(&order, px, qty.as_decimal() * px.as_decimal(), true)
    };
    let (mut cache, event) = accepted_conditional_order(stop);
    let gate = LiveRiskSupervisor::in_memory();
    let existing = contra("B1", "49995");
    gate.admit(std::slice::from_ref(&existing)).unwrap();
    gate.admit(&[pending]).unwrap();
    assert!(!gate.close_reservations(inst.id(), exit)[0].is_resting_limit);
    gate.admit(&[contra("B2", "49994")]).unwrap();
    gate.release(&ClientOrderId::from("B2"));
    gate.admit_amend(&cid, Some(Price::from("49993")), None, None)
        .unwrap();
    gate.reject_amend(&cid, None);
    // A pending retreat cannot hide the actual limit when the stop triggers.
    gate.admit_amend(&cid, Some(Price::from("49999")), None, None)
        .unwrap();
    cache
        .update_order(&OrderEventAny::Triggered(event))
        .unwrap();
    gate.on_order_triggered(&cache, &event, None);
    gate.on_order_triggered(&cache, &event, None);
    assert_eq!(
        gate.admit(&[contra("B3", "49994")]).unwrap_err().code,
        "self_trade_prevented"
    );
    gate.reject_amend(&cid, None);
    for (side, id, px) in [
        (bid, existing.client_order_id, existing.price),
        (exit, cid, limit),
    ] {
        let open = gate.close_reservations(inst.id(), side);
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].client_order_id, id);
        assert_eq!(open[0].price, px);
        assert!(open[0].is_resting_limit);
    }
    assert_eq!(
        gate.status().total_open_notional,
        existing.notional.unwrap()
    );
    assert_eq!(
        gate.admit_amend(&cid, Some(existing.price), None, None)
            .unwrap_err()
            .code,
        "self_trade_prevented"
    );
    let safe = contra("B4", "49992");
    gate.admit(std::slice::from_ref(&safe)).unwrap();
    assert_eq!(
        gate.admit_amend(&safe.client_order_id, Some(limit), None, None)
            .unwrap_err()
            .code,
        "self_trade_prevented"
    );
    cache
        .update_order(&OrderEventAny::Canceled(OrderCanceled::new(
            event.trader_id,
            event.strategy_id,
            event.instrument_id,
            cid,
            UUID4::new(),
            event.ts_event,
            event.ts_init,
            false,
            event.venue_order_id,
            event.account_id,
            None,
        )))
        .unwrap();
    gate.on_order_canceled(&cid);
    gate.on_order_triggered(&cache, &event, None);
    assert!(gate.close_reservations(inst.id(), exit).is_empty());
    gate.admit_amend(&safe.client_order_id, Some(limit), None, None)
        .unwrap();
}

#[test]
fn stop_market_budget_survives_account_sync_and_partial_fills() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let venue = inst.id().venue;
    for (side, cents, cap) in [
        (OrderSide::Sell, 100010, 99506),
        (OrderSide::Buy, 100510, 100510),
    ] {
        let PlannedSubmission::Single {
            order,
            params,
            risk,
        } = plan_trigger(
            &ctx,
            side,
            Some(Amount::Base(Decimal::new(1, 2))),
            (100006.into(), None, true),
            false,
            None,
            None,
        )
        .unwrap()
        else {
            panic!("single stop expected")
        };
        let cid = order.client_order_id();
        assert_eq!(
            approved_order_price(params.as_ref(), cid.as_str()),
            Some(cap.into())
        );
        let budget = Decimal::new(cents, 2);
        let (mut cache, event) = accepted_conditional_order(order);
        cache.add_instrument(inst.clone()).unwrap();
        let account = event.account_id.unwrap();
        let gate = LiveRiskSupervisor::in_memory_with_config(PersistedRiskConfig {
            max_account_exposure: Some(Decimal::new(150008, 2)),
            ..Default::default()
        })
        .unwrap();
        gate.admit(&risk).unwrap();
        let mut follow = risk[0].clone();
        follow.client_order_id = ClientOrderId::from("NEXT");
        follow.price = Price::from("50000");
        follow.notional = Some(500.into());
        let check = || {
            assert_eq!(gate.status().total_open_notional, budget);
            let err = gate.admit(std::slice::from_ref(&follow)).unwrap_err();
            assert_eq!(err.code, "risk_limit_exceeded");
            assert!(err.message.starts_with("Account exposure"));
        };
        check();
        gate.observe_accepted_order(&cache.order(&cid).unwrap())
            .unwrap();
        gate.sync_account_from_cache(&cache, &venue, &account)
            .unwrap();
        check();
        for ms in 1..=2 {
            gate.sync_verified_account(&cache, &venue, &account, ms, 10000.into(), &[])
                .unwrap();
            check();
        }
        let fill = partial_fill(&event, OrderType::StopMarket, side, Price::from("100006"));
        let streamed = LiveRiskSupervisor::in_memory();
        streamed.admit(&risk).unwrap();
        cache
            .update_order(&OrderEventAny::Filled(fill.clone()))
            .unwrap();
        gate.sync_account_from_cache(&cache, &venue, &account)
            .unwrap();
        assert_eq!(gate.status().total_open_notional, budget / Decimal::TWO);
        // The first callback may precede the account image or replay a
        // fill that was already included. Neither may reset the unit price.
        for view in [&gate, &streamed] {
            view.on_cached_fill(&cache, &fill);
            view.observe_accepted_order(&cache.order(&cid).unwrap())
                .unwrap();
            assert_eq!(view.status().total_open_notional, budget / Decimal::TWO);
            for ms in 3..=4 {
                view.sync_verified_account(&cache, &venue, &account, ms, 10000.into(), &[])
                    .unwrap();
                assert_eq!(view.status().total_open_notional, budget / Decimal::TWO);
            }
            view.release(&cid);
            assert_eq!(view.status().total_open_notional, Decimal::ZERO);
        }
    }
}

#[test]
fn a_reused_id_cannot_transfer_a_market_budget_to_a_different_order() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("REUSED");
    let qty = Quantity::from("0.01");
    let original = Price::from("100006");
    let buy = OrderSide::Buy;
    for (side, trigger, limit, stop, cents) in [
        (buy, "100006", None, true, 100010),
        (buy, "100006", None, false, 100010),
        (OrderSide::Sell, "100006", None, true, 100010),
        (buy, "99000", None, true, 99000),
        (buy, "100006", Some("99999"), true, 99999),
    ] {
        let order = make_trigger_order(&ctx, cid, buy, qty, (original, None, true), false, None);
        let gate = LiveRiskSupervisor::in_memory();
        gate.admit(&[risk_for(&order, original, Decimal::new(100510, 2), false)])
            .unwrap();
        let (cache, event) = accepted_conditional_order(order);
        let scope = (inst.id().venue, event.account_id.unwrap());
        gate.sync_account_from_cache(&cache, &scope.0, &scope.1)
            .unwrap();
        assert_eq!(gate.status().total_open_notional, Decimal::new(100510, 2));
        let replacement = make_trigger_order(
            &ctx,
            cid,
            side,
            qty,
            (Price::from(trigger), limit.map(Price::from), stop),
            false,
            None,
        );
        let (next, _) = accepted_conditional_order(replacement);
        gate.sync_account_from_cache(&next, &scope.0, &scope.1)
            .unwrap();
        assert_eq!(gate.status().total_open_notional, Decimal::new(cents, 2));
    }
}

#[test]
fn first_ack_binds_native_market_identity_and_replays_cannot_rebind_it() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("BOUND");
    let trigger = Price::from("100006");
    let order = make_trigger_order(
        &ctx,
        cid,
        OrderSide::Buy,
        Quantity::from("0.01"),
        (trigger, None, true),
        false,
        None,
    );
    let (cache, event) = accepted_conditional_order(order.clone());
    let account = event.account_id.unwrap();
    let venue_id = event.venue_order_id.unwrap();
    for (owner, oid, protection) in [
        (AccountId::from("HYPERLIQUID-002"), venue_id, None),
        (account, VenueOrderId::from("102"), None),
        (account, venue_id, Some(Price::from("99990"))),
    ] {
        let gate = LiveRiskSupervisor::in_memory();
        gate.admit(&[risk_for(&order, trigger, Decimal::new(100510, 2), false)])
            .unwrap();
        gate.observe_accepted_order(&cache.order(&cid).unwrap())
            .unwrap();
        let mut changed = order.clone();
        if let OrderAny::StopMarket(ref mut stop) = changed {
            stop.protection_price = protection;
        }
        let (next, _) = accepted_conditional_order_for(changed, owner, oid);
        gate.observe_accepted_order(&next.order(&cid).unwrap())
            .unwrap();
        assert_eq!(gate.status().total_open_notional, Decimal::new(100510, 2));
        gate.sync_account_from_cache(&next, &inst.id().venue, &owner)
            .unwrap();
        assert_eq!(gate.status().total_open_notional, Decimal::new(100010, 2));
    }
}

#[test]
fn cache_quantity_change_after_a_fill_does_not_consume_that_fill_again() {
    use nautilus_model::events::OrderUpdated;

    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("RESIZED-PARTIAL");
    let px = Price::from("100006");
    let order = make_trigger_order(
        &ctx,
        cid,
        OrderSide::Buy,
        Quantity::from("0.01"),
        (px, None, true),
        false,
        None,
    );
    let gate = LiveRiskSupervisor::in_memory();
    gate.admit(&[risk_for(&order, px, Decimal::new(100510, 2), false)])
        .unwrap();
    let (mut cache, event) = accepted_conditional_order(order);
    let fill = partial_fill(&event, OrderType::StopMarket, OrderSide::Buy, px);
    cache
        .update_order(&OrderEventAny::Filled(fill.clone()))
        .unwrap();
    gate.sync_from_cache(&cache);
    assert_eq!(gate.status().total_open_notional, Decimal::new(50255, 2));
    // Two outstanding quantity changes. The first reaches the cache
    // before its callback. Its smaller total is not another fill.
    for millis in [4, 7] {
        gate.admit_amend(&cid, None, Some(Decimal::new(millis, 3)), None)
            .unwrap();
    }
    let updated = OrderUpdated::new(
        event.trader_id,
        event.strategy_id,
        event.instrument_id,
        cid,
        Quantity::from("0.009"),
        UUID4::new(),
        event.ts_event,
        event.ts_init,
        false,
        event.venue_order_id,
        event.account_id,
        None,
        None,
        None,
        false,
    );
    cache
        .update_order(&OrderEventAny::Updated(updated))
        .unwrap();
    for _ in 0..2 {
        gate.sync_from_cache(&cache);
        assert_eq!(gate.status().total_open_notional, Decimal::new(70357, 2));
    }
}

#[test]
fn pending_market_quantity_converges_when_account_snapshot_precedes_fill() {
    use nautilus_model::{
        data::MarkPriceUpdate, enums::OmsType, identifiers::PositionId, position::Position,
    };
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("PENDING-FILL");
    let px = Price::from("100006");
    let side = OrderSide::Buy;
    let order = make_trigger_order(
        &ctx,
        cid,
        side,
        Quantity::from("0.01"),
        (px, None, true),
        false,
        None,
    );
    let proposal = risk_for(&order, px, Decimal::new(100510, 2), false);
    for (millis, peak, after_ack) in [(12, 70357, 70357), (8, 50255, 30153)] {
        for cache_first in [false, true] {
            for accept in [false, true] {
                let gate = LiveRiskSupervisor::in_memory_with_config(PersistedRiskConfig {
                    max_account_exposure: Some(Decimal::new(200008, 2)),
                    ..Default::default()
                })
                .unwrap();
                gate.admit(std::slice::from_ref(&proposal)).unwrap();
                let (mut cache, event) = accepted_conditional_order(order.clone());
                let account = event.account_id.unwrap();
                cache.add_instrument(inst.clone()).unwrap();
                gate.observe_accepted_order(&cache.order(&cid).unwrap())
                    .unwrap();
                gate.admit_amend(&cid, None, Some(Decimal::new(millis, 3)), None)
                    .unwrap();
                let command = UUID4::new();
                gate.bind_amend(&cid, command);
                let mut fill = partial_fill(&event, OrderType::StopMarket, side, px);
                fill.position_id = Some(PositionId::from("PARTIAL"));
                cache
                    .update_order(&OrderEventAny::Filled(fill.clone()))
                    .unwrap();
                cache
                    .add_position(&Position::new(&inst, fill.clone()), OmsType::Netting)
                    .unwrap();
                let mark = MarkPriceUpdate::new(inst.id(), px, fill.ts_event, fill.ts_init);
                let check = || {
                    assert_eq!(
                        gate.status().total_open_notional,
                        Decimal::new(peak, 2),
                        "amount={millis} cache_first={cache_first}"
                    );
                };
                if cache_first {
                    gate.sync_account_from_cache(&cache, &inst.id().venue, &account)
                        .unwrap();
                } else {
                    gate.on_cached_fill(&cache, &fill);
                }
                check();
                for ms in 1000..=1001 {
                    gate.sync_verified_account(
                        &cache,
                        &inst.id().venue,
                        &account,
                        ms,
                        10000.into(),
                        &[mark],
                    )
                    .unwrap();
                    gate.on_cached_fill(&cache, &fill);
                    check();
                }
                // Position 500.03 and the peak of both outcomes count exactly once.
                let mut follow = proposal.clone();
                follow.client_order_id = ClientOrderId::from("FOLLOW");
                let room = Decimal::new(200008 - 50003 - peak, 2);
                follow.price = Price::from("50000");
                follow.notional = Some(room + Decimal::new(1, 2));
                let err = gate.admit(std::slice::from_ref(&follow)).unwrap_err();
                assert!(err.message.starts_with("Account exposure"));
                for ntl in [750.into(), room] {
                    follow.notional = Some(ntl);
                    gate.admit(std::slice::from_ref(&follow)).unwrap();
                    gate.release(&follow.client_order_id);
                }
                if accept {
                    gate.on_order_updated(&cid, Some(command), None, None);
                } else {
                    gate.reject_amend(&cid, Some(command));
                }
                assert_eq!(
                    gate.status().total_open_notional,
                    Decimal::new(if accept { after_ack } else { 50255 }, 2)
                );
            }
        }
    }
}

#[test]
fn pending_quantity_uses_the_bound_unit_budget_until_a_price_change() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("RESIZE");
    let trigger = Price::from("100006");
    let side = OrderSide::Buy;
    let order = make_trigger_order(
        &ctx,
        cid,
        side,
        Quantity::from("0.01"),
        (trigger, None, true),
        false,
        None,
    );
    let proposal = risk_for(&order, trigger, Decimal::new(100510, 2), false);
    let larger = Decimal::new(12, 3);
    let capped = LiveRiskSupervisor::in_memory_with_config(PersistedRiskConfig {
        max_account_exposure: Some(Decimal::new(120611, 2)),
        ..Default::default()
    })
    .unwrap();
    capped.admit(std::slice::from_ref(&proposal)).unwrap();
    assert_eq!(
        capped
            .admit_amend(&cid, None, Some(larger), None)
            .unwrap_err()
            .code,
        "risk_limit_exceeded"
    );
    for accept in [true, false] {
        let (mut cache, event) = accepted_conditional_order(order.clone());
        let gate = LiveRiskSupervisor::in_memory();
        gate.admit(std::slice::from_ref(&proposal)).unwrap();
        gate.admit_amend(&cid, None, Some(larger), None).unwrap();
        let command = UUID4::new();
        gate.bind_amend(&cid, command);
        gate.observe_accepted_order(&cache.order(&cid).unwrap())
            .unwrap();
        gate.sync_from_cache(&cache);
        assert_eq!(gate.status().total_open_notional, Decimal::new(120612, 2));
        let fill = partial_fill(&event, OrderType::StopMarket, side, trigger);
        cache
            .update_order(&OrderEventAny::Filled(fill.clone()))
            .unwrap();
        gate.on_cached_fill(&cache, &fill);
        gate.on_cached_fill(&cache, &fill);
        gate.sync_from_cache(&cache);
        assert_eq!(gate.status().total_open_notional, Decimal::new(70357, 2));
        if accept {
            gate.on_order_updated(&cid, Some(command), None, None);
        } else {
            gate.reject_amend(&cid, Some(command));
        }
        let leaves = Decimal::new(if accept { 7 } else { 5 }, 3);
        assert_eq!(
            gate.status().total_open_notional,
            leaves * Decimal::from(100510)
        );
        let lower = Price::from("99999");
        gate.admit_amend(&cid, Some(lower), None, None).unwrap();
        gate.on_order_updated(&cid, None, Some(lower), None);
        assert_eq!(
            gate.status().total_open_notional,
            leaves * lower.as_decimal()
        );
        gate.on_order_updated(&cid, None, Some(trigger), None);
        assert_eq!(
            gate.status().total_open_notional,
            leaves * trigger.as_decimal()
        );
    }
}

#[test]
fn cold_stop_market_uses_observable_prices_without_assuming_original_slippage() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("COLD");
    for (side, protection, cents) in [
        (OrderSide::Buy, None, 100010),
        (OrderSide::Sell, None, 100010),
        (OrderSide::Buy, Some("100510"), 100510),
        (OrderSide::Sell, Some("99506"), 100010),
    ] {
        let mut order = make_trigger_order(
            &ctx,
            cid,
            side,
            Quantity::from("0.01"),
            (Price::from("100006"), None, true),
            false,
            None,
        );
        if let OrderAny::StopMarket(ref mut stop) = order {
            stop.protection_price = protection.map(Price::from);
        }
        let (mut cache, event) = accepted_conditional_order(order);
        cache.add_instrument(inst.clone()).unwrap();
        let cold = LiveRiskSupervisor::in_memory();
        let external = LiveRiskSupervisor::in_memory();
        for _ in 0..2 {
            cold.sync_account_from_cache(&cache, &inst.id().venue, &event.account_id.unwrap())
                .unwrap();
            external
                .observe_accepted_order(&cache.order(&cid).unwrap())
                .unwrap();
            for gate in [&cold, &external] {
                assert_eq!(gate.status().total_open_notional, Decimal::new(cents, 2));
                assert!(!gate.close_reservations(inst.id(), side)[0].is_resting_limit);
            }
        }
    }
}

#[test]
fn partial_fill_and_trigger_ordering_agree_with_rebuild() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("STOP");
    let limit = Price::from("48999");
    let qty = Quantity::from("0.01");
    let bid = make_limit_order(
        &ctx,
        ClientOrderId::from("BID"),
        OrderSide::Buy,
        qty,
        limit,
        (TimeInForce::Gtc, false, false),
        None,
    );
    let contra = risk_for(&bid, limit, qty.as_decimal() * limit.as_decimal(), true);
    for global in [false, true] {
        for pending in [None, Some(false), Some(true)] {
            for fill_first in [true, false] {
                let order = make_trigger_order(
                    &ctx,
                    cid,
                    OrderSide::Sell,
                    qty,
                    (Price::from("49000"), Some(limit), true),
                    true,
                    None,
                );
                let (mut cache, event) = accepted_conditional_order(order);
                let gate = LiveRiskSupervisor::in_memory();
                gate.set_global_event_sync(global);
                gate.sync_from_cache(&cache);
                let account = event.account_id.unwrap();
                let scope = global.then_some((inst.id().venue, account));
                if !fill_first {
                    cache
                        .update_order(&OrderEventAny::Triggered(event))
                        .unwrap();
                    gate.on_order_triggered(&cache, &event, scope);
                }
                let ts = event.ts_event;
                if let Some(cancel) = pending {
                    let native = if cancel {
                        OrderEventAny::PendingCancel(OrderPendingCancel::new(
                            ctx.trader_id,
                            ctx.strategy_id,
                            inst.id(),
                            cid,
                            Some(account),
                            UUID4::new(),
                            ts,
                            ts,
                            false,
                            event.venue_order_id,
                        ))
                    } else {
                        gate.admit_amend(&cid, Some(Price::from("49001")), None, None)
                            .unwrap();
                        OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
                            ctx.trader_id,
                            ctx.strategy_id,
                            inst.id(),
                            cid,
                            Some(account),
                            UUID4::new(),
                            ts,
                            ts,
                            false,
                            event.venue_order_id,
                        ))
                    };
                    cache.update_order(&native).unwrap();
                }
                let fill = partial_fill(&event, OrderType::StopLimit, OrderSide::Sell, limit);
                cache
                    .update_order(&OrderEventAny::Filled(fill.clone()))
                    .unwrap();
                gate.on_cached_fill(&cache, &fill);
                gate.on_cached_fill(&cache, &fill);
                let partial = gate.close_reservations(inst.id(), OrderSide::Sell);
                assert_eq!(partial[0].remaining_qty, Decimal::new(5, 3));
                assert!(partial[0].is_resting_limit);
                if fill_first {
                    // A pending update can still accept a trigger, whereas
                    // PartiallyFilled rejects it. Protection must already hold.
                    let late = cache.update_order(&OrderEventAny::Triggered(event));
                    if pending.is_none() {
                        assert!(late.is_err());
                    }
                    if late.is_ok() {
                        gate.on_order_triggered(&cache, &event, scope);
                    }
                }
                if pending == Some(false) {
                    gate.reject_amend(&cid, None);
                }
                let cold = LiveRiskSupervisor::in_memory();
                cold.sync_account_from_cache(&cache, &inst.id().venue, &account)
                    .unwrap();
                for view in [&gate, &cold] {
                    let open = view.close_reservations(inst.id(), OrderSide::Sell);
                    assert_eq!(open.len(), 1);
                    assert_eq!(open[0].remaining_qty, Decimal::new(5, 3));
                    assert!(open[0].is_resting_limit);
                    assert_eq!(open[0].price, limit);
                    assert_eq!(
                        view.admit(std::slice::from_ref(&contra)).unwrap_err().code,
                        "self_trade_prevented"
                    );
                }
                gate.release(&cid);
                gate.on_cached_fill(&cache, &fill);
                assert!(
                    gate.close_reservations(inst.id(), OrderSide::Sell)
                        .is_empty()
                );
            }
        }
    }
}

fn partial_fill(
    event: &OrderTriggered,
    kind: OrderType,
    side: OrderSide,
    price: Price,
) -> OrderFilled {
    OrderFilled::new(
        event.trader_id,
        event.strategy_id,
        event.instrument_id,
        event.client_order_id,
        event.venue_order_id.unwrap(),
        event.account_id.unwrap(),
        TradeId::from("PART"),
        side,
        kind,
        Quantity::from("0.005"),
        price,
        Currency::USDC(),
        LiquiditySide::Maker,
        UUID4::new(),
        event.ts_event,
        event.ts_init,
        false,
        None,
        None,
        None,
    )
}

#[test]
fn partial_fill_does_not_rest_an_ioc_fok_or_protected_stop_market() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("STOP");
    let limit = Price::from("48999");
    for tif in [TimeInForce::Gtc, TimeInForce::Ioc, TimeInForce::Fok] {
        let mut order = make_trigger_order(
            &ctx,
            cid,
            OrderSide::Sell,
            Quantity::from("0.01"),
            (
                Price::from("49000"),
                (tif != TimeInForce::Gtc).then_some(limit),
                true,
            ),
            true,
            None,
        );
        match &mut order {
            OrderAny::StopMarket(o) => o.protection_price = Some(limit),
            OrderAny::StopLimit(o) => o.time_in_force = tif,
            _ => unreachable!(),
        }
        let kind = order.order_type();
        let (mut cache, event) = accepted_conditional_order(order);
        let gate = LiveRiskSupervisor::in_memory();
        gate.sync_from_cache(&cache);
        let fill = partial_fill(&event, kind, OrderSide::Sell, limit);
        cache
            .update_order(&OrderEventAny::Filled(fill.clone()))
            .unwrap();
        gate.on_cached_fill(&cache, &fill);
        gate.sync_triggered_limits(&cache, inst.id(), &event.account_id.unwrap());
        assert!(!gate.close_reservations(inst.id(), OrderSide::Sell)[0].is_resting_limit);
        gate.sync_from_cache(&cache);
        assert!(!gate.close_reservations(inst.id(), OrderSide::Sell)[0].is_resting_limit);
    }
}

#[test]
fn replay_amend_observes_a_cache_trigger_even_without_a_callback() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let qty = Quantity::from("0.01");
    let limit = Price::from("49994");
    let exit = make_trigger_order(
        &ctx,
        ClientOrderId::from("STOP"),
        OrderSide::Sell,
        qty,
        (Price::from("49995"), Some(limit), true),
        true,
        None,
    );
    let (mut cache, event) = accepted_conditional_order(exit);
    let gate = LiveRiskSupervisor::in_memory();
    gate.sync_from_cache(&cache);
    let bid = ClientOrderId::from("BID");
    let px = Price::from("49992");
    let order = make_limit_order(
        &ctx,
        bid,
        OrderSide::Buy,
        qty,
        px,
        (TimeInForce::Gtc, false, false),
        None,
    );
    gate.admit(&[risk_for(
        &order,
        px,
        qty.as_decimal() * px.as_decimal(),
        true,
    )])
    .unwrap();
    cache.add_order(order, None, None, false).unwrap();
    cache
        .update_order(&OrderEventAny::Triggered(event))
        .unwrap();
    let legs = [(bid, Some(limit), None)];
    gate.check_strategy_amendments(&cache, ctx.strategy_id, inst.id(), None, &legs)
        .unwrap();
    assert_eq!(
        gate.admit_batch_amend(&legs, None).unwrap_err().code,
        "self_trade_prevented"
    );
    gate.admit_amend(&bid, Some(Price::from("49993")), None, None)
        .unwrap();
}

#[test]
fn cache_rebuild_only_indexes_triggered_resting_limits() {
    let inst = btc_inst();
    let ctx = market_context(&inst);
    let cid = ClientOrderId::from("EXIT");
    let side = OrderSide::Buy;
    let trigger = Price::from("50025");
    let limit = Price::from("50026");
    for (is_stop, px) in [(true, None), (true, Some(limit)), (false, Some(limit))] {
        let mut order = make_trigger_order(
            &ctx,
            cid,
            side,
            Quantity::from("0.01"),
            (trigger, px, is_stop),
            true,
            None,
        );
        if let OrderAny::StopMarket(ref mut stop) = order {
            stop.protection_price = Some(limit);
        }
        let (mut cache, event) = accepted_conditional_order(order);
        let gate = LiveRiskSupervisor::in_memory();
        gate.sync_from_cache(&cache);
        let external = LiveRiskSupervisor::in_memory();
        external
            .observe_accepted_order(&cache.order(&cid).unwrap())
            .unwrap();
        assert!(!external.close_reservations(inst.id(), side)[0].is_resting_limit);
        let dormant = gate.close_reservations(inst.id(), side);
        assert_eq!(dormant.len(), 1);
        assert!(!dormant[0].is_resting_limit);
        if px.is_none() {
            continue;
        }
        gate.admit_amend(&cid, Some(Price::from("50022")), None, None)
            .unwrap();
        cache
            .update_order(&OrderEventAny::Triggered(event))
            .unwrap();
        gate.sync_from_cache(&cache);
        gate.reject_amend(&cid, None);
        let cold = LiveRiskSupervisor::in_memory();
        let venue = inst.id().venue;
        let account = event.account_id.unwrap();
        cold.sync_account_from_cache(&cache, &venue, &account)
            .unwrap();
        let other = AccountId::from("HYPERLIQUID-002");
        external.on_order_triggered(&cache, &event, Some((venue, other)));
        external.on_order_triggered(&cache, &event, Some((Venue::from("OTHER"), account)));
        let scope = Some((venue, account));
        external.on_order_triggered(
            &cache,
            &OrderTriggered {
                account_id: Some(other),
                ..event
            },
            scope,
        );
        assert!(!external.close_reservations(inst.id(), side)[0].is_resting_limit);
        external.on_order_triggered(&cache, &event, scope);
        let version = || {
            external
                .state_version()
                .load(std::sync::atomic::Ordering::Acquire)
        };
        let promoted = version();
        external.on_order_triggered(&cache, &event, scope);
        assert_eq!(version(), promoted);
        let unsolicited = LiveRiskSupervisor::in_memory();
        unsolicited.on_order_triggered(&cache, &event, scope);
        for view in [&gate, &cold, &external, &unsolicited] {
            let open = view.close_reservations(inst.id(), side);
            assert_eq!(open.len(), 1);
            assert!(open[0].is_resting_limit);
            assert_eq!(open[0].price, limit);
        }
    }
}
