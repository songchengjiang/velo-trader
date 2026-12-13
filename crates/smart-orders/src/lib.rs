//! Pure, IO-free, runtime-free local smart-order algorithms (`Chase`, `Swarm`, `LocalTwap`).
//!
//! Shared identically across Live, Paper, and deterministic Replay with explicit timestamps
//! (`now_ms: u64`) and zero `tokio`, `rusqlite`, `v8`, or wall-clock dependencies.

pub mod prng;
pub mod slicer;
pub mod state;

pub use prng::{SplitMix64, derive_seed};
pub use slicer::{
    PlannedSlice, SmartOrderError, ceil_to_tick, exact_integer_steps, floor_to_tick,
    plan_integer_step_slices, plan_swarm_slices,
};
pub use state::{
    ChildOrderEvent, ChildOrderType, ChildTimeInForce, MarketQuote, SMART_ORDER_CHILD_PREFIX,
    ScheduledSlice, SmartOrderAction, SmartOrderAlgoState, SmartOrderKind, SmartOrderParams,
    SmartOrderParent, SmartOrderStatus, child_client_order_id,
};

#[cfg(test)]
mod tests {
    use nautilus_model::enums::OrderSide;
    use rust_decimal::Decimal;

    use super::*;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str_exact(s).unwrap()
    }

    fn base_params(
        parent_id: &str,
        side: OrderSide,
        total_qty: &str,
        price_bound: Option<&str>,
        deadline_ms: Option<u64>,
        seed: u64,
        now_ms: u64,
    ) -> SmartOrderParams {
        SmartOrderParams {
            parent_id: parent_id.to_owned(),
            account_id: "HYPERLIQUID-001".to_owned(),
            instrument_id: "BTC-USD-PERP.HYPERLIQUID".to_owned(),
            side,
            reduce_only: false,
            total_qty: dec(total_qty),
            size_increment: dec("0.001"),
            price_increment: dec("1"),
            deadline_ms,
            price_bound: price_bound.map(dec),
            owner_epoch: 1,
            run_epoch: 1,
            seed,
            now_ms,
        }
    }

    #[test]
    fn front_loaded_integer_step_slicing_exact_sum_and_invalid_rejections() {
        let slices = plan_integer_step_slices(dec("0.010"), dec("0.001"), 3).unwrap();
        assert_eq!(slices, vec![dec("0.004"), dec("0.003"), dec("0.003")]);
        let sum: Decimal = slices.iter().copied().sum();
        assert_eq!(sum, dec("0.010"));

        // Exact division
        let even = plan_integer_step_slices(dec("0.012"), dec("0.001"), 4).unwrap();
        assert_eq!(even, vec![dec("0.003"); 4]);

        // Reject zero slices, non-positive qty/increment, non-multiple qty, insufficient steps
        assert_eq!(
            plan_integer_step_slices(dec("0.010"), dec("0.001"), 0),
            Err(SmartOrderError::ZeroSlices)
        );
        assert!(matches!(
            plan_integer_step_slices(dec("0"), dec("0.001"), 2),
            Err(SmartOrderError::NonPositiveQuantity(_))
        ));
        assert!(matches!(
            plan_integer_step_slices(dec("-0.010"), dec("0.001"), 2),
            Err(SmartOrderError::NonPositiveQuantity(_))
        ));
        assert!(matches!(
            plan_integer_step_slices(dec("0.010"), dec("0"), 2),
            Err(SmartOrderError::NonPositiveSizeIncrement(_))
        ));
        assert!(matches!(
            plan_integer_step_slices(dec("0.0105"), dec("0.001"), 2),
            Err(SmartOrderError::QuantityNotMultipleOfStep { .. })
        ));
        assert_eq!(
            plan_integer_step_slices(dec("0.002"), dec("0.001"), 3),
            Err(SmartOrderError::InsufficientStepsForSlices {
                total_steps: 2,
                slices: 3
            })
        );
    }

    #[test]
    fn swarm_irregular_fixed_seed_is_deterministic_and_exact_sum() {
        let run1 = plan_swarm_slices(dec("0.100"), dec("0.001"), 7, 10_000, true, 424242).unwrap();
        let run2 = plan_swarm_slices(dec("0.100"), dec("0.001"), 7, 10_000, true, 424242).unwrap();
        let diff_seed =
            plan_swarm_slices(dec("0.100"), dec("0.001"), 7, 10_000, true, 999999).unwrap();

        assert_eq!(
            run1, run2,
            "same seed must produce identical irregular plan"
        );
        assert_ne!(run1, diff_seed, "different seeds must diverge");
        assert_eq!(run1.len(), 7);

        let sum: Decimal = run1.iter().map(|s| s.qty).sum();
        assert_eq!(sum, dec("0.100"));
        for slice in &run1 {
            assert!(slice.qty >= dec("0.001"), "every slice >= size_increment");
            assert!(slice.offset_ms <= 10_000);
        }
        for pair in run1.windows(2) {
            assert!(pair[0].offset_ms <= pair[1].offset_ms);
        }
        assert_eq!(run1[0].offset_ms, 0);
    }

    #[test]
    fn chase_clamps_strict_worst_price_bound_for_buy_and_sell() {
        let mut buy_chase = SmartOrderParent::new_chase(
            base_params(
                "ALGO-1",
                OrderSide::Buy,
                "0.010",
                Some("50000"),
                None,
                1,
                1000,
            ),
            1,
        )
        .unwrap();

        // Quote bid exceeds max buy bound (50100 > 50000) -> strictly clamped to 50000.
        let actions = buy_chase.on_tick(
            1000,
            Some(MarketQuote {
                bid: dec("50100"),
                ask: dec("50105"),
            }),
        );
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                order_type: ChildOrderType::Limit { price, .. },
                ..
            } => {
                assert!(client_order_id.starts_with(SMART_ORDER_CHILD_PREFIX));
                assert_eq!(*qty, dec("0.010"));
                assert_eq!(*price, dec("50000"));
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // Sell chase: quote ask drops below min sell bound (49800 < 50000) -> clamped to 50000.
        let mut sell_chase = SmartOrderParent::new_chase(
            base_params(
                "ALGO-2",
                OrderSide::Sell,
                "0.010",
                Some("50000"),
                None,
                2,
                1000,
            ),
            1,
        )
        .unwrap();
        let sell_actions = sell_chase.on_tick(
            1000,
            Some(MarketQuote {
                bid: dec("49790"),
                ask: dec("49800"),
            }),
        );
        assert_eq!(sell_actions.len(), 1);
        match &sell_actions[0] {
            SmartOrderAction::SubmitChild {
                order_type: ChildOrderType::Limit { price, .. },
                ..
            } => assert_eq!(*price, dec("50000")),
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn chase_enforces_cancel_confirm_and_fill_reconcile_before_repeg() {
        let mut chase = SmartOrderParent::new_chase(
            base_params(
                "ALGO-3",
                OrderSide::Buy,
                "0.010",
                Some("50200"),
                None,
                3,
                1000,
            ),
            1,
        )
        .unwrap();

        // Initial submit at bid 50000
        let a1 = chase.on_tick(
            1000,
            Some(MarketQuote {
                bid: dec("50000"),
                ask: dec("50010"),
            }),
        );
        let cid1 = match &a1[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                order_type: ChildOrderType::Limit { price, .. },
                ..
            } => {
                assert_eq!(*qty, dec("0.010"));
                assert_eq!(*price, dec("50000"));
                client_order_id.clone()
            }
            other => panic!("unexpected: {other:?}"),
        };

        // Bid rises to 50050 -> MUST emit CancelChild only (no concurrent SubmitChild!)
        let a2 = chase.on_tick(
            1100,
            Some(MarketQuote {
                bid: dec("50050"),
                ask: dec("50060"),
            }),
        );
        assert_eq!(
            a2,
            vec![SmartOrderAction::CancelChild {
                client_order_id: cid1.clone()
            }]
        );
        assert!(chase.awaiting_cancel_confirm);

        // Further quote updates while awaiting cancel confirm MUST emit ZERO actions!
        let a3 = chase.on_tick(
            1200,
            Some(MarketQuote {
                bid: dec("50080"),
                ask: dec("50090"),
            }),
        );
        assert!(
            a3.is_empty(),
            "must not emit replacement before cancel confirm"
        );

        // Cancel confirms with 0.004 partial fill that occurred while cancel was in flight!
        let a4 = chase.on_child_event(
            ChildOrderEvent::Canceled {
                client_order_id: cid1.clone(),
                cum_filled_qty: dec("0.004"),
                reason: None,
            },
            1250,
            Some(MarketQuote {
                bid: dec("50080"),
                ask: dec("50090"),
            }),
        );
        assert_eq!(chase.filled_qty, dec("0.004"));
        assert_eq!(chase.remaining_qty, dec("0.006"));
        assert_eq!(chase.filled_qty + chase.remaining_qty, chase.total_qty);

        // Now replacement SubmitChild is emitted for exact remaining 0.006 at 50080!
        assert_eq!(a4.len(), 1);
        match &a4[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                order_type: ChildOrderType::Limit { price, .. },
                ..
            } => {
                assert_ne!(client_order_id, &cid1);
                assert!(client_order_id.starts_with(SMART_ORDER_CHILD_PREFIX));
                assert_eq!(*qty, dec("0.006"));
                assert_eq!(*price, dec("50080"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn chase_fill_during_cancel_completes_with_zero_replacement_order() {
        let mut chase = SmartOrderParent::new_chase(
            base_params(
                "ALGO-4",
                OrderSide::Buy,
                "0.010",
                Some("50200"),
                None,
                4,
                1000,
            ),
            1,
        )
        .unwrap();

        let a1 = chase.on_tick(
            1000,
            Some(MarketQuote {
                bid: dec("50000"),
                ask: dec("50010"),
            }),
        );
        let cid1 = match &a1[0] {
            SmartOrderAction::SubmitChild {
                client_order_id, ..
            } => client_order_id.clone(),
            _ => unreachable!(),
        };

        // Trigger cancel for re-peg
        let cancel_actions = chase.on_tick(
            1100,
            Some(MarketQuote {
                bid: dec("50050"),
                ask: dec("50060"),
            }),
        );
        assert_eq!(cancel_actions.len(), 1);
        assert!(chase.awaiting_cancel_confirm);

        // Old child fills completely while cancel was in flight!
        let post_fill = chase.on_child_event(
            ChildOrderEvent::Filled {
                client_order_id: cid1,
                cum_filled_qty: dec("0.010"),
                is_closed: true,
            },
            1150,
            Some(MarketQuote {
                bid: dec("50050"),
                ask: dec("50060"),
            }),
        );
        assert!(
            post_fill.is_empty(),
            "completed fill during cancel must emit ZERO replacement orders"
        );
        assert_eq!(chase.status, SmartOrderStatus::Completed);
        assert_eq!(chase.filled_qty, dec("0.010"));
        assert_eq!(chase.remaining_qty, Decimal::ZERO);
        assert!(chase.active_child_id.is_none());
    }

    #[test]
    fn local_twap_restart_reschedules_over_remaining_time_without_burst_and_expires_past_deadline()
    {
        // 4 slices over 40_000ms starting at t=1_000 (deadline=41_000):
        // original schedule: 1_000, 11_000, 21_000, 31_000.
        let mut twap = SmartOrderParent::new_local_twap(
            base_params("ALGO-5", OrderSide::Buy, "0.010", None, None, 5, 1_000),
            4,
            40_000,
        )
        .unwrap();
        assert_eq!(twap.deadline_ms, Some(41_000));

        // Dispatch & fill slice 0 (0.003) at t=1_000.
        let s0 = twap.on_tick(1_000, None);
        assert_eq!(s0.len(), 1);
        let cid0 = match &s0[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                ..
            } => {
                assert_eq!(*qty, dec("0.003"));
                client_order_id.clone()
            }
            _ => unreachable!(),
        };
        let after_s0 = twap.on_child_event(
            ChildOrderEvent::Filled {
                client_order_id: cid0,
                cum_filled_qty: dec("0.003"),
                is_closed: true,
            },
            1_050,
            None,
        );
        assert!(after_s0.is_empty());
        assert_eq!(twap.remaining_qty, dec("0.007"));

        // Process crashes and restarts at t=32_000 (after slices 1, 2, 3 were all missed!).
        // Remaining time: 41_000 - 32_000 = 9_000ms for 3 remaining slices -> 32_000, 35_000, 38_000.
        twap.reschedule_local_twap_on_restart(32_000);
        assert_eq!(twap.status, SmartOrderStatus::Active);

        // At restart_ms = 32_000, ONLY ONE slice fires (no burst catch-up!).
        let r0 = twap.on_tick(32_000, None);
        assert_eq!(r0.len(), 1);
        let rcid0 = match &r0[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                ..
            } => {
                assert_eq!(*qty, dec("0.003")); // front-loaded 7 steps / 3 -> [3, 2, 2]
                client_order_id.clone()
            }
            _ => unreachable!(),
        };
        // Even if slice fills immediately at t=32_000, next slice is at t=35_000 -> ZERO burst!
        let burst_check = twap.on_child_event(
            ChildOrderEvent::Filled {
                client_order_id: rcid0,
                cum_filled_qty: dec("0.003"),
                is_closed: true,
            },
            32_000,
            None,
        );
        assert!(
            burst_check.is_empty(),
            "must NOT burst-emit missed historical slices at restart_ms"
        );
        assert!(twap.on_tick(34_999, None).is_empty());

        // At t=35_000, next slice fires!
        let r1 = twap.on_tick(35_000, None);
        assert_eq!(r1.len(), 1);
        assert!(matches!(
            &r1[0],
            SmartOrderAction::SubmitChild { qty, .. } if *qty == dec("0.002")
        ));

        // Past-deadline restart transitions cleanly to Expired with zero catch-up orders!
        let mut expired_twap = SmartOrderParent::new_local_twap(
            base_params("ALGO-6", OrderSide::Sell, "0.010", None, None, 6, 1_000),
            4,
            10_000,
        )
        .unwrap();
        expired_twap.reschedule_local_twap_on_restart(15_000);
        assert_eq!(expired_twap.status, SmartOrderStatus::Expired);
        assert!(expired_twap.on_tick(15_000, None).is_empty());
    }

    #[test]
    fn swarm_rollback_undispatched_submit_preserves_slice_across_pause_and_resume() {
        let mut swarm = SmartOrderParent::new_swarm(
            base_params(
                "ALGO-ROLLBACK",
                OrderSide::Buy,
                "0.010",
                None,
                None,
                42,
                1_000,
            ),
            3,
            3_000,
            false,
        )
        .unwrap();

        // Slice 0 emits at t=1_000 for 0.004, then hits a pause gate before wire dispatch.
        let a0 = swarm.on_tick(1_000, None);
        assert_eq!(a0.len(), 1);
        let cid0 = match &a0[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                ..
            } => {
                assert_eq!(*qty, dec("0.004"));
                client_order_id.clone()
            }
            other => panic!("unexpected: {other:?}"),
        };

        swarm.rollback_undispatched_submit(&cid0, 1_000);
        assert!(swarm.pause(1_000));
        assert!(swarm.active_child_id.is_none());
        assert_eq!(swarm.slice_index, 0);

        // Resuming MUST re-emit slice 0 (0.004) so total filled across all 3 slices equals exact 0.010!
        assert!(swarm.resume(1_500));
        let mut filled = Decimal::ZERO;
        let mut dispatched_slices = 0usize;
        for ts in [1_500u64, 2_500, 4_500] {
            let actions = swarm.on_tick(ts, None);
            assert_eq!(actions.len(), 1, "expected slice at ts={ts}");
            let (cid, qty) = match &actions[0] {
                SmartOrderAction::SubmitChild {
                    client_order_id,
                    qty,
                    ..
                } => (client_order_id.clone(), *qty),
                other => panic!("unexpected: {other:?}"),
            };
            filled += qty;
            dispatched_slices += 1;
            let _ = swarm.on_child_event(
                ChildOrderEvent::Filled {
                    client_order_id: cid,
                    cum_filled_qty: qty,
                    is_closed: true,
                },
                ts + 10,
                None,
            );
        }
        assert_eq!(dispatched_slices, 3);
        assert_eq!(filled, dec("0.010"));
        assert_eq!(swarm.status, SmartOrderStatus::Completed);
        assert_eq!(swarm.filled_qty, dec("0.010"));
        assert_eq!(swarm.remaining_qty, Decimal::ZERO);
    }

    #[test]
    fn reconcile_recovered_child_event_does_not_schedule_follow_up_slice() {
        let mut twap = SmartOrderParent::new_local_twap(
            base_params(
                "ALGO-REC-PURE",
                OrderSide::Buy,
                "0.009",
                None,
                None,
                11,
                100_000,
            ),
            3,
            30_000,
        )
        .unwrap();
        // Dispatch slice 0 (0.003) at t=100_000.
        let a0 = twap.on_tick(100_000, None);
        let cid0 = match &a0[0] {
            SmartOrderAction::SubmitChild {
                client_order_id, ..
            } => client_order_id.clone(),
            other => panic!("unexpected: {other:?}"),
        };
        assert_eq!(twap.active_child_id.as_deref(), Some(cid0.as_str()));

        // Restart at t=115_000 (AFTER slice 1 was due at 110_000, BEFORE deadline 130_000) with
        // slice 0 already Filled at the venue -> pure recovery reconciliation MUST NOT install
        // a phantom slice 1 into `active_child_id`!
        twap.reconcile_recovered_child_event(
            ChildOrderEvent::Filled {
                client_order_id: cid0,
                cum_filled_qty: dec("0.003"),
                is_closed: true,
            },
            115_000,
        );
        assert_eq!(twap.status, SmartOrderStatus::Active);
        assert_eq!(twap.filled_qty, dec("0.003"));
        assert_eq!(twap.remaining_qty, dec("0.006"));
        assert!(
            twap.active_child_id.is_none(),
            "recovery reconciliation must NOT install an unsent follow-up child"
        );

        // Reschedule remaining 0.006 over [115_000, 130_000) -> next tick dispatches cleanly!
        twap.reschedule_local_twap_on_restart(115_000);
        let a1 = twap.on_tick(115_000, None);
        assert_eq!(a1.len(), 1);
        assert!(matches!(
            &a1[0],
            SmartOrderAction::SubmitChild { qty, .. } if *qty == dec("0.003")
        ));
    }

    #[test]
    fn local_twap_restart_with_1ms_remaining_coalesces_and_never_bursts_same_ms() {
        // 4-slice LocalTwap over 40_000ms (deadline = 140_000ms). Slice 0 (0.003) fills at 100_000.
        let mut twap = SmartOrderParent::new_local_twap(
            base_params(
                "ALGO-SUBMS",
                OrderSide::Buy,
                "0.010",
                None,
                None,
                99,
                100_000,
            ),
            4,
            40_000,
        )
        .unwrap();
        let a0 = twap.on_tick(100_000, None);
        let cid0 = match &a0[0] {
            SmartOrderAction::SubmitChild {
                client_order_id, ..
            } => client_order_id.clone(),
            _ => unreachable!(),
        };
        assert!(
            twap.on_child_event(
                ChildOrderEvent::Filled {
                    client_order_id: cid0,
                    cum_filled_qty: dec("0.003"),
                    is_closed: true,
                },
                100_010,
                None,
            )
            .is_empty()
        );

        // Case A: Restart at deadline - 1ms (139_999ms) with 3 undispatched slices (0.007 left).
        // Must coalesce to 1 slice at 139_999ms; filling it at 139_999ms emits ZERO burst slices!
        let mut twap_1ms = twap.clone();
        twap_1ms.reschedule_local_twap_on_restart(139_999);
        let r0 = twap_1ms.on_tick(139_999, None);
        assert_eq!(r0.len(), 1);
        let (rcid, rqty) = match &r0[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                ..
            } => (client_order_id.clone(), *qty),
            _ => unreachable!(),
        };
        assert_eq!(rqty, dec("0.007"));
        let follow = twap_1ms.on_child_event(
            ChildOrderEvent::Filled {
                client_order_id: rcid,
                cum_filled_qty: dec("0.007"),
                is_closed: true,
            },
            139_999,
            None,
        );
        assert!(
            follow.is_empty(),
            "must NEVER burst a second slice at the same ms"
        );
        assert_eq!(twap_1ms.status, SmartOrderStatus::Completed);

        // Case B: Restart at deadline - 2ms (139_998ms) with 3 undispatched slices (0.007 left).
        // Must coalesce to 2 slices at strictly distinct timestamps [139_998, 139_999]!
        let mut twap_2ms = twap;
        twap_2ms.reschedule_local_twap_on_restart(139_998);
        let b0 = twap_2ms.on_tick(139_998, None);
        assert_eq!(b0.len(), 1);
        let (bcid0, bqty0) = match &b0[0] {
            SmartOrderAction::SubmitChild {
                client_order_id,
                qty,
                ..
            } => (client_order_id.clone(), *qty),
            _ => unreachable!(),
        };
        assert_eq!(bqty0, dec("0.004"));
        let same_ms = twap_2ms.on_child_event(
            ChildOrderEvent::Filled {
                client_order_id: bcid0,
                cum_filled_qty: dec("0.004"),
                is_closed: true,
            },
            139_998,
            None,
        );
        assert!(
            same_ms.is_empty(),
            "filling slice 0 at 139_998ms must NOT immediately emit slice 1 at 139_998ms"
        );
        let b1 = twap_2ms.on_tick(139_999, None);
        assert_eq!(b1.len(), 1);
        assert!(matches!(
            &b1[0],
            SmartOrderAction::SubmitChild { qty, .. } if *qty == dec("0.003")
        ));
    }

    #[test]
    fn owner_strategy_id_state_json_backward_compatibility() {
        // Manual smart orders omit `owner_strategy_id` in serialized `state_json`.
        let manual = SmartOrderParent::new_chase(
            base_params(
                "ALGO-MANUAL",
                OrderSide::Buy,
                "0.010",
                Some("50100"),
                None,
                7,
                1_000,
            ),
            1,
        )
        .unwrap();
        assert!(!manual.is_strategy_owned());
        let manual_json = serde_json::to_string(&manual).unwrap();
        assert!(
            !manual_json.contains("owner_strategy_id"),
            "manual state_json must omit owner_strategy_id for legacy compatibility: {manual_json}"
        );
        // Legacy rows without `owner_strategy_id` deserialize as manual (`None`).
        let legacy_decoded: SmartOrderParent = serde_json::from_str(&manual_json).unwrap();
        assert_eq!(legacy_decoded.owner_strategy_id, None);
        assert!(!legacy_decoded.is_strategy_owned());

        // Strategy-owned smart orders persist `owner_strategy_id` inside `state_json`.
        let strat_parent = manual.with_owner_strategy_id(Some("VELO-STRAT-alpha-1".to_owned()));
        assert!(strat_parent.is_strategy_owned());
        let strat_json = serde_json::to_string(&strat_parent).unwrap();
        assert!(strat_json.contains("\"owner_strategy_id\":\"VELO-STRAT-alpha-1\""));
        let decoded: SmartOrderParent = serde_json::from_str(&strat_json).unwrap();
        assert_eq!(
            decoded.owner_strategy_id.as_deref(),
            Some("VELO-STRAT-alpha-1")
        );
        assert!(decoded.is_strategy_owned());
    }
}
