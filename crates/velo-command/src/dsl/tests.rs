use super::*;

#[test]
fn replay_commands_keep_quoted_windows_paths_and_check_the_window() {
    let path = r"C:\Market Data\BTC L2.parquet";
    let command = compile(&format!(
        r#"replay input "{path}" from 1000 to 2000 speed 2.5"#
    ))
    .unwrap();
    assert_eq!(
        command.action,
        Action::Replay {
            command: ReplayCommand::Input {
                spec: ReplayInput {
                    path: path.into(),
                    from: 1000,
                    to: 2000,
                    speed: Decimal::new(25, 1)
                },
            }
        }
    );
    assert_eq!(
        compile("replay status --watch").unwrap().action,
        Action::Replay {
            command: ReplayCommand::Status { watch: true }
        }
    );
    assert!(compile(r#"replay input "btc.parquet" from 2000 to 1000 speed 1"#).is_err());
    assert!(compile(r#"replay input "btc.parquet" from 1000 to 2000 speed 0"#).is_err());
    assert!(compile("replay status --watch --watch").is_err());
    assert_eq!(
        compile("replay account balance USDC 12345.678901")
            .unwrap()
            .action,
        Action::Replay {
            command: ReplayCommand::Account {
                balance_usdc: Decimal::new(12_345_678_901, 6)
            }
        }
    );
    assert!(compile("replay account balance -1").is_err());
    assert!(compile("replay account position long 1 entry 40000").is_err());
}

#[test]
fn limit_and_cancel_keep_upstream_direction_and_identifier() {
    let parsed = compile("limit buy 500$ at 50000").unwrap();
    let Action::Limit {
        side,
        amount,
        price,
        ..
    } = parsed.action
    else {
        panic!("expected a limit order");
    };
    assert_eq!(side, OrderSide::Buy);
    assert_eq!(amount.unit, Unit::QuoteAmount);
    assert_eq!(amount.literal(), Some("500"));
    assert_eq!(price.unit, Unit::Price);
    assert_eq!(price.literal(), Some("50000"));
    assert!(parsed.dependencies.is_empty());
    assert_eq!(parsed.required_capabilities, [RequiredCapability::Trade]);

    for id in [
        "18446744073709551615",
        "0x00112233445566778899aabbccddeeff",
        "12345678-9abc-42ef-8012-abcdef012345",
    ] {
        let cancel = compile(&format!("cancel {id}")).unwrap();
        assert_eq!(cancel.action.kind(), ActionKind::Cancel);
        assert_eq!(
            cancel.action,
            Action::Cancel {
                order_id: ClientOrderId::from(id),
            },
        );
    }
}

#[test]
fn order_percentages_are_distinct_from_price_and_protection_percentages() {
    for (input, expected, reduce_only) in [
        ("buy 25% sl 5% tp 10%", "25", false),
        ("sell 50% reduce", "50", true),
        ("market sell .5% slippage 0.2%", ".5", false),
        ("limit buy 100% at 50000 tif alo", "100", false),
        ("stop buy 25% at 51000", "25", false),
        ("take sell 25% at 53000 limit 52900 reduce", "25", true),
        ("scale buy 25% into 4 from 40000 to 43000", "25", false),
        ("twap buy 30% over 5", "30", false),
        ("trailing sell 25% by 2% reduce", "25", true),
    ] {
        let command = compile(input).unwrap();
        let amount = match &command.action {
            Action::Market { amount, .. }
            | Action::Limit { amount, .. }
            | Action::Stop {
                amount: Some(amount),
                ..
            }
            | Action::Take { amount, .. }
            | Action::Scale { amount, .. }
            | Action::NativeTwap { amount, .. }
            | Action::TrailingStop { amount, .. } => amount,
            _ => panic!("expected an order amount in {input}"),
        };
        assert_eq!(amount.unit, Unit::Percent, "{input}");
        assert_eq!(amount.literal(), Some(expected), "{input}");
        assert_eq!(command.reduce_only, reduce_only, "{input}");
    }

    for input in [
        "buy 0%",
        "sell -25% reduce",
        "limit buy 100.01% at 50000",
        "stop sell 101% at 49000 reduce",
        "take buy 250% at 49000 limit 49100",
        "scale buy 0% into 4 from 40000 to 43000",
        "twap buy 101% over 5",
        "trailing sell 0% by 2%",
    ] {
        assert_eq!(
            compile(input).unwrap_err().code,
            "invalid_argument",
            "{input}"
        );
    }
    assert!(compile("swarm sell (25% * 2) into 4 irregular reduce").is_ok());
}

#[test]
fn entry_orders_accept_either_or_both_protection_prices_in_any_order() {
    for (input, stop_loss, take_profit) in [
        ("buy 500$ sl 49000", Some("49000"), None),
        ("sell 0.010 tp 49000", None, Some("49000")),
        (
            "market sell 0.010 tp 49000 sl 53000",
            Some("53000"),
            Some("49000"),
        ),
        (
            "limit buy 500$ at 50000 sl 49000 tp 53000",
            Some("49000"),
            Some("53000"),
        ),
        (
            "limit sell 0.010 at 50000 tp 49000 sl 53000",
            Some("53000"),
            Some("49000"),
        ),
    ] {
        let compiled = compile(input).unwrap();
        let (sl, tp) = match &compiled.action {
            Action::Market { sl, tp, .. } | Action::Limit { sl, tp, .. } => (sl, tp),
            _ => panic!("expected an entry order"),
        };
        assert_eq!(sl.as_ref().and_then(Expr::literal), stop_loss);
        assert_eq!(tp.as_ref().and_then(Expr::literal), take_profit);
        assert!(sl.iter().chain(tp).all(|price| price.unit == Unit::Price));
        assert_eq!(compiled.required_capabilities, [RequiredCapability::Trade]);
        assert!(!compiled.reduce_only);
    }
}

#[test]
fn sl_and_tp_encode_absolute_prices_and_percentages_in_their_respective_legs() {
    let price = |lit: &'static str| Some((Unit::Price, lit));
    let percent = |lit: &'static str| Some((Unit::Percent, lit));
    for (input, expected_sl, expected_tp) in [
        ("buy 500$ tp 4% sl 2.5%", percent("2.5"), percent("4")),
        ("sell 0.010 tp +4%", None, percent("4")),
        (
            "market sell 0.010 sl 1.50% tp 49000",
            percent("1.50"),
            price("49000"),
        ),
        (
            "limit sell 0.010 at 50000 tp 49000 sl .75%",
            percent(".75"),
            price("49000"),
        ),
        ("protect tp 4% sl 49000", price("49000"), percent("4")),
        ("protect sl 2.5% tp 4%", percent("2.5"), percent("4")),
        (
            "protect take 53000 stop 49000",
            price("49000"),
            price("53000"),
        ),
    ] {
        let compiled = compile(input).unwrap();
        let (sl, tp) = match &compiled.action {
            Action::Market { sl, tp, .. } | Action::Limit { sl, tp, .. } => {
                (sl.as_ref(), tp.as_ref())
            }
            Action::Protect { stop, take, .. } => (Some(stop), Some(take)),
            _ => panic!("expected an entry or protection command"),
        };
        assert_eq!(
            sl.map(|expr| (expr.unit, expr.literal().unwrap())),
            expected_sl
        );
        assert_eq!(
            tp.map(|expr| (expr.unit, expr.literal().unwrap())),
            expected_tp
        );
    }
}

#[test]
fn protection_requires_positive_percentages_and_one_modifier_per_leg() {
    for input in [
        "sell 0.010 sl -2%",
        "market buy 500$ tp 0.00%",
        "market buy 500$ tp -(2%)",
        "limit buy 500$ at 50000 sl 2% sl 49000",
        "protect tp 2% tp 53000 sl 49000",
        "protect sl 2% stop 49000 take 53000",
        "buy 500$ stop 49000 tp 2%",
    ] {
        assert_eq!(
            compile(input).unwrap_err().code,
            "invalid_argument",
            "{input}"
        );
    }
    for input in ["buy 500$ tp", "protect tp 4% sl", "protect sl 2%"] {
        assert_eq!(
            compile(input).unwrap_err().code,
            "incomplete_input",
            "{input}"
        );
        assert!(
            help_for_expression(input)
                .unwrap()
                .syntax
                .contains("tp <price|percent>")
        );
    }
    assert!(compile("buy 500$ gain 2%").is_err());
    assert!(compile("protect loss 2% gain 4%").is_err());
}

#[test]
fn attached_modifiers_require_prices_and_cannot_repeat_or_mix_with_legacy_stop() {
    for input in [
        "buy 500$ sl",
        "sell 0.010 tp",
        "market buy 500$ tp 53000 sl",
        "limit buy 500$ at 50000 sl 49000 tp",
    ] {
        assert_eq!(
            compile(input).unwrap_err().code,
            "incomplete_input",
            "{input}"
        );
        assert!(
            help_for_expression(input)
                .unwrap()
                .syntax
                .contains("sl <price|percent>")
        );
    }

    for input in [
        "buy 500$ sl 49000 sl 48000",
        "limit buy 500$ at 50000 tp 53000 tp 54000",
        "buy 500$ stop 49000 tp 53000",
        "buy 500$ sl 49000 stop 48000",
        "buy risk 100$ stop 49000 sl 48000",
        "buy risk 100$ tp 53000",
    ] {
        assert!(compile(input).is_err(), "{input}");
    }

    assert!(matches!(
        compile("buy 500$ stop 49000").unwrap().action,
        Action::Market {
            stop: Some(_),
            sl: None,
            tp: None,
            ..
        }
    ));
    assert!(matches!(
        compile("buy risk 100$ stop 49000").unwrap().action,
        Action::Market {
            risk: true,
            stop: Some(_),
            ..
        }
    ));
    assert!(matches!(
        compile("stop sell 0.010 at 49000").unwrap().action,
        Action::Stop { .. }
    ));
    assert!(matches!(
        compile("protect stop 49000 take 53000").unwrap().action,
        Action::Protect { .. }
    ));
}

#[test]
fn older_actions_decode_without_new_order_modifiers() {
    for input in [
        "buy 500$",
        "limit buy 500$ at 50000",
        "stop sell 0.010 at 49000",
        "amend 123456 at 50000",
    ] {
        let action = compile(input).unwrap().action;
        let wire = serde_json::to_value(&action).unwrap();
        for field in [
            "sl",
            "tp",
            "time_in_force",
            "post_only",
            "slippage_bps",
            "limit_price",
        ] {
            assert!(wire.get(field).is_none(), "{input}: {field}");
        }
        assert_eq!(serde_json::from_value::<Action>(wire).unwrap(), action);
    }
    let amend = serde_json::from_str::<Action>(r#"{"kind":"amend","order_id":"123456","price":{"unit":"price","value":{"kind":"number","decimal":"50000"}}}"#).unwrap();
    assert!(matches!(
        amend,
        Action::Amend {
            price: Some(_),
            amount: None,
            ..
        }
    ));
}

#[test]
fn limits_parse_time_in_force_alongside_entry_modifiers() {
    for (suffix, tif, post_only) in [
        ("", None, false),
        ("tif gtc", Some(TimeInForce::Gtc), false),
        ("tif ioc", Some(TimeInForce::Ioc), false),
        ("tif alo", Some(TimeInForce::Gtc), true),
    ] {
        let action = compile(&format!(
            "limit buy 0.010 at 50000 sl 49000 {suffix} tp 53000"
        ))
        .unwrap()
        .action;
        let Action::Limit {
            time_in_force,
            post_only: actual_post_only,
            sl,
            tp,
            ..
        } = action
        else {
            panic!("expected limit order");
        };
        assert_eq!(time_in_force, tif);
        assert_eq!(actual_post_only, post_only);
        assert_eq!(sl.as_ref().and_then(Expr::literal), Some("49000"));
        assert_eq!(tp.as_ref().and_then(Expr::literal), Some("53000"));
    }
    assert!(compile("limit buy 0.01 at 50000 tif fok").is_err());
    assert!(compile("limit buy 0.01 at 50000 tif gtc tif alo").is_err());
}

#[test]
fn market_slippage_keeps_exact_whole_basis_points() {
    for (expression, bps) in [
        ("buy 500$", None),
        ("buy 500$ slippage 0bps", Some(0)),
        ("sell 0.01 sl 51000 slippage 50.0bps tp 49000", Some(50)),
        ("market buy 500$ slippage .5000%", Some(50)),
        ("buy 500$ slippage .01%", Some(1)),
        ("buy 500$ slippage 100.000%", Some(10_000)),
        ("sell 0.01 slippage 10000bps", Some(10_000)),
    ] {
        let Action::Market { slippage_bps, .. } = compile(expression).unwrap().action else {
            panic!("expected market order");
        };
        assert_eq!(slippage_bps, bps, "{expression}");
    }

    for invalid in [
        "50",
        "-1bps",
        "0.1bps",
        "0.001%",
        "100.01%",
        "10001bps",
        "4294967296bps",
        "0bps slippage 50bps",
    ] {
        assert!(
            compile(&format!("buy 500$ slippage {invalid}")).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn stop_and_take_share_optional_trigger_limit_prices() {
    for (name, trigger, kind) in [
        ("stop", "49000", ActionKind::Stop),
        ("take", "53000", ActionKind::Take),
    ] {
        for (suffix, expected_limit) in [("", None), ("limit 50000", Some("50000"))] {
            let command =
                compile(&format!("{name} sell 0.010 at {trigger} {suffix} reduce")).unwrap();
            assert_eq!(command.action.kind(), kind);
            assert_eq!(command.required_capabilities, [RequiredCapability::Trade]);
            assert!(command.reduce_only);
            let (price, limit_price) = match &command.action {
                Action::Stop {
                    price, limit_price, ..
                }
                | Action::Take {
                    price, limit_price, ..
                } => (price, limit_price),
                _ => unreachable!(),
            };
            assert_eq!(price.literal(), Some(trigger));
            assert_eq!(limit_price.as_ref().and_then(Expr::literal), expected_limit);
        }
    }
    assert!(compile("take sell at 53000").is_err());
}

#[test]
fn cancel_all_and_amend_use_trade_capability() {
    let cancel = compile("cancel all").unwrap();
    assert_eq!(cancel.action, Action::CancelAll);
    assert_eq!(cancel.action.kind(), ActionKind::Cancel);
    assert_eq!(cancel.required_capabilities, [RequiredCapability::Trade]);
    assert!(compile("cancel all 123456").is_err());

    for id in ["18446744073709551615", "0x00112233445566778899aabbccddeeff"] {
        let amend = compile(&format!("amend {id} at 50000.5")).unwrap();
        let Action::Amend {
            order_id,
            price: Some(price),
            amount: None,
        } = amend.action
        else {
            panic!("expected amend");
        };
        assert_eq!(order_id, ClientOrderId::from(id));
        assert_eq!(price.unit, Unit::Price);
        assert_eq!(price.literal(), Some("50000.5"));
        assert_eq!(amend.required_capabilities, [RequiredCapability::Trade]);
    }
}

#[test]
fn trading_pause_commands_require_trade_access_and_accept_no_modifiers() {
    for (expression, action, kind) in [
        ("halt", Action::Halt, ActionKind::Halt),
        ("resume", Action::Resume, ActionKind::Resume),
    ] {
        let command = compile(expression).unwrap();
        assert_eq!(command.action, action);
        assert_eq!(command.action.kind(), kind);
        assert_eq!(command.required_capabilities, [RequiredCapability::Trade]);
        assert_eq!(help_for_expression(expression).unwrap().name, expression);
    }

    for expression in [
        "halt BTC",
        "resume reduce",
        "halt if $mid > 100",
        "resume --edge",
    ] {
        assert_eq!(compile(expression).unwrap_err().code, "invalid_syntax");
    }
}

#[test]
fn distinguishes_twap_cancellation_from_order_ids() {
    let cancel = compile("cancel twap 9007199254740993").unwrap();
    assert_eq!(
        cancel.action,
        Action::CancelTwap {
            twap_id: 9_007_199_254_740_993
        }
    );
    assert_eq!(cancel.action.kind(), ActionKind::Cancel);
    assert_eq!(cancel.required_capabilities, [RequiredCapability::Trade]);
    let query = compile("query twap").unwrap();
    assert!(matches!(query.action, Action::Query { target, .. } if target == "twap"));
    assert_eq!(query.required_capabilities, [RequiredCapability::Read]);
    assert_eq!(compile("cancel twap").unwrap_err().code, "incomplete_input");
    for expression in [
        "cancel twap 0",
        "cancel twap 12.0",
        "cancel twap 12%",
        "cancel twap 18446744073709551616",
        "cancel twap 12 34",
    ] {
        assert!(compile(expression).is_err(), "{expression}");
    }
}

#[test]
fn distinguishes_native_twap_from_simulated_slices() {
    let native = compile("twap buy 150$ over 30 randomize reduce").unwrap();
    let Action::NativeTwap {
        side,
        amount,
        minutes: 30,
        randomize: true,
    } = &native.action
    else {
        panic!("expected a native TWAP");
    };
    assert_eq!(*side, OrderSide::Buy);
    assert_eq!(amount.unit, Unit::QuoteAmount);
    assert_eq!(amount.literal(), Some("150"));
    assert!(native.reduce_only);
    assert_eq!(native.required_capabilities, [RequiredCapability::Trade]);

    let legacy = compile("twap buy 500$ into 4 over 60").unwrap();
    let serialized = serde_json::to_value(legacy).unwrap();
    assert_eq!(serialized["action"]["kind"], "twap");
    assert!(matches!(
        serde_json::from_value::<CompiledCommand>(serialized)
            .unwrap()
            .action,
        Action::Twap { .. }
    ));
    assert!(matches!(
        compile("twap buy 0.010 over 10080").unwrap().action,
        Action::NativeTwap {
            minutes: 10080,
            randomize: false,
            ..
        }
    ));

    for input in [
        "twap buy 150$ over 4",
        "twap buy 150$ over 10081",
        "twap buy 150$ over 5.5",
        "twap buy 150$ over 5%",
        "twap buy 0 over 5",
        "twap buy -0.01 over 5",
        "twap buy 150$ over 5 randomize randomize",
    ] {
        assert!(compile(input).is_err(), "{input}");
    }
    assert_eq!(
        compile("twap buy 150$ over").unwrap_err().code,
        "incomplete_input"
    );
}

#[test]
fn trailing_stop_accepts_price_distance_or_percentage_and_optional_activation() {
    let percent = compile("trailing sell 0.010 by 2.5% reduce").unwrap();
    let Action::TrailingStop {
        side: OrderSide::Sell,
        amount,
        retracement,
        activation_price: None,
    } = &percent.action
    else {
        panic!("expected a trailing stop");
    };
    assert_eq!(amount.unit, Unit::Quantity);
    assert_eq!(amount.literal(), Some("0.010"));
    assert_eq!(retracement.unit, Unit::Percent);
    assert_eq!(retracement.literal(), Some("2.5"));
    assert!(percent.reduce_only);
    assert_eq!(percent.required_capabilities, [RequiredCapability::Trade]);

    let absolute = compile("trailing buy 200$ by 500 activate 52000").unwrap();
    let Action::TrailingStop {
        side: OrderSide::Buy,
        amount,
        retracement,
        activation_price: Some(activation),
    } = &absolute.action
    else {
        panic!("expected an activated trailing stop");
    };
    assert_eq!(amount.unit, Unit::QuoteAmount);
    assert_eq!(retracement.unit, Unit::Price);
    assert_eq!(retracement.literal(), Some("500"));
    assert_eq!(activation.unit, Unit::Price);
    assert_eq!(activation.literal(), Some("52000"));
    assert!(!absolute.reduce_only);

    for input in [
        "trailing buy 0.010 by 0",
        "trailing buy 0.010 by -2%",
        "trailing buy 0.010 by 20bps",
        "trailing buy 0.010 by $mid",
        "trailing buy 0.010 by 2% activate 0",
        "trailing buy 0.010 by 2% activate 5%",
    ] {
        assert!(compile(input).is_err(), "{input}");
    }
    assert_eq!(
        compile("trailing sell 0.010 by 2% activate")
            .unwrap_err()
            .code,
        "incomplete_input"
    );
}

#[test]
fn amend_accepts_either_change_and_both_orders_of_modifiers() {
    let amend_size = compile("amend 123456 size 0.01000").unwrap();
    let Action::Amend {
        price: None,
        amount: Some(amount),
        ..
    } = amend_size.action
    else {
        panic!("expected size-only amend");
    };
    assert_eq!(amount.unit, Unit::Quantity);
    assert_eq!(amount.literal(), Some("0.01000"));

    let both = compile("amend 123456 at 50000 size 0.01000").unwrap();
    assert_eq!(both, compile("amend 123456 size 0.01000 at 50000").unwrap());
    let Action::Amend {
        price: Some(price),
        amount: Some(amount),
        ..
    } = both.action
    else {
        panic!("expected price and size amend");
    };
    assert_eq!(price.literal(), Some("50000"));
    assert_eq!(amount.literal(), Some("0.01000"));

    for invalid in [
        "size 0",
        "size -0.01",
        "size 500$",
        "size 50%",
        "size 0.01 size 0.02",
        "at 50000 at 51000",
    ] {
        assert!(
            compile(&format!("amend 123456 {invalid}")).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn protect_uses_two_prices_and_is_reduce_only() {
    let protect = compile("protect stop 49000 take 53000").unwrap();
    assert_eq!(compile("protect sl 49000 tp 53000").unwrap(), protect);
    let Action::Protect { amount, stop, take } = protect.action else {
        panic!("expected a protection pair");
    };
    assert!(amount.is_none());
    assert_eq!(stop.unit, Unit::Price);
    assert_eq!(take.unit, Unit::Price);
    assert_eq!(stop.literal(), Some("49000"));
    assert_eq!(take.literal(), Some("53000"));
    assert_eq!(protect.required_capabilities, [RequiredCapability::Trade]);
    assert!(protect.reduce_only);
    assert!(compile("protect stop 49000 take 2%").is_err());
}

#[test]
fn protect_accepts_a_fixed_positive_btc_quantity_before_the_canonical_legs() {
    let fixed = compile("protect 0.01000 tp 10% sl 49000").unwrap();
    let Action::Protect {
        amount: Some(amount),
        stop,
        take,
    } = fixed.action
    else {
        panic!("expected fixed-size protection");
    };
    assert_eq!(amount.unit, Unit::Quantity);
    assert_eq!(amount.literal(), Some("0.01000"));
    assert_eq!(take.unit, Unit::Percent);
    assert_eq!(take.literal(), Some("10"));
    assert_eq!(stop.literal(), Some("49000"));
    assert!(fixed.reduce_only);

    for expression in [
        "protect 0 sl 5% tp 10%",
        "protect -0.01 sl 5% tp 10%",
        "protect 0.01$ sl 5% tp 10%",
        "protect 0.01 + 0.02 sl 5% tp 10%",
        "protect sl 5% tp 10% 0.01",
        "protect 0.01 stop 49000 take 53000",
    ] {
        assert!(compile(expression).is_err(), "{expression}");
    }
}

#[test]
fn protect_accepts_a_position_percentage_separate_from_trigger_percentages() {
    for amount in ["25", ".25", "100", "000100.000"] {
        let command = compile(&format!("protect {amount}% tp 10% sl 5%")).unwrap();
        let Action::Protect {
            amount: Some(size),
            stop,
            take,
        } = &command.action
        else {
            panic!("expected percentage-sized protection");
        };
        assert_eq!(size.unit, Unit::Percent);
        assert_eq!(size.literal(), Some(amount));
        assert_eq!(stop.literal(), Some("5"));
        assert_eq!(take.literal(), Some("10"));
        assert!(command.reduce_only);
    }

    for expression in [
        "protect 0% sl 5% tp 10%",
        "protect .00% sl 5% tp 10%",
        "protect -25% sl 5% tp 10%",
        "protect 101% sl 5% tp 10%",
        "protect 100.00000000000000001% sl 5% tp 10%",
        "protect 25% + 25% sl 5% tp 10%",
        "protect 25% stop 49000 take 53000",
    ] {
        assert!(compile(expression).is_err(), "{expression}");
    }
}

#[test]
fn protect_actions_roundtrip_with_and_without_a_position_percentage() {
    let action = compile("protect sl 49000 tp 53000").unwrap().action;
    let wire = serde_json::to_value(&action).unwrap();
    assert!(wire.get("amount").is_none());
    assert_eq!(serde_json::from_value::<Action>(wire).unwrap(), action);

    let action = compile("protect 25% sl 5% tp 10%").unwrap().action;
    let wire = serde_json::to_value(&action).unwrap();
    assert_eq!(wire["amount"]["unit"], "percent");
    assert_eq!(serde_json::from_value::<Action>(wire).unwrap(), action);
}

#[test]
fn native_twap_help_and_strategy_sdk_explain_execution_price_limits() {
    let help = help_for_expression("twap").unwrap();
    let sdk = include_str!("../../../../packages/strategy-sdk/index.ts");
    for text in [
        help.description,
        sdk,
        crate::protocol::NATIVE_TWAP_PRICE_NOTICE,
    ] {
        assert!(text.contains("twapOrder has no limit-price field"));
        assert!(text.contains("max_adverse_price_bps does not apply"));
        assert!(text.contains("LocalTwap"));
        assert!(text.contains("per-slice adverse-price protection"));
    }
    assert!(help.description.contains("into <slices>"));
    assert!(sdk.contains("ctx.trade.localTwap"));
    assert!(sdk.contains("readonly price_protection: string"));
}

#[test]
fn incomplete_order_expressions_have_contextual_help() {
    for (expression, command) in [
        ("cancel", "cancel"),
        ("amend", "amend"),
        ("amend 123456", "amend"),
        ("amend 123456 at", "amend"),
        ("amend 123456 size", "amend"),
        ("limit buy 0.01 at 50000 tif", "limit"),
        ("buy 500$ slippage", "buy"),
        ("stop sell 0.01 at 49000 limit", "stop"),
        ("take sell 0.01 at 53000 limit", "take"),
        ("protect", "protect"),
        ("protect stop", "protect"),
        ("protect stop 49000", "protect"),
        ("protect stop 49000 take", "protect"),
        ("protect sl 49000 tp", "protect"),
        ("protect 0.01", "protect"),
        ("protect 0.01 sl 5% tp", "protect"),
        ("protect 25%", "protect"),
        ("protect 25% tp 10% sl", "protect"),
        ("leverage", "leverage"),
        ("margin", "margin"),
        ("margin add", "margin"),
        ("query fills from", "query"),
        ("query funding from 1735689600000 to", "query"),
    ] {
        assert_eq!(compile(expression).unwrap_err().code, "incomplete_input");
        assert_eq!(help_for_expression(expression).unwrap().name, command);
    }
}

#[test]
fn queries_fills_funding_history_leverage_and_risk_as_read_only() {
    for target in ["fills", "funding", "history", "leverage", "risk"] {
        let parsed = compile(&format!("query {target}")).unwrap();
        assert_eq!(
            parsed.action,
            Action::Query {
                target: target.into(),
                instrument: None,
                order_id: None,
                start_ms: None,
                end_ms: None,
                page: None,
            },
        );
        assert_eq!(parsed.required_capabilities, [RequiredCapability::Read]);
    }
}

#[test]
fn parses_explicit_market_scopes_for_account_queries() {
    for target in [
        "balance",
        "balances",
        "positions",
        "orders",
        "history",
        "fills",
    ] {
        let parsed = compile(&format!("query {target} for bTc")).unwrap();
        assert_eq!(
            parsed.action,
            Action::Query {
                target: target.into(),
                instrument: Some("bTc".into()),
                order_id: None,
                start_ms: None,
                end_ms: None,
                page: None,
            }
        );
        assert_eq!(parsed.required_capabilities, [RequiredCapability::Read]);
    }

    for (expression, end_ms) in [
        ("query fills for @107 from 1735689600000", None),
        ("query fills from 1735689600000 for @107", None),
        (
            "query fills for @107 from 1735689600000 to 1735776000000",
            Some(1_735_776_000_000),
        ),
        (
            "query fills from 1735689600000 to 1735776000000 for @107",
            Some(1_735_776_000_000),
        ),
    ] {
        assert_eq!(
            compile(expression).unwrap().action,
            Action::Query {
                target: "fills".into(),
                instrument: Some("@107".into()),
                order_id: None,
                start_ms: Some(1_735_689_600_000),
                end_ms,
                page: None,
            },
            "{expression}"
        );
    }

    assert_eq!(
        compile("query order 0x00112233445566778899aabbccddeeff for dex:COIN")
            .unwrap()
            .action,
        Action::Query {
            target: "order".into(),
            instrument: Some("dex:COIN".into()),
            order_id: Some("0x00112233445566778899aabbccddeeff".into()),
            start_ms: None,
            end_ms: None,
            page: None,
        }
    );

    for expression in [
        "query orders for",
        "query order 123456 for",
        "query fills from 5 for",
    ] {
        assert_eq!(compile(expression).unwrap_err().code, "incomplete_input");
    }
    for expression in [
        "query quote for BTC",
        "query funding for BTC",
        "query history BTC",
        "query fills for BTC from 5 for ETH",
    ] {
        assert_eq!(
            compile(expression).unwrap_err().code,
            "invalid_syntax",
            "{expression}"
        );
    }
}

#[test]
fn funding_and_fill_queries_accept_positive_unix_millisecond_ranges() {
    for target in ["fills", "funding"] {
        for (suffix, expected_end_ms) in [
            ("", None),
            ("to 1735776000000", Some(1_735_776_000_000)),
            ("to 1735689600000", Some(1_735_689_600_000)),
        ] {
            let parsed = compile(&format!("query {target} from 1735689600000 {suffix}")).unwrap();
            assert_eq!(
                parsed.action,
                Action::Query {
                    target: target.into(),
                    instrument: None,
                    order_id: None,
                    start_ms: Some(1_735_689_600_000),
                    end_ms: expected_end_ms,
                    page: None,
                }
            );
            let wire = serde_json::to_value(&parsed.action).unwrap();
            assert_eq!(
                serde_json::from_value::<Action>(wire).unwrap(),
                parsed.action
            );
        }
    }

    for expression in [
        "query fills to 1735689600000",
        "query funding from 0",
        "query fills from -1",
        "query funding from 1.0",
        "query fills from 18446744073709551616",
        "query funding from 100 to 99",
        "query fills from 100 to 0",
        "query history from 1735689600000",
        "query leverage from 1735689600000",
        "query order 123456 from 1735689600000",
    ] {
        assert!(compile(expression).is_err(), "{expression}");
    }
}

#[test]
fn leverage_and_margin_settings_have_trade_capability() {
    for (input, action) in [
        (
            "leverage 10",
            Action::Leverage {
                leverage: 10,
                mode: None,
            },
        ),
        (
            "leverage 20 cross",
            Action::Leverage {
                leverage: 20,
                mode: Some(MarginMode::Cross),
            },
        ),
        (
            "leverage 5 isolated",
            Action::Leverage {
                leverage: 5,
                mode: Some(MarginMode::Isolated),
            },
        ),
        (
            "margin cross",
            Action::Margin {
                mode: MarginMode::Cross,
            },
        ),
        (
            "margin isolated",
            Action::Margin {
                mode: MarginMode::Isolated,
            },
        ),
    ] {
        let compiled = compile(input).unwrap();
        assert_eq!(compiled.action, action);
        assert_eq!(compiled.required_capabilities, [RequiredCapability::Trade]);
    }

    for (input, expected_add, expected_amount) in [
        ("margin add 50$", true, "50"),
        ("margin remove 0.25$", false, "0.25"),
    ] {
        let compiled = compile(input).unwrap();
        assert_eq!(compiled.action.kind(), ActionKind::Margin);
        let Action::IsolatedMargin { add, amount } = compiled.action else {
            panic!("expected isolated margin adjustment");
        };
        assert_eq!(add, expected_add);
        assert_eq!(amount.unit, Unit::QuoteAmount);
        assert_eq!(amount.literal(), Some(expected_amount));
        assert_eq!(compiled.required_capabilities, [RequiredCapability::Trade]);
    }

    for input in [
        "leverage 0",
        "leverage 1.5",
        "leverage 4294967296",
        "leverage 5 portfolio",
        "margin add 0$",
        "margin remove -10$",
        "margin add 50",
        "margin isolated add 50$",
    ] {
        assert!(compile(input).is_err(), "{input}");
    }
}

#[test]
fn order_scopes_preserve_trade_parameters_and_wire_compatibility() {
    for (order, symbol) in [
        ("buy 100$", "bTc"),
        ("sell 25% reduce", "ETH"),
        ("market buy 10%", "HYPE/USDC"),
        (
            "limit buy 100$ at 50000 tif alo sl 49000 tp 53000",
            "BTC-USD-PERP.HYPERLIQUID",
        ),
        ("stop sell 0.01 at 49000 limit 48900 reduce", "BTC"),
        ("take sell 50% at 53000 reduce", "BTC"),
        ("scale buy 0.02 into 4 from 40000 to 43000", "xyz:XYZ100"),
        ("twap buy 150$ over 15", "@107"),
        ("trailing sell 50% by 2% reduce", "BTC"),
        ("close", "ETH"),
        ("close all", "ETH"),
        ("close 25%", "ETH"),
        ("protect sl 2% tp 4%", "ETH"),
        ("amend 123456 at 50000", "BTC"),
        ("cancel 123456", "ETH"),
        ("cancel all", "BTC"),
        ("cancel twap 123456", "BTC"),
    ] {
        let scoped = compile(&format!("{order} for {symbol}")).unwrap();
        assert_eq!(scoped.instrument.as_deref(), Some(symbol), "{order}");
        assert!(scoped.action.supports_explicit_trade_instrument());
        assert_eq!(
            serde_json::from_value::<CompiledCommand>(serde_json::to_value(&scoped).unwrap())
                .unwrap(),
            scoped,
        );
        let unscoped = compile(order).unwrap();
        assert_eq!(
            CompiledCommand {
                instrument: None,
                ..scoped
            },
            unscoped
        );
        assert!(
            serde_json::to_value(unscoped)
                .unwrap()
                .get("instrument")
                .is_none()
        );
    }
}

#[test]
fn local_ledger_queries_keep_the_same_instrument_and_id_as_direct_queries() {
    for expression in ["order 1234 for BTC", "fills for BTC", "history for BTC"] {
        let mut local = compile(&format!("query ledger {expression}")).unwrap();
        let Action::Query { target, .. } = &mut local.action else {
            panic!("query")
        };
        *target = target.strip_prefix("ledger ").unwrap().to_owned();
        assert_eq!(
            local.action,
            compile(&format!("query {expression}")).unwrap().action
        );
    }
    assert!(compile("query ledger balance").is_err());
}

#[test]
fn order_scope_requires_one_symbol_and_leaves_query_scope_unchanged() {
    assert_eq!(
        compile("sell 25% for ETH reduce if $mid > 2000").unwrap(),
        compile("sell 25% reduce if $mid > 2000 for ETH").unwrap(),
    );
    for expression in ["buy 100$ for", "close for", "cancel all for"] {
        assert_eq!(compile(expression).unwrap_err().code, "incomplete_input");
        assert!(
            help_for_expression(expression)
                .unwrap()
                .syntax
                .contains("for <symbol>")
        );
    }
    for expression in [
        "buy 100$ for ETH for BTC",
        "close for ETH for BTC",
        "close for ETH if $mid > 2000",
        "halt for BTC",
        "use ETH for BTC",
        "query risk for BTC",
    ] {
        assert_eq!(
            compile(expression).unwrap_err().code,
            "invalid_syntax",
            "{expression}"
        );
    }
    let query = compile("query orders for ETH").unwrap();
    assert!(query.instrument.is_none());
    assert!(
        matches!(query.action, Action::Query { instrument: Some(symbol), .. } if symbol == "ETH")
    );
}

#[test]
fn close_accepts_full_btc_size_or_a_position_percentage() {
    let full = compile("close").unwrap();
    assert_eq!(full.action, Action::Close { amount: None });
    assert_eq!(full.required_capabilities, [RequiredCapability::Trade]);
    assert!(full.reduce_only);

    let partial = compile("close 0.01000").unwrap();
    assert!(partial.reduce_only);
    let Action::Close {
        amount: Some(amount),
    } = partial.action
    else {
        panic!("expected a partial close");
    };
    assert_eq!(amount.unit, Unit::Quantity);
    assert_eq!(amount.literal(), Some("0.01000"));

    let ratio = compile("close 25.5%").unwrap();
    assert!(ratio.reduce_only);
    let Action::Close {
        amount: Some(amount),
    } = ratio.action
    else {
        panic!("expected percentage-sized close");
    };
    assert_eq!(amount.unit, Unit::Percent);
    assert_eq!(amount.literal(), Some("25.5"));
    assert!(compile("close 100%").is_ok());

    for invalid in [
        "close 0.0",
        "close -0.01",
        "close 10$",
        "close 0%",
        "close -50%",
        "close 100.000000000000001%",
        "close $size",
        "close 0.01 + 0.02",
        "close 0.01 if $mid > 50000",
    ] {
        assert!(compile(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn close_all_is_reduce_only_and_accepts_one_optional_instrument() {
    for (expression, instrument) in [("close all", None), ("close all for eTh", Some("eTh"))] {
        let command = compile(expression).unwrap();
        assert_eq!(command.action, Action::CloseAll);
        assert_eq!(command.action.kind(), ActionKind::Close);
        assert_eq!(command.required_capabilities, [RequiredCapability::Trade]);
        assert_eq!(command.instrument.as_deref(), instrument);
        assert!(command.reduce_only);
    }
    assert_eq!(
        compile("close all for").unwrap_err().code,
        "incomplete_input"
    );
    for expression in ["close all 25%", "close 25% all", "close all --edge"] {
        assert_eq!(
            compile(expression).unwrap_err().code,
            "invalid_syntax",
            "{expression}"
        );
    }
}

#[test]
fn queries_single_orders_by_venue_id_or_client_order_id() {
    for id in ["18446744073709551615", "0x00112233445566778899aabbccddeeff"] {
        let parsed = compile(&format!("query order {id}")).unwrap();
        assert_eq!(
            parsed.action,
            Action::Query {
                target: "order".into(),
                instrument: None,
                order_id: Some(id.into()),
                start_ms: None,
                end_ms: None,
                page: None,
            },
        );
        assert_eq!(parsed.required_capabilities, [RequiredCapability::Read]);
    }
    assert!(compile("query order").is_err());
    for invalid in ["0x001122", "123.45", "18446744073709551616"] {
        assert!(compile(&format!("query order {invalid}")).is_err());
    }

    let legacy = serde_json::from_str::<Action>(r#"{"kind":"query","target":"quote"}"#).unwrap();
    assert_eq!(legacy, compile("query quote").unwrap().action);
}

#[test]
fn instrument_selection_preserves_venue_symbols() {
    for symbol in ["BTC", "dex:COIN", "@123", "#42", "TOKEN/QUOTE", "kPEPE"] {
        let command = compile(&format!("use {symbol}")).unwrap();
        assert_eq!(
            command.action,
            Action::Use {
                symbol: symbol.to_owned()
            }
        );
        assert_eq!(command.required_capabilities, [RequiredCapability::Read]);
    }
    assert_eq!(compile("use").unwrap_err().code, "incomplete_input");
    assert_eq!(help_for_expression("use").unwrap().name, "use");
    assert!(compile("use BTC ETH").is_err());
}

#[test]
fn only_instrument_lists_accept_a_positive_page() {
    for (input, target, expected_page) in [
        ("query instrument", "instrument", None),
        ("query instruments", "instruments", None),
        ("query instruments 2", "instruments", Some(2)),
    ] {
        let command = compile(input).unwrap();
        assert_eq!(
            command.action,
            Action::Query {
                target: target.into(),
                instrument: None,
                order_id: None,
                start_ms: None,
                end_ms: None,
                page: expected_page,
            }
        );
        assert_eq!(command.required_capabilities, [RequiredCapability::Read]);
    }
    for input in [
        "query instruments 0",
        "query instruments -2",
        "query instruments 2.5",
        "query instruments 4294967296",
        "query instruments 2 3",
        "query quote 2",
    ] {
        assert!(compile(input).is_err(), "{input}");
    }
}

#[test]
fn instrument_queries_accept_venue_symbols_and_full_instrument_ids() {
    for symbol in [
        "0g",
        "bTc",
        "DeX:Coin",
        "@123",
        "hype/uSdC",
        "eTh-Usd-Perp.Hyperliquid",
    ] {
        let command = compile(&format!("query instrument {symbol}")).unwrap();
        assert_eq!(
            command.action,
            Action::Query {
                target: "instrument".into(),
                instrument: Some(symbol.into()),
                order_id: None,
                start_ms: None,
                end_ms: None,
                page: None,
            }
        );
        assert_eq!(command.required_capabilities, [RequiredCapability::Read]);
        let wire = serde_json::to_value(&command.action).unwrap();
        assert_eq!(
            serde_json::from_value::<Action>(wire).unwrap(),
            command.action
        );
    }
    assert!(compile("query instrument BTC ETH").is_err());
    let current = compile("query instrument").unwrap().action;
    assert_eq!(
        serde_json::to_value(current).unwrap(),
        serde_json::json!({ "kind": "query", "target": "instrument" })
    );
}

#[test]
fn compiles_trading_examples_from_the_design_table() {
    let (_, rest) = include_str!("../../../../doc/velo_v2_0.md")
        .split_once("### 3.1 ")
        .unwrap();
    let (section, _) = rest.split_once("### 3.2 ").unwrap();
    let actions: Vec<_> = section
        .lines()
        .filter(|line| line.starts_with('|'))
        .flat_map(|line| line.split('`').skip(1).step_by(2))
        .filter_map(|example| example.strip_prefix("velo "))
        .map(|example| {
            compile(example)
                .unwrap_or_else(|error| panic!("{example}: {error}"))
                .action
                .kind()
        })
        .collect();
    assert_eq!(
        actions,
        [
            ActionKind::Scale,
            ActionKind::Stop,
            ActionKind::Limit,
            ActionKind::Market,
            ActionKind::Market,
            ActionKind::Chase,
            ActionKind::Swarm,
            ActionKind::Nuke,
        ]
    );
}

#[test]
fn buy_and_sell_work_for_each_order_form() {
    for (direction, expected_side) in [("buy", OrderSide::Buy), ("sell", OrderSide::Sell)] {
        for expression in [
            format!("{direction} 500$"),
            format!("market {direction} risk 500$ stop $click"),
            format!("limit {direction} 0.010 at +100"),
            format!("stop {direction} 0.010 at 50000"),
            format!("chase {direction} risk @risk_usd stop $click to @chase_bps"),
            format!("scale {direction} 10000$ into 10 from -100 to -1.2% cubic 0.25"),
            format!("swarm {direction} 100% into 40 irregular reduce"),
            format!("twap {direction} 500$ into 4 over 60"),
        ] {
            let compiled =
                compile(&expression).unwrap_or_else(|error| panic!("{expression}: {error}"));
            let side = match compiled.action {
                Action::Market { side, .. }
                | Action::Limit { side, .. }
                | Action::Stop { side, .. }
                | Action::Chase { side, .. }
                | Action::Scale { side, .. }
                | Action::Swarm { side, .. }
                | Action::Twap { side, .. } => side,
                action => panic!("{expression} compiled as {action:?}"),
            };
            assert_eq!(side, expected_side, "{expression}");
        }
    }
}

#[test]
fn reads_buttons_and_hotkeys_from_the_design_sample() {
    let (_, rest) = include_str!("../../../../doc/velo_v2_0.md")
        .split_once("### 4.3 ")
        .unwrap();
    let (sample, _) = rest.split_once("### 4.4 ").unwrap();
    let mut in_hotkeys = false;
    let mut compiled = Vec::new();

    for line in sample.lines() {
        if line == "hotkeys:" {
            in_hotkeys = true;
        } else if line.starts_with("```") {
            in_hotkeys = false;
        }
        let command = if in_hotkeys {
            line.split_once(": \"")
        } else {
            line.split_once("cmd: \"")
        };
        if let Some((_, quoted)) = command {
            let command = quoted.split_once('"').unwrap().0;
            compiled.push(compile(command).unwrap_or_else(|err| panic!("{command}: {err}")));
        }
    }

    assert_eq!(compiled.len(), 6);
    assert_eq!(compiled.iter().filter(|cmd| cmd.edge).count(), 2);
    for command in compiled {
        if let Action::Chase {
            risk, stop, amount, ..
        } = &command.action
        {
            assert!(*risk);
            assert_eq!(amount.unit, Unit::QuoteAmount);
            assert_eq!(stop.as_ref().unwrap().unit, Unit::Price);
            assert_eq!(command.dependencies, ["$click", "@chase_bps", "@risk_usd"]);
            assert!(
                command
                    .required_capabilities
                    .contains(&RequiredCapability::Algorithms)
            );
            assert_eq!(
                command
                    .required_capabilities
                    .contains(&RequiredCapability::Edge),
                command.edge
            );
        } else {
            assert_eq!(
                command.action,
                Action::Nuke {
                    all: true,
                    force_close_all: false,
                }
            );
            assert!(
                command
                    .required_capabilities
                    .contains(&RequiredCapability::Emergency)
            );
        }
    }
}

#[test]
fn arithmetic_and_conditions_preserve_precedence_and_units() {
    let parsed =
        compile("limit buy 500$ at $vwap-2*$spread if $funding < 0.01% and $spread_bps < 3bps")
            .unwrap();
    let Action::Limit { price, .. } = parsed.action else {
        panic!("expected a limit order");
    };
    assert_eq!(price.unit, Unit::Price);
    let Expression::Binary {
        op: BinaryOp::Subtract,
        right,
        ..
    } = price.value
    else {
        panic!("expected subtraction outside multiplication");
    };
    assert!(matches!(
        right.value,
        Expression::Binary {
            op: BinaryOp::Multiply,
            ..
        }
    ));
    let condition = parsed.condition.unwrap();
    assert_eq!(condition.unit, Unit::Boolean);
    assert!(matches!(
        condition.value,
        Expression::Binary {
            op: BinaryOp::And,
            ..
        }
    ));
    assert_eq!(
        parsed.dependencies,
        ["$funding", "$spread", "$spread_bps", "$vwap"]
    );

    let stop = compile("stop sell at $entry - 1.5 * $atr(14)").unwrap();
    assert_eq!(stop.dependencies, ["$atr(14)", "$entry"]);
    assert!(stop.reduce_only);
    let scale = compile("scale buy 10000$ into 10 from -100 to -1.2% cubic 0.25").unwrap();
    assert_eq!(scale.dependencies, ["$mid"]);
    let Action::Scale { from, to, .. } = scale.action else {
        panic!("expected scale")
    };
    assert!(matches!(from.value, Expression::RelativePrice { .. }));
    assert!(matches!(to.value, Expression::RelativePrice { .. }));
}

#[test]
fn rejects_incomplete_or_incompatible_expressions_with_offsets() {
    for text in [
        "if $spread_bps <",
        "limit buy 500$ at 50000 if $spread_bps <",
    ] {
        let error = compile(text).unwrap_err();
        assert_eq!(error.code, "incomplete_input");
        assert_eq!(error.offset, text.len());
    }

    let mismatched = "limit buy 500$ at 50000 if ($entry - $vwap) < 3bps";
    let error = compile(mismatched).unwrap_err();
    assert_eq!(error.code, "unit_mismatch");
    assert_eq!(error.offset, mismatched.find('<').unwrap());
    assert!(error.message.contains("Price"));
    assert!(error.message.contains("BasisPoints"));
    assert_eq!(
        compile("limit buy 500$ at ($spread / $entry)")
            .unwrap_err()
            .code,
        "unit_mismatch",
    );
    assert!(compile("limit buy 500$ at 5 * 10000").is_ok());

    assert_eq!(
        compile("stop sell at $atr(0)").unwrap_err().code,
        "invalid_argument"
    );
    assert_eq!(
        compile("limit buy 500$ at 50000 --bogus").unwrap_err().code,
        "invalid_syntax"
    );
    let deep = format!("limit buy 500$ at {}1{}", "(".repeat(40), ")".repeat(40));
    assert_eq!(compile(&deep).unwrap_err().code, "input_limit");
}

#[test]
fn parses_strategy_lifecycle_commands() {
    let target = "observe_btc".to_owned();
    for (input, command) in [
        (
            "strat start observe_btc for BTC",
            StrategyCommand::Start {
                launch: Default::default(),
                target: target.clone(),
                candle_interval: None,
            },
        ),
        (
            "strat pause *",
            StrategyCommand::Pause { target: "*".into() },
        ),
        (
            "strat resume observe_btc",
            StrategyCommand::Resume {
                target: target.clone(),
            },
        ),
        (
            "strat stop observe_btc",
            StrategyCommand::Stop {
                target: target.clone(),
            },
        ),
        (
            "strat status observe_btc",
            StrategyCommand::Status {
                target: Some(target),
            },
        ),
        ("strat status", StrategyCommand::Status { target: None }),
    ] {
        assert_eq!(compile(input).unwrap().action, Action::Strategy { command });
    }
    for input in ["strat resume", "strat stop"] {
        assert_eq!(compile(input).unwrap_err().code, "incomplete_input");
        assert_eq!(help_for_expression(input).unwrap().name, "strat");
    }
}

#[test]
fn strategy_lifecycle_accepts_run_ids_and_wildcards() {
    for target in ["14380-1796555430999770200", "*"] {
        for (verb, command) in [
            (
                "pause",
                StrategyCommand::Pause {
                    target: target.into(),
                },
            ),
            (
                "resume",
                StrategyCommand::Resume {
                    target: target.into(),
                },
            ),
            (
                "stop",
                StrategyCommand::Stop {
                    target: target.into(),
                },
            ),
            (
                "status",
                StrategyCommand::Status {
                    target: Some(target.into()),
                },
            ),
        ] {
            let input = format!("strat {verb} {target}");
            assert_eq!(
                compile(&input).unwrap().action,
                Action::Strategy { command },
                "{input}"
            );
        }
    }
}

#[test]
fn strategy_start_accepts_a_run_id_with_optional_instrument_override() {
    let run_id = "396-1796557780201546400";
    let plain = compile(&format!("strat start {run_id}")).unwrap();
    assert_eq!(
        plain.action,
        Action::Strategy {
            command: StrategyCommand::Start {
                launch: Default::default(),
                target: run_id.into(),
                candle_interval: None,
            },
        }
    );
    assert_eq!(plain.instrument, None);

    let scoped = compile(&format!("strat start {run_id} for btc")).unwrap();
    assert_eq!(scoped.action, plain.action);
    assert_eq!(scoped.instrument.as_deref(), Some("btc"));
}

#[test]
fn strategy_start_can_select_an_instrument() {
    assert_eq!(
        compile("strat start observe_btc").unwrap_err().code,
        "instrument_required"
    );
    let default = compile("strat start observe_btc for BTC").unwrap();
    for symbol in ["btc", "eTh", "HYPE/USDC", "ETH-USD-PERP.HYPERLIQUID"] {
        let scoped = compile(&format!("strat start observe_btc for {symbol}")).unwrap();
        assert_eq!(scoped.action, default.action);
        assert_eq!(scoped.instrument.as_deref(), Some(symbol));
    }

    let incomplete = "strat start observe_btc for";
    assert_eq!(compile(incomplete).unwrap_err().code, "incomplete_input");
    assert!(
        help_for_expression(incomplete)
            .unwrap()
            .syntax
            .contains("for <symbol>")
    );
    for input in [
        "strat start observe_btc for BTC for ETH",
        "strat stop observe_btc for BTC",
        "strat status observe_btc for BTC",
    ] {
        assert_eq!(
            compile(input).unwrap_err().code,
            "invalid_syntax",
            "{input}"
        );
    }
}

#[test]
fn strategy_start_accepts_one_case_sensitive_candle_interval_with_an_instrument() {
    for (input, period) in [
        ("strat start observe_btc candle 1m for HYPE/USDC", "1m"),
        ("strat start observe_btc for HYPE/USDC candle 1M", "1M"),
    ] {
        let compiled = compile(input).unwrap();
        assert_eq!(
            compiled.action,
            Action::Strategy {
                command: StrategyCommand::Start {
                    launch: Default::default(),
                    target: "observe_btc".into(),
                    candle_interval: Some(period.into()),
                },
            }
        );
        assert_eq!(compiled.instrument.as_deref(), Some("HYPE/USDC"));
    }

    let restart = compile("strat start 396-1796557780201546400 candle 2m").unwrap();
    assert_eq!(restart.instrument, None);
    assert_eq!(
        restart.action,
        Action::Strategy {
            command: StrategyCommand::Start {
                launch: Default::default(),
                target: "396-1796557780201546400".into(),
                candle_interval: Some("2m".into()),
            },
        }
    );
}

#[test]
fn strategy_start_candle_errors_preserve_contextual_help() {
    for input in [
        "strat start observe_btc candle",
        "strat start observe_btc for BTC candle 1",
    ] {
        assert_eq!(
            compile(input).unwrap_err().code,
            "incomplete_input",
            "{input}"
        );
        assert!(
            help_for_expression(input)
                .unwrap()
                .syntax
                .contains("[candle")
        );
    }
    for input in [
        "strat start observe_btc candle invalid",
        "strat start observe_btc candle 0m",
        "strat start observe_btc candle 1.5m",
        "strat start observe_btc candle 1H",
        "strat start observe_btc candle 1 m",
        "strat start observe_btc candle 1m 5m",
        "strat start observe_btc candle 1m,",
        "strat start observe_btc candle 1m,5m for BTC",
        "strat start observe_btc for BTC candle 1m, 5m",
        "strat start observe_btc candle 1m candle 5m",
    ] {
        assert_eq!(
            compile(input).unwrap_err().code,
            "invalid_candle_interval",
            "{input}"
        );
        assert_eq!(help_for_expression(input).unwrap().name, "strat");
    }
    assert_eq!(
        compile("strat stop observe_btc candle 1m")
            .unwrap_err()
            .code,
        "invalid_syntax"
    );
}

#[test]
fn strategy_start_without_candles_keeps_the_existing_wire_shape() {
    let wire = serde_json::json!({"operation": "start", "target": "observe_btc"});
    let command: StrategyCommand = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(
        command,
        StrategyCommand::Start {
            launch: Default::default(),
            target: "observe_btc".into(),
            candle_interval: None,
        }
    );
    assert_eq!(serde_json::to_value(command).unwrap(), wire);
}

#[test]
fn parses_strategy_parameters_and_reduction_flags() {
    let swarm = compile("swarm sell 100% into 40 irregular reduce").unwrap();
    assert_eq!(swarm.action.kind(), ActionKind::Swarm);
    assert!(swarm.reduce_only);
    let strategy = compile(
        r#"strat set hl_grid skew=0.35 qty=0.00000000123456789 enabled=true mode="maker" version 2"#,
    )
    .unwrap();
    assert!(strategy.dependencies.is_empty());
    let Action::Strategy {
        command:
            StrategyCommand::Set {
                target,
                parameters,
                expected_version,
            },
    } = strategy.action
    else {
        panic!("expected strategy parameter update");
    };
    assert_eq!(target, "hl_grid");
    assert_eq!(expected_version, Some(2));
    assert_eq!(parameters.len(), 4);
    assert_eq!(
        parameters[0],
        StrategyParameter {
            name: "skew".into(),
            value: StrategyArgValue::Number {
                value: "0.35".into()
            },
        }
    );
    assert_eq!(
        parameters[1],
        StrategyParameter {
            name: "qty".into(),
            value: StrategyArgValue::Number {
                value: "0.00000000123456789".into()
            },
        }
    );
    assert_eq!(
        parameters[2],
        StrategyParameter {
            name: "enabled".into(),
            value: StrategyArgValue::Boolean { value: true },
        }
    );
    assert_eq!(
        parameters[3],
        StrategyParameter {
            name: "mode".into(),
            value: StrategyArgValue::String {
                value: "maker".into()
            },
        }
    );
    // Exact decimal preservation when coerced for Decimal param type:
    assert_eq!(
        parameters[1]
            .value
            .to_json_value(Some(crate::strategy::StrategyParamType::Decimal)),
        serde_json::json!("0.00000000123456789")
    );

    // Run ID target + negative numbers + legacy @prefix still supported.
    let by_run_id = compile("strat set 14380-1796555430999770200 @skew=-0.25 levels=5").unwrap();
    let Action::Strategy {
        command:
            StrategyCommand::Set {
                target,
                parameters,
                expected_version,
            },
    } = by_run_id.action
    else {
        panic!("expected strategy set");
    };
    assert_eq!(target, "14380-1796555430999770200");
    assert_eq!(expected_version, None);
    assert_eq!(
        parameters[0],
        StrategyParameter {
            name: "skew".into(),
            value: StrategyArgValue::Number {
                value: "-0.25".into()
            },
        }
    );
    assert_eq!(
        parameters[1],
        StrategyParameter {
            name: "levels".into(),
            value: StrategyArgValue::Number { value: "5".into() },
        }
    );

    // Reject missing assignments, duplicates, invalid version, unit suffixes.
    for bad in [
        "strat set hl_grid",
        "strat set hl_grid version 1",
        "strat set hl_grid skew=1 skew=2",
        "strat set hl_grid skew=1 version 0",
        "strat set hl_grid skew=1 version 1 version 2",
        "strat set hl_grid max_inv=20000$",
    ] {
        assert!(compile(bad).is_err(), "{bad}");
    }
}

#[test]
fn parses_strategy_commands_cmd_handover_and_custom_shorthand() {
    assert_eq!(
        compile("strat commands").unwrap().action,
        Action::Strategy {
            command: StrategyCommand::Commands { target: None },
        }
    );
    assert_eq!(
        compile("strat commands 14380-1796555430999770200")
            .unwrap()
            .action,
        Action::Strategy {
            command: StrategyCommand::Commands {
                target: Some("14380-1796555430999770200".into()),
            },
        }
    );

    let cmd = compile(
        r#"strat cmd observe_btc rebalance size=0.05 force=true note="manual" version a1b2c3d4"#,
    )
    .unwrap();
    assert_eq!(
        cmd.action,
        Action::Strategy {
            command: StrategyCommand::InvokeCommand {
                target: "observe_btc".into(),
                command: "rebalance".into(),
                args: BTreeMap::from([
                    (
                        "size".into(),
                        StrategyArgValue::Number {
                            value: "0.05".into()
                        }
                    ),
                    ("force".into(), StrategyArgValue::Boolean { value: true }),
                    (
                        "note".into(),
                        StrategyArgValue::String {
                            value: "manual".into()
                        }
                    ),
                ]),
                expected_version: Some("a1b2c3d4".into()),
            },
        }
    );

    // Direct custom command shorthand
    let short = compile("rebalance size=0.05 force=false").unwrap();
    assert_eq!(short.action.kind(), ActionKind::CustomStrategyCommand);
    assert_eq!(
        short.action,
        Action::CustomStrategyCommand {
            command: "rebalance".into(),
            args: BTreeMap::from([
                (
                    "size".into(),
                    StrategyArgValue::Number {
                        value: "0.05".into()
                    }
                ),
                ("force".into(), StrategyArgValue::Boolean { value: false }),
            ]),
        }
    );

    // Reserved CLI keywords that are not DSL builtins must still fail as unknown_action.
    for reserved in [
        "help", "alias", "exit", "quit", "backtest", "bt", "opt", "status", "start",
    ] {
        assert_eq!(
            compile(reserved).unwrap_err().code,
            "unknown_action",
            "{reserved}"
        );
        assert!(
            compile(&format!("strat cmd s {reserved}")).is_err(),
            "{reserved}"
        );
    }

    // Handover with and without `for <symbol>`
    let ho1 = compile("handover observe_btc to trailing_atr_exit").unwrap();
    assert_eq!(
        ho1.action,
        Action::Handover {
            launch: Default::default(),
            from: "observe_btc".into(),
            to: "trailing_atr_exit".into(),
        }
    );
    assert_eq!(ho1.instrument, None);

    let ho2 = compile("handover 14380-1796555430999770200 to trailing_atr_exit for ETH").unwrap();
    assert_eq!(
        ho2.action,
        Action::Handover {
            launch: Default::default(),
            from: "14380-1796555430999770200".into(),
            to: "trailing_atr_exit".into(),
        }
    );
    assert_eq!(ho2.instrument.as_deref(), Some("ETH"));
}

#[test]
fn resolve_twap_parses_bind_and_dismiss_and_rejects_invalid_inputs() {
    let bind = compile("resolve twap 7 91001").unwrap();
    assert_eq!(
        bind.action,
        Action::ResolveTwap {
            attempt_seq: 7,
            twap_id: Some(91001),
        }
    );
    assert_eq!(bind.required_capabilities, [RequiredCapability::Trade]);
    let wire = serde_json::to_value(&bind.action).unwrap();
    assert_eq!(serde_json::from_value::<Action>(wire).unwrap(), bind.action);

    let dismiss = compile("resolve twap 3 none for BTC").unwrap();
    assert_eq!(
        dismiss.action,
        Action::ResolveTwap {
            attempt_seq: 3,
            twap_id: None,
        }
    );
    assert_eq!(dismiss.instrument.as_deref(), Some("BTC"));

    for bad in [
        "resolve",
        "resolve twap",
        "resolve twap 1",
        "resolve twap 0 91001",
        "resolve twap -1 91001",
        "resolve twap 1 0",
        "resolve twap 1 abc",
        "resolve order 1 91001",
    ] {
        assert!(compile(bad).is_err(), "{bad}");
    }
}

#[test]
fn connect_and_disconnect_parse_options_case_insensitively_and_reject_invalid_forms() {
    // Plain connect / disconnect (including case-insensitive verbs)
    for text in ["connect", "CONNECT", "Connect"] {
        let cmd = compile(text).unwrap_or_else(|err| panic!("{text}: {err}"));
        assert_eq!(
            cmd.action,
            Action::Connect {
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                ws_action_inflight: None,
            }
        );
        assert_eq!(cmd.required_capabilities, [RequiredCapability::Trade]);
        assert!(!cmd.edge && !cmd.reduce_only && cmd.condition.is_none());
        let wire = serde_json::to_value(&cmd.action).unwrap();
        assert_eq!(serde_json::from_value::<Action>(wire).unwrap(), cmd.action);
    }

    for text in ["disconnect", "DISCONNECT", "Disconnect"] {
        let cmd = compile(text).unwrap_or_else(|err| panic!("{text}: {err}"));
        assert_eq!(cmd.action, Action::Disconnect);
        assert_eq!(cmd.required_capabilities, [RequiredCapability::Trade]);
        assert!(!cmd.edge && !cmd.reduce_only && cmd.condition.is_none());
    }

    // All valid connect options (both bare decimals and quote `$` decimals)
    let full = compile("CONNECT max-notional 1000.50 max-exposure 5000$ max-account-exposure 12000$ max-adverse-bps 350 max-spread-bps 150 ws-inflight 64").unwrap();
    assert_eq!(
        full.action,
        Action::Connect {
            max_order_notional: Some("1000.50".parse().unwrap()),
            max_market_exposure: Some("5000".parse().unwrap()),
            max_account_exposure: Some("12000".parse().unwrap()),
            max_adverse_price_bps: Some(350),
            max_spread_bps: Some(150),
            clear_risk_limits: false,
            ws_action_inflight: Some(64),
        }
    );

    let cleared = compile("connect clear-risk-limits ws-inflight 100").unwrap();
    assert_eq!(
        cleared.action,
        Action::Connect {
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: true,
            ws_action_inflight: Some(100),
        }
    );

    let min_ws = compile("connect ws-inflight 1").unwrap();
    assert_eq!(
        min_ws.action,
        Action::Connect {
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            ws_action_inflight: Some(1),
        }
    );

    // Help lookup works case-insensitively for connect/disconnect
    assert_eq!(help_for_expression("connect").unwrap().name, "connect");
    assert_eq!(
        help_for_expression("CONNECT max-notional").unwrap().name,
        "connect"
    );
    assert_eq!(
        help_for_expression("DISCONNECT").unwrap().name,
        "disconnect"
    );

    // Reject conflicts, duplicates, out-of-range/invalid values, if/edge/reduce/for, and unknown tokens
    for bad in [
        "connect clear-risk-limits max-notional 100",
        "connect max-notional 100 clear-risk-limits",
        "connect max-exposure 500 clear-risk-limits",
        "connect clear-risk-limits max-exposure 500",
        "connect max-notional 100 max-notional 200",
        "connect max-exposure 500 max-exposure 600",
        "connect clear-risk-limits clear-risk-limits",
        "connect ws-inflight 10 ws-inflight 20",
        "connect max-notional",
        "connect max-notional 0",
        "connect max-notional -100",
        "connect max-notional 10%",
        "connect max-notional abc",
        "connect max-exposure 0",
        "connect ws-inflight",
        "connect ws-inflight 0",
        "connect ws-inflight 101",
        "connect ws-inflight 1.5",
        "connect ws-inflight -5",
        "connect if $spread_bps < 3bps",
        "connect --edge",
        "connect reduce",
        "connect for BTC",
        "connect bogus",
        "disconnect if $spread_bps < 3bps",
        "disconnect --edge",
        "disconnect reduce",
        "disconnect for BTC",
        "disconnect now",
    ] {
        assert!(compile(bad).is_err(), "expected error for {bad:?}");
    }
}

#[test]
fn nuke_parses_all_and_force_close_all_flags_and_rejects_duplicates() {
    let bare = compile("nuke").unwrap();
    assert_eq!(
        bare.action,
        Action::Nuke {
            all: false,
            force_close_all: false,
        }
    );
    assert_eq!(
        bare.required_capabilities,
        [RequiredCapability::Trade, RequiredCapability::Emergency]
    );

    let all_only = compile("nuke --all").unwrap();
    assert_eq!(
        all_only.action,
        Action::Nuke {
            all: true,
            force_close_all: false,
        }
    );

    let force_only = compile("nuke --force-close-all").unwrap();
    assert_eq!(
        force_only.action,
        Action::Nuke {
            all: false,
            force_close_all: true,
        }
    );

    let both = compile("nuke --all --force-close-all").unwrap();
    assert_eq!(
        both.action,
        Action::Nuke {
            all: true,
            force_close_all: true,
        }
    );

    let reversed = compile("nuke --force-close-all --all").unwrap();
    assert_eq!(reversed.action, both.action);

    // Backward-compatible serde deserialization without force_close_all
    let legacy: Action = serde_json::from_str(r#"{"kind":"nuke","all":true}"#).unwrap();
    assert_eq!(
        legacy,
        Action::Nuke {
            all: true,
            force_close_all: false,
        }
    );

    for bad in [
        "nuke --all --all",
        "nuke --force-close-all --force-close-all",
        "nuke --unknown-flag",
    ] {
        assert!(compile(bad).is_err(), "{bad}");
    }
}

#[test]
fn cancel_algo_and_query_algos_and_smart_order_modifiers_compile_cleanly() {
    let cancel = compile("cancel algo ALGO-1234abcd").unwrap();
    assert_eq!(cancel.action.kind(), ActionKind::Cancel);
    assert_eq!(
        cancel.action,
        Action::CancelAlgo {
            parent_id: "ALGO-1234abcd".to_owned(),
        }
    );
    assert_eq!(cancel.required_capabilities, [RequiredCapability::Trade]);
    assert_eq!(compile("cancel algo").unwrap_err().code, "incomplete_input");

    let q_all = compile("query algos").unwrap();
    assert_eq!(
        q_all.action,
        Action::Query {
            target: "algos".to_owned(),
            instrument: None,
            order_id: None,
            start_ms: None,
            end_ms: None,
            page: None,
        }
    );
    let q_btc = compile("query algos for BTC").unwrap();
    assert_eq!(
        q_btc.action,
        Action::Query {
            target: "algos".to_owned(),
            instrument: Some("BTC".to_owned()),
            order_id: None,
            start_ms: None,
            end_ms: None,
            page: None,
        }
    );

    let swarm =
        compile("swarm buy 0.010 into 3 irregular seed 42 over 10 limit 50000 for BTC").unwrap();
    assert_eq!(swarm.instrument.as_deref(), Some("BTC"));
    match swarm.action {
        Action::Swarm {
            side,
            irregular,
            seed,
            duration,
            limit_price,
            ..
        } => {
            assert_eq!(side, OrderSide::Buy);
            assert!(irregular);
            assert_eq!(seed, Some(42));
            assert_eq!(duration.unwrap().literal(), Some("10"));
            assert_eq!(limit_price.unwrap().literal(), Some("50000"));
        }
        other => panic!("unexpected action: {other:?}"),
    }

    let chase = compile("chase sell 0.010 to 50000 deadline 30 reduce for ETH").unwrap();
    assert!(chase.reduce_only);
    assert_eq!(chase.instrument.as_deref(), Some("ETH"));
    match chase.action {
        Action::Chase { side, deadline, .. } => {
            assert_eq!(side, OrderSide::Sell);
            assert_eq!(deadline.unwrap().literal(), Some("30"));
        }
        other => panic!("unexpected action: {other:?}"),
    }

    let twap = compile("twap buy 0.010 into 4 over 60 limit 50500").unwrap();
    match twap.action {
        Action::Twap {
            duration,
            limit_price,
            ..
        } => {
            assert_eq!(duration.unwrap().literal(), Some("60"));
            assert_eq!(limit_price.unwrap().literal(), Some("50500"));
        }
        other => panic!("unexpected action: {other:?}"),
    }
}

#[test]
fn binding_delimits_roles_before_strategy_params() {
    for prefix in ["strat start alpha", "handover x to alpha"] {
        assert_eq!(
            compile(&format!("{prefix} --bind BTC size=3")).unwrap(),
            compile(&format!("{prefix} for BTC size=3")).unwrap()
        );
    }
    let cmd = compile("strat start pair --bind leader=BTC,target=ETH size=3 active=true").unwrap();
    let Action::Strategy {
        command: StrategyCommand::Start { launch, .. },
    } = cmd.action
    else {
        panic!()
    };
    assert_eq!(launch.roles.len(), 2);
    assert_eq!(launch.params.len(), 2);
    for bad in [
        "strat start pair for BTC --bind a=ETH",
        "strat start pair --bind a=ETH for BTC",
        "strat start pair --bind a=BTC,a=ETH",
        "strat start pair --bind a=BTC, b=ETH",
        "strat start pair --bind BTC,ETH",
        "strat start x for BTC n=1 n=2",
        "handover x to y n=1 n=2",
        "strat set x --bind a=ETH",
        "close all --account for BTC",
    ] {
        assert!(compile(bad).is_err(), "{bad}");
    }
    assert!(compile("handover x to y for BTC n=1").is_ok());
    assert!(compile("replay load 'dir/run.json'").is_ok());
}
