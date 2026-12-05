use super::*;

#[test]
fn limit_and_cancel_keep_upstream_direction_and_identifier() {
    let parsed = compile("limit buy 500$ at 50000").unwrap();
    let Action::Limit {
        side,
        amount,
        price,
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
fn queries_fills_as_read_only() {
    let parsed = compile("query fills").unwrap();
    assert_eq!(
        parsed.action,
        Action::Query {
            target: "fills".into(),
            order_id: None,
        },
    );
    assert_eq!(parsed.required_capabilities, [RequiredCapability::Read]);
}

#[test]
fn close_defaults_to_the_position_size_and_accepts_a_positive_btc_quantity() {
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

    for invalid in [
        "close 0.0",
        "close -0.01",
        "close 10$",
        "close 50%",
        "close $size",
        "close 0.01 + 0.02",
        "close 0.01 if $mid > 50000",
    ] {
        assert!(compile(invalid).is_err(), "{invalid}");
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
                order_id: Some(id.into()),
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
            assert_eq!(command.action, Action::Nuke { all: true });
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
fn parses_strategy_parameters_and_reduction_flags() {
    let swarm = compile("swarm sell 100% into 40 irregular reduce").unwrap();
    assert_eq!(swarm.action.kind(), ActionKind::Swarm);
    assert!(swarm.reduce_only);
    let strategy = compile("strat set hl_grid @skew=0.35 @max_inv=20000$").unwrap();
    assert!(strategy.dependencies.is_empty());
    let Action::Strategy {
        command: StrategyCommand::Set { target, parameters },
    } = strategy.action
    else {
        panic!("expected strategy parameter update");
    };
    assert_eq!(target, "hl_grid");
    assert_eq!(parameters[0].name, "skew");
    assert_eq!(parameters[0].value.literal(), Some("0.35"));
    assert_eq!(parameters[1].name, "max_inv");
    assert_eq!(parameters[1].value.unit, Unit::QuoteAmount);
}
