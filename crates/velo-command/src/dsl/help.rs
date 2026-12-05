use super::{ActionKind, lex::first_token};

/// Interactive help for the built-in DSL commands.
pub struct CommandHelp {
    pub name: &'static str,
    pub syntax: &'static str,
    pub description: &'static str,
    pub examples: &'static [&'static str],
}

/// Finds the help entry for the leading command, even if its arguments are incomplete.
pub fn help_for_expression(input: &str) -> Option<&'static CommandHelp> {
    let token = first_token(input).ok().flatten()?;
    COMMAND_HELP.iter().find(|item| token.is(item.name))
}

pub const COMMAND_HELP: &[CommandHelp] = &[
    CommandHelp {
        name: "buy",
        syntax: "buy <amount> [stop <price>] | buy risk <budget> stop <price>",
        description: "Market buy shorthand.",
        examples: &[
            "buy 500$",
            "buy 10000$ if $funding < 0.01% and $spread_bps < 3bps",
            "buy risk 500$ stop $click",
        ],
    },
    CommandHelp {
        name: "sell",
        syntax: "sell <amount> [stop <price>] | sell risk <budget> stop <price>",
        description: "Market sell shorthand.",
        examples: &["sell 0.010", "sell risk 500$ stop 52000"],
    },
    CommandHelp {
        name: ActionKind::Market.as_str(),
        syntax: "market <buy|sell> <amount> [stop <price>] | market <buy|sell> risk <budget> stop <price>",
        description: "Market order with an optional stop. Risk sizing requires a stop.",
        examples: &["market buy 500$", "market sell risk 500$ stop 52000"],
    },
    CommandHelp {
        name: ActionKind::Close.as_str(),
        syntax: "close [<quantity>]",
        description: "Close all or part of the BTC position with a reduce-only market order. The optional quantity is in BTC.",
        examples: &["close", "close 0.01"],
    },
    CommandHelp {
        name: ActionKind::Limit.as_str(),
        syntax: "limit <buy|sell> <amount> at <price>",
        description: "Limit order with an amount and a price.",
        examples: &[
            "limit buy 500$ at 50000",
            "limit sell 0.010 at 51000",
            "limit buy 5000$ at $vwap - 2 * $spread",
        ],
    },
    CommandHelp {
        name: ActionKind::Stop.as_str(),
        syntax: "stop <buy|sell> [<amount>] at <price>",
        description: "Stop order. Testnet execution uses an explicit BTC quantity and numeric trigger price. Omitting the amount selects the reducible position size in simulation.",
        examples: &[
            "stop sell at $entry - 1.5 * $atr(14)",
            "stop buy 0.010 at 51000",
        ],
    },
    CommandHelp {
        name: ActionKind::Scale.as_str(),
        syntax: "scale <buy|sell> <amount> into <slices> from <price> to <price> [cubic <weight>]",
        description: "Split an amount across a price range with optional cubic weighting.",
        examples: &["scale buy 10000$ into 10 from -100 to -1.2% cubic 0.25"],
    },
    CommandHelp {
        name: ActionKind::Chase.as_str(),
        syntax: "chase <buy|sell> <amount> [stop <price>] to <target> | chase <buy|sell> risk <budget> stop <price> to <target>",
        description: "Chase a price within a bound with optional stop-based sizing.",
        examples: &[
            "chase buy 50000$ to 0.12% --edge",
            "chase sell risk @risk_usd stop $click to @chase_bps --edge",
        ],
    },
    CommandHelp {
        name: ActionKind::Swarm.as_str(),
        syntax: "swarm <buy|sell> <amount> into <slices> [irregular]",
        description: "Split an order into slices with optional irregular spacing.",
        examples: &["swarm sell 100% into 40 irregular reduce"],
    },
    CommandHelp {
        name: ActionKind::Twap.as_str(),
        syntax: "twap <buy|sell> <amount> into <slices> [over <duration>]",
        description: "Split an order over time with an optional duration.",
        examples: &["twap buy 500$ into 4 over 60"],
    },
    CommandHelp {
        name: ActionKind::Cancel.as_str(),
        syntax: "cancel <venue-order-id|0x-cloid>",
        description: "Cancel one testnet order by its venue order ID or hexadecimal client order ID.",
        examples: &["cancel 123456", "cancel 0x00112233445566778899aabbccddeeff"],
    },
    CommandHelp {
        name: ActionKind::Query.as_str(),
        syntax: "query <quote|orders|fills|positions|balance> | query order <venue-order-id|0x-cloid>",
        description: "Read BTC quotes or testnet account data, including recent fills. Order lookups accept a venue order ID or hexadecimal client order ID.",
        examples: &[
            "query quote",
            "query orders",
            "query fills",
            "query positions",
            "query balance",
            "query order 123456",
            "query order 0x00112233445566778899aabbccddeeff",
        ],
    },
    CommandHelp {
        name: ActionKind::Strategy.as_str(),
        syntax: "strat start <strategy> | strat pause <strategy|*> | strat status [<strategy>] | strat set <strategy> <@name=value>...",
        description: "Start, pause, inspect, or update a strategy.",
        examples: &[
            "strat start hl_grid",
            "strat pause *",
            "strat status",
            "strat set hl_grid @skew=0.35 @max_inv=20000$",
        ],
    },
    CommandHelp {
        name: ActionKind::Handover.as_str(),
        syntax: "handover <instrument> to <strategy>",
        description: "Hand over an instrument to another strategy.",
        examples: &["handover BTC-USDC to trailing_atr_exit"],
    },
    CommandHelp {
        name: ActionKind::Nuke.as_str(),
        syntax: "nuke [--all]",
        description: "Request an emergency halt. Use --all for global scope.",
        examples: &["nuke --all"],
    },
];

pub const COMMAND_HELP_NOTES: &[&str] = &[
    "Use velod --environment testnet --execute with a configured account for market, limit, stop, and close orders and account queries.",
    "Testnet quote queries use public Hyperliquid data. Sliced orders and advanced expressions are available in simulation.",
    "Amounts may be quantities (0.010), quote notionals (500$), or percentages (100%). Risk budgets use quote notional.",
    "A price can be absolute (50000) or relative (+100, -1.5%). A chase target can also be a percentage or basis points (3bps).",
    "Use reduce on order actions for reduce-only behavior. The --edge route and if <condition> are preserved in simulation.",
    "Expressions accept arithmetic, comparisons, and boolean operators such as and, or, and not.",
    "Symbolic context inputs include $size, $entry, $click, $mid, $vwap, $spread, $spread_bps, $funding, $atr(14), $ema(20), $imb(5), and @variables.",
];

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{
        super::{BUILTIN_ACTIONS, compile},
        *,
    };

    #[test]
    fn catalog_covers_builtin_actions_and_examples_match() {
        let expected: BTreeSet<_> = BUILTIN_ACTIONS
            .iter()
            .map(|kind| kind.as_str())
            .chain(["buy", "sell"])
            .collect();
        let names: BTreeSet<_> = COMMAND_HELP.iter().map(|entry| entry.name).collect();
        assert_eq!(names.len(), COMMAND_HELP.len());
        assert_eq!(names, expected);

        for entry in COMMAND_HELP {
            assert!(!entry.examples.is_empty(), "{} has no examples", entry.name);
            let kind = match entry.name {
                "buy" | "sell" => ActionKind::Market.as_str(),
                name => name,
            };
            for example in entry.examples {
                assert_eq!(example.split_whitespace().next(), Some(entry.name));
                let command = compile(example).unwrap_or_else(|error| panic!("{example}: {error}"));
                assert_eq!(command.action.kind().as_str(), kind, "{example}");
            }
        }
    }
}
