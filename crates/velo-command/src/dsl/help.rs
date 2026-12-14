use super::{
    ActionKind,
    lex::{Kind, first_token},
};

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
    COMMAND_HELP.iter().find(|item| {
        token.is(item.name)
            || (matches!(item.name, "connect" | "disconnect")
                && token.kind == Kind::Word
                && token.text.eq_ignore_ascii_case(item.name))
    })
}

pub const COMMAND_HELP: &[CommandHelp] = &[
    CommandHelp {
        name: "buy",
        syntax: "buy <amount> [slippage <percent|bps>] [sl <price|percent>] [tp <price|percent>] [for <symbol>] | buy <amount> stop <price> | buy risk <budget> stop <price>",
        description: "Market buy shorthand. Use a percentage to size the order from available buying capacity. Slippage can be set as a percentage or as whole basis points. SL and TP percentages use the leveraged return from the entry price.",
        examples: &[
            "buy 500$",
            "buy 100$ for BTC",
            "buy 25%",
            "buy 500$ slippage 0.5%",
            "buy 500$ sl 49000 tp 53000",
            "buy 500$ sl 2% tp 4%",
            "buy 10000$ if $funding < 0.01% and $spread_bps < 3bps",
            "buy risk 500$ stop $click",
        ],
    },
    CommandHelp {
        name: "sell",
        syntax: "sell <amount> [slippage <percent|bps>] [sl <price|percent>] [tp <price|percent>] [for <symbol>] | sell <amount> stop <price> | sell risk <budget> stop <price>",
        description: "Market sell shorthand. Use a percentage for the available sell size, or add reduce to use a percentage of the open position. Slippage can be set as a percentage or as whole basis points. SL and TP percentages use the leveraged return from the entry price.",
        examples: &[
            "sell 0.010",
            "sell 50% reduce",
            "sell 50% reduce for ETH",
            "sell 0.010 slippage 50bps",
            "sell 0.010 tp 49000 sl 53000",
            "sell risk 500$ stop 52000",
        ],
    },
    CommandHelp {
        name: ActionKind::Market.as_str(),
        syntax: "market <buy|sell> <amount> [slippage <percent|bps>] [sl <price|percent>] [tp <price|percent>] [for <symbol>] | market <buy|sell> [risk] <amount> stop <price>",
        description: "Market entry with optional stop-loss and take-profit. Slippage accepts 0 through 10000 whole basis points, for example 0.5% or 50bps. SL and TP percentages use the leveraged return from the entry price. Legacy risk sizing uses a quote budget and a stop in simulation.",
        examples: &[
            "market buy 500$ sl 49000",
            "market buy 25% sl 5% tp 10%",
            "market sell risk 500$ stop 52000",
        ],
    },
    CommandHelp {
        name: ActionKind::Close.as_str(),
        syntax: "close [<quantity|position-percent>|all] [for <symbol>] | close all --account",
        description: "Close all or part of a perpetual position with a reduce-only market order. 'close all' requires a selected instrument. Only 'close all --account' requests every perpetual position. Use 'for <symbol>' to close a specific perpetual position.",
        examples: &[
            "close",
            "close 0.01",
            "close 25%",
            "close all",
            "close all for ETH",
        ],
    },
    CommandHelp {
        name: ActionKind::Leverage.as_str(),
        syntax: "leverage <integer> [cross|isolated]",
        description: "Set leverage for the selected perpetual. Omit the margin mode to keep the current mode.",
        examples: &["leverage 10", "leverage 5 isolated"],
    },
    CommandHelp {
        name: ActionKind::Margin.as_str(),
        syntax: "margin <cross|isolated> | margin <add|remove> <amount$>",
        description: "Set the selected perpetual's margin mode and keep its leverage. Add or remove isolated margin using a positive USDC amount.",
        examples: &[
            "margin cross",
            "margin isolated",
            "margin add 50$",
            "margin remove 20$",
        ],
    },
    CommandHelp {
        name: ActionKind::Limit.as_str(),
        syntax: "limit <buy|sell> <amount> at <price> [tif gtc|ioc|alo] [sl <price|percent>] [tp <price|percent>] [for <symbol>]",
        description: "Limit entry with optional stop-loss and take-profit. GTC is the default time in force. Use ioc for immediate-or-cancel or alo for post-only. SL and TP percentages use the leveraged return from the entry price.",
        examples: &[
            "limit buy 500$ at 50000",
            "limit buy 25% at 50000",
            "limit buy 500$ at 50000 tif alo",
            "limit buy 100$ at 50000 tif alo for BTC",
            "limit buy 500$ at 50000 sl 49000 tp 53000",
            "limit sell 0.010 at 50000 tp 4% sl 53000",
            "limit sell 0.010 at 51000",
            "limit buy 5000$ at $vwap - 2 * $spread",
        ],
    },
    CommandHelp {
        name: ActionKind::Stop.as_str(),
        syntax: "stop <buy|sell> [<amount>] at <trigger> [limit <price>] [for <symbol>]",
        description: "Stop-market order with an optional execution limit price for stop-limit. Hyperliquid execution uses a base-asset quantity or a percentage with numeric prices. Omitting the amount selects the reducible position size in simulation.",
        examples: &[
            "stop sell at $entry - 1.5 * $atr(14)",
            "stop buy 0.010 at 51000",
            "stop buy 25% at 51000",
            "stop sell 0.010 at 49000 limit 48900 reduce",
        ],
    },
    CommandHelp {
        name: ActionKind::Take.as_str(),
        syntax: "take <buy|sell> <quantity|percent> at <trigger> [limit <price>] [for <symbol>]",
        description: "Place a take-profit market or limit trigger with a base-asset quantity or a percentage. Use reduce to only reduce an open position.",
        examples: &[
            "take sell 0.010 at 53000 reduce",
            "take sell 50% at 53000 reduce",
            "take buy 0.010 at 49000 limit 49100 reduce",
        ],
    },
    CommandHelp {
        name: ActionKind::Scale.as_str(),
        syntax: "scale <buy|sell> <amount> into <slices> from <price> to <price> [cubic <weight>] [reduce] [for <symbol>]",
        description: "Submit 2 to 20 GTC limit orders as one Hyperliquid batch. Specify base size, quote notional, or a percentage for the entire batch, with absolute prices. Cubic weighting and price expressions are available in simulation.",
        examples: &[
            "scale buy 0.02 into 4 from 40000 to 43000",
            "scale buy 25% into 4 from 40000 to 43000",
            "scale buy 10000$ into 10 from -100 to -1.2% cubic 0.25",
        ],
    },
    CommandHelp {
        name: ActionKind::Chase.as_str(),
        syntax: "chase <buy|sell> <amount> [stop <price>] to <target> [deadline <seconds>] [reduce] [for <symbol>] | chase <buy|sell> risk <budget> stop <price> to <target>",
        description: "Chase passive top-of-book within a strict worst-price bound with cancel-confirm + fill-reconcile re-pegging.",
        examples: &[
            "chase buy 0.010 to 50000",
            "chase buy 50000$ to 0.12% --edge",
            "chase sell risk @risk_usd stop $click to @chase_bps --edge",
        ],
    },
    CommandHelp {
        name: ActionKind::Swarm.as_str(),
        syntax: "swarm <buy|sell> <amount> into <slices> [irregular] [seed <u64>] [over <seconds>] [limit <price>] [reduce] [for <symbol>]",
        description: "Split an order into integer-step slices with optional deterministic irregular spacing and seed.",
        examples: &[
            "swarm buy 0.010 into 3",
            "swarm sell 100% into 40 irregular reduce",
            "swarm buy 0.010 into 3 irregular seed 42 over 10",
        ],
    },
    CommandHelp {
        name: ActionKind::Twap.as_str(),
        syntax: "twap <buy|sell> <amount> over <minutes> [randomize] [reduce] [for <symbol>] | twap <buy|sell> <amount> into <slices> [over <seconds>] [limit <price>] [reduce] [for <symbol>]",
        description: "Use `over <minutes>` for a native TWAP (5 to 10080 minutes). Hyperliquid native twapOrder has no limit-price field. max_adverse_price_bps does not apply. Opening submissions still require a fresh two-sided book within max_spread_bps. Use LocalTwap (`into <slices> [over <seconds>]`) for per-slice adverse-price protection.",
        examples: &[
            "twap buy 150$ over 15",
            "twap buy 25% over 15",
            "twap sell 0.010 over 30 randomize reduce",
            "twap buy 500$ into 4 over 60",
        ],
    },
    CommandHelp {
        name: ActionKind::Trailing.as_str(),
        syntax: "trailing <buy|sell> <amount> by <percent|price-distance> [activate <price>] [reduce] [for <symbol>]",
        description: "Place a native trailing stop on a perpetual. Amount is a base-asset quantity, quote notional, or a percentage. The retracement percentage measures a move in mark price. An absolute retracement is a distance in the quote currency.",
        examples: &[
            "trailing sell 0.010 by 2% reduce",
            "trailing sell 50% by 2% reduce",
            "trailing sell 100$ by 500 activate 52000 reduce",
        ],
    },
    CommandHelp {
        name: ActionKind::Cancel.as_str(),
        syntax: "cancel <venue-order-id|0x-cloid> [for <symbol>] | cancel all [for <symbol>] | cancel twap <twap-id> [for <symbol>] | cancel algo <parent-id>",
        description: "Cancel one order by ID, cancel open order-book orders in one market, cancel an exchange TWAP by its separate TWAP ID, or cancel a local smart-order parent by parent ID.",
        examples: &[
            "cancel 123456",
            "cancel 0x00112233445566778899aabbccddeeff",
            "cancel all",
            "cancel all for ETH",
            "cancel twap 123456",
            "cancel algo ALGO-1",
        ],
    },
    CommandHelp {
        name: ActionKind::Resolve.as_str(),
        syntax: "resolve twap <attempt-seq> <twap-id|none> [for <symbol>]",
        description: "Explicitly resolve an unconfirmed OutcomeUnknown native TWAP attempt shown in `query pending` after operator verification against `query twap`. Pass the verified venue TWAP ID to bind it into tracked lifecycle/position-sync settlement, or `none` to confirm the venue never accepted the attempt.",
        examples: &["resolve twap 1 123456", "resolve twap 1 none"],
    },
    CommandHelp {
        name: ActionKind::Halt.as_str(),
        syntax: "halt",
        description: "Pause exposure-increasing Velo commands for the configured Hyperliquid account. Queries, cancellations, and reduce-only commands remain available.",
        examples: &["halt"],
    },
    CommandHelp {
        name: ActionKind::Resume.as_str(),
        syntax: "resume",
        description: "Resume exposure-increasing Velo commands for the configured Hyperliquid account, subject to configured risk limits.",
        examples: &["resume"],
    },
    CommandHelp {
        name: ActionKind::Connect.as_str(),
        syntax: "connect [max-notional <amount>] [max-exposure <amount>] [max-account-exposure <amount>] [max-adverse-bps <bps>] [max-spread-bps <bps>] [clear-risk-limits] [ws-inflight <1..=100>]",
        description: "Enable live Hyperliquid execution on the active testnet or mainnet daemon, opening the intent database and reconciling account state. Inline options override startup presets. max-adverse-bps excludes Hyperliquid native twapOrder, which has no limit-price field. Use LocalTwap for per-slice protection.",
        examples: &[
            "connect",
            "connect max-notional 1000 max-exposure 5000 max-account-exposure 10000",
            "connect max-adverse-bps 300 max-spread-bps 150",
            "connect ws-inflight 64",
            "connect clear-risk-limits",
        ],
    },
    CommandHelp {
        name: ActionKind::Disconnect.as_str(),
        syntax: "disconnect",
        description: "Disable live Hyperliquid execution and return the active testnet or mainnet daemon to read-only market-data mode, flushing and unlocking the intent database.",
        examples: &["disconnect"],
    },
    CommandHelp {
        name: ActionKind::Amend.as_str(),
        syntax: "amend <venue-order-id|0x-cloid> [at <price>] [size <quantity>] [for <symbol>]",
        description: "Change the price, remaining base-asset quantity, or both for an open Hyperliquid limit order.",
        examples: &[
            "amend 123456 at 50000",
            "amend 123456 size 0.010",
            "amend 123456 at 50000 size 0.010",
            "amend 0x00112233445566778899aabbccddeeff at 50000",
        ],
    },
    CommandHelp {
        name: ActionKind::Protect.as_str(),
        syntax: "protect [<quantity|position-percent>] sl <price|percent> tp <price|percent> [for <symbol>] | protect stop <price> take <price>",
        description: "Omit the size to create or update dynamic full-position protection for the selected perpetual. Full-position updates select only full-position orders. A base-asset quantity or a positive percentage up to 100% of the current position adds a new fixed-size reduce-only pair each time. Enter the legs in either order. SL and TP percentages use the leveraged return from the entry price.",
        examples: &[
            "protect sl 49000 tp 53000",
            "protect sl 2% tp 4%",
            "protect 0.01 sl 2% tp 4%",
            "protect 25% sl 5% tp 10%",
            "protect stop 49000 take 53000",
        ],
    },
    CommandHelp {
        name: ActionKind::Use.as_str(),
        syntax: "use <symbol>",
        description: "Select a venue symbol for the current CLI session. Run query instruments to find available symbols.",
        examples: &["use BTC"],
    },
    CommandHelp {
        name: ActionKind::Query.as_str(),
        syntax: "query <status|pending|risk> | query instrument [symbol] | query instruments [page] | query <balance|balances|positions|orders|algos|history> [for <symbol>] | query fills [for <symbol>] [from <unix-ms> [to <unix-ms>]] | query order <venue-order-id|0x-cloid> [for <symbol>] | query <quote|twap|leverage> | query funding [from <unix-ms> [to <unix-ms>]]",
        description: "Balance, positions, orders, algos, history, fills, and order lookup use the account when no market is selected and the selected market otherwise. Balance for a market shows its wallet or collateral view. Add for <symbol> to choose a market for one query. For fills, the scope can appear before or after the time range. Quote, leverage, funding, and TWAP require a selected market. Status, pending, risk, and instrument discovery work without a market selection. Risk limits use each instrument's quote currency.",
        examples: &[
            "query status",
            "query pending",
            "query risk",
            "query quote",
            "query instrument",
            "query instrument eth",
            "query instruments",
            "query instruments 2",
            "query orders",
            "query orders for BTC",
            "query algos",
            "query algos for BTC",
            "query history",
            "query twap",
            "query fills",
            "query fills from 1735689600000",
            "query fills for BTC from 1735689600000 to 1735776000000",
            "query funding",
            "query funding from 1735689600000 to 1735776000000",
            "query positions",
            "query positions for ETH",
            "query balance",
            "query balance for BTC",
            "query leverage",
            "query order 123456",
            "query order 123456 for BTC",
            "query order 0x00112233445566778899aabbccddeeff",
        ],
    },
    CommandHelp {
        name: ActionKind::Strategy.as_str(),
        syntax: "strat start <strategy> [candle <period>] (for <symbol> | --bind <symbol> | --bind role=SYMBOL,...) [k=v ...] | strat start <run-id> | strat <pause|resume|stop> <strategy|run-id|*> | strat status [<strategy|run-id|*>] [--watch] | strat set <target> <key=value>... [version <n>] | strat commands [target] | strat cmd <target> <command> [key=value...] [version <hash>]",
        description: "Start a strategy by name with 'for <symbol>' or a session instrument selected with 'use <symbol>'. Use 'candle' to select one period for this run. Omit 'candle' when starting by name to leave candles unsubscribed. The period '1m' is one minute and '1M' is one month. Restarting a stopped or faulted run ID inherits its original instrument and candle period. Add 'for <symbol>' or 'candle <period>' to override those settings. Status shows a snapshot and can filter by strategy name or run ID. Add '--watch' to refresh every second. For pause, resume, and stop, use a run ID, a strategy name that matches one active run, or '*' for all eligible runs. Use 'strat set' to atomically update hot parameters (optionally guarded by 'version <n>'). Use 'strat commands' to list custom commands registered by active strategies and 'strat cmd' (or direct '<command> [key=value...]' shorthand) to invoke them.",
        examples: &[
            "strat start observe_btc for btc",
            "strat start observe_btc candle 1m for btc",
            "strat start 14380-1796555430999770200",
            "strat pause *",
            "strat status",
            "strat resume 14380-1796555430999770200",
            "strat stop 14380-1796555430999770200",
            "strat set observe_btc spread=0.35 enabled=true version 1",
            "strat commands",
            "strat cmd observe_btc rebalance size=0.05",
        ],
    },
    CommandHelp {
        name: ActionKind::Replay.as_str(),
        syntax: "replay load <dir|manifest> | replay input \"<Parquet path>\" from <unix-ms> to <unix-ms> speed <multiplier> | replay <start|pause|resume|stop> | replay status [--watch] | replay account balance [USDC] <amount>",
        description: "Configure a BTC L2 replay in velod, then run it with replay start. The start is inclusive and the end is exclusive. Pause and resume preserve the current position. Stop retains the configured input for another start. Status reports the current or most recent job. Watch returns when playback ends or when you quit watching.",
        examples: &[
            r#"replay input "C:\Market Data\btc.parquet" from 1704067200000 to 1704153600000 speed 1000"#,
            "replay start",
            "replay pause",
            "replay resume",
            "replay stop",
            "replay account balance 10000.00",
            "replay status",
            "replay status --watch",
        ],
    },
    CommandHelp {
        name: ActionKind::Handover.as_str(),
        syntax: "handover <run-id> to <strategy> [for <symbol> | --bind <symbol> | --bind role=SYMBOL,...] [k=v ...]",
        description: "Safely hand over execution control from an active strategy run to a target strategy. Stages and validates the target first, freezes the source run and advances run_epoch, cancels source open orders (holding safely if any remain unresolved), then stops the source and starts the target.",
        examples: &[
            "handover observe_btc to trailing_atr_exit",
            "handover 14380-1796555430999770200 to trailing_atr_exit for BTC",
        ],
    },
    CommandHelp {
        name: ActionKind::Nuke.as_str(),
        syntax: "nuke [--all] [--force-close-all]",
        description: "Crash-recoverable emergency stop. Latches the account fail-closed, freezes active strategies, cancels provably Velo-owned open orders, reconciles fills, and closes Velo-attributed positions with reduce-only orders. In default conservative mode, external orders and unattributed positions halt for manual review instead of blind closing; pass --force-close-all to cancel all open orders and close all positions.",
        examples: &[
            "nuke",
            "nuke --all",
            "nuke --all --force-close-all",
            "nuke --force-close-all",
        ],
    },
];

pub const COMMAND_HELP_NOTES: &[&str] = &[
    "Use velo start --environment testnet or velo start --environment mainnet to open a read-only session on a new service. Add --connect to velo start after configuring the matching Hyperliquid account to enable trading and account queries. Use disconnect to return to read-only mode.",
    "Quote queries use public Hyperliquid data in the selected network. Sliced orders and advanced expressions are available in simulation.",
    "Add for <symbol> to place or manage an order in a market without changing the session selection. Use use <symbol> in the session or pass --instrument <symbol> to velo start.",
    "Amounts may be quantities (0.010), quote notionals (500$), or percentages (100%). Risk budgets use quote notional.",
    "Percentage order amounts must be above 0% and at most 100%. Opening perpetual orders use the available size on that side at current leverage. Spot buys use the free quote balance and spot sells use the free base balance. With reduce, the percentage uses the current position.",
    "Use absolute prices or positive leverage-adjusted percentages for sl and tp, such as sl 5% tp 10%. Percentages use the entry price. Either order is accepted. The protect command requires both legs.",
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
