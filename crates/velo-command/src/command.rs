// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed `clap`-backed command schema shared across CLI, REPL, IPC v8.0, Paper and Live.

use std::{collections::BTreeMap, fmt, str::FromStr};

use clap::{Args, CommandFactory, Parser, Subcommand, ValueEnum};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::{
    CommandError, parse_adverse_price_bps, parse_risk_decimal, parse_spread_bps,
    validate_order_rate_limit,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Tif {
    Gtc,
    Ioc,
    Alo,
}

impl fmt::Display for Tif {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Gtc => "gtc",
            Self::Ioc => "ioc",
            Self::Alo => "alo",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum MarginMode {
    Cross,
    Isolated,
}

impl fmt::Display for MarginMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Cross => "cross",
            Self::Isolated => "isolated",
        })
    }
}

/// Order size amount: base quantity (`0.01`), quote notional (`500$`), or percentage (`25%`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Amount {
    Base(Decimal),
    QuoteUsd(Decimal),
    Percent(Decimal),
}

impl FromStr for Amount {
    type Err = String;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let s = input.trim();
        if s.is_empty() {
            return Err("Amount cannot be empty".to_owned());
        }
        if let Some(raw) = s.strip_suffix('$') {
            return parse_positive_decimal(raw)
                .map(Self::QuoteUsd)
                .map_err(|e| format!("Invalid quote USD amount {input:?}: {e}"));
        }
        if let Some(raw) = s.strip_suffix('%') {
            let val = parse_positive_decimal(raw)
                .map_err(|e| format!("Invalid percentage amount {input:?}: {e}"))?;
            if val > Decimal::from(100) {
                return Err(format!(
                    "Percentage amount {input:?} must be within (0, 100]"
                ));
            }
            return Ok(Self::Percent(val));
        }
        parse_positive_decimal(s)
            .map(Self::Base)
            .map_err(|e| format!("Invalid quantity {input:?}: {e}"))
    }
}

impl fmt::Display for Amount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Base(v) => write!(f, "{v}"),
            Self::QuoteUsd(v) => write!(f, "{v}$"),
            Self::Percent(v) => write!(f, "{v}%"),
        }
    }
}

fn parse_positive_decimal(input: &str) -> Result<Decimal, String> {
    parse_risk_decimal(input).ok_or_else(|| "expected a strictly positive decimal".to_owned())
}

fn parse_drawdown_pct(input: &str) -> Result<Decimal, String> {
    let val = parse_positive_decimal(input)?;
    if val > Decimal::from(100) {
        return Err("expected a percentage within (0, 100]".to_owned());
    }
    Ok(val)
}

fn parse_pos_uint<T: FromStr + Default + PartialEq>(input: &str) -> Result<T, String> {
    let v = input
        .trim()
        .parse::<T>()
        .map_err(|_| format!("expected a positive integer, got {input:?}"))?;
    if v == T::default() {
        return Err("value must be greater than zero".to_owned());
    }
    Ok(v)
}

fn parse_positive_u32(input: &str) -> Result<u32, String> {
    parse_pos_uint(input)
}
fn parse_positive_usize(input: &str) -> Result<usize, String> {
    parse_pos_uint(input)
}

fn parse_slippage_bps(input: &str) -> Result<u32, String> {
    let v = input
        .trim()
        .parse::<u32>()
        .map_err(|_| format!("expected an integer in 0..=10000, got {input:?}"))?;
    if v > 10_000 {
        return Err(format!("slippage_bps {v} exceeds 10000"));
    }
    Ok(v)
}

pub const TWAP_MIN_MINUTES: u32 = 5;
pub const TWAP_MAX_MINUTES: u32 = 10_080;

fn parse_twap_minutes(input: &str) -> Result<u32, String> {
    let minutes = parse_positive_u32(input)?;
    if !(TWAP_MIN_MINUTES..=TWAP_MAX_MINUTES).contains(&minutes) {
        return Err(format!(
            "TWAP duration must be {TWAP_MIN_MINUTES} to {TWAP_MAX_MINUTES} minutes"
        ));
    }
    Ok(minutes)
}

fn parse_twap_amount(input: &str) -> Result<Amount, String> {
    match input.parse()? {
        Amount::Percent(_) => {
            Err("TWAP requires a base quantity or a USD amount ending in $".into())
        }
        amount => Ok(amount),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
pub struct TwapArgs {
    /// Total base quantity or USD amount (e.g. 108$) converted to a fixed quantity at submission.
    #[arg(value_parser = parse_twap_amount)]
    pub amount: Amount,
    /// Duration in whole minutes (5 to 10080).
    #[arg(long, value_parser = parse_twap_minutes)]
    pub minutes: u32,
    /// Let Hyperliquid randomize slice sizes.
    #[arg(long)]
    pub randomize: bool,
    /// Only reduce an existing position.
    #[arg(long)]
    pub reduce_only: bool,
    /// Instrument (defaults to the selected instrument).
    #[arg(long, short = 's')]
    pub symbol: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Subcommand)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TwapCmd {
    /// Schedule a native TWAP buy.
    Buy(TwapArgs),
    /// Schedule a native TWAP sell.
    Sell(TwapArgs),
    /// Stop future slices of a native TWAP. Existing fills remain in the position.
    Cancel {
        #[arg(value_parser = parse_pos_uint::<u64>)]
        twap_id: u64,
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
}

/// Strategy parameter `KEY=VALUE` assignment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParamAssignment {
    pub key: String,
    pub value: String,
}

impl FromStr for ParamAssignment {
    type Err = String;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let Some((key, value)) = input.split_once('=') else {
            return Err(format!(
                "Expected KEY=VALUE parameter assignment, got {input:?}"
            ));
        };
        let key = key.trim();
        if key.is_empty() {
            return Err("Parameter key cannot be empty".to_owned());
        }
        Ok(Self {
            key: key.to_owned(),
            value: value.trim().to_owned(),
        })
    }
}

/// Converts CLI `KEY=VALUE` string assignments into typed JSON values (bool/number/string).
pub fn params_to_json_map(params: &[ParamAssignment]) -> BTreeMap<String, Value> {
    params
        .iter()
        .map(|item| {
            let val = if item.value == "true" {
                Value::Bool(true)
            } else if item.value == "false" {
                Value::Bool(false)
            } else if let Ok(n) = item.value.parse::<i64>() {
                Value::from(n)
            } else if let Ok(n) = item.value.parse::<f64>()
                && n.is_finite()
            {
                serde_json::Number::from_f64(n)
                    .map(Value::Number)
                    .unwrap_or_else(|| Value::String(item.value.clone()))
            } else {
                Value::String(item.value.clone())
            };
            (item.key.clone(), val)
        })
        .collect()
}

/// Multi-instrument binding `ROLE=SYMBOL` for `strat start --bind`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindSpec {
    pub role: String,
    pub symbol: String,
}

impl FromStr for BindSpec {
    type Err = String;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let Some((role, symbol)) = input.split_once('=') else {
            return Err(format!("Expected ROLE=SYMBOL binding, got {input:?}"));
        };
        let (role, symbol) = (role.trim(), symbol.trim());
        if role.is_empty() || symbol.is_empty() {
            return Err(format!(
                "Invalid binding {input:?}: role and symbol must be non-empty"
            ));
        }
        Ok(Self {
            role: role.to_owned(),
            symbol: symbol.to_owned(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Subcommand)]
#[serde(tag = "target", rename_all = "snake_case")]
pub enum QueryTarget {
    /// List available instruments (paginated).
    Instruments {
        #[arg(long, default_value_t = 1, value_parser = parse_positive_u32)]
        page: u32,
    },
    /// Show metadata for one instrument.
    Instrument {
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(value_name = "SYMBOL")]
        positional: Option<String>,
    },
    /// Show latest top-of-book quote.
    Quote {
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(value_name = "SYMBOL")]
        positional: Option<String>,
    },
    /// Show top-N L2 order book snapshot.
    Book {
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long, short = 'd', default_value_t = 10, value_parser = parse_positive_usize)]
        depth: usize,
        #[arg(value_name = "SYMBOL")]
        positional: Option<String>,
    },
    /// Show account balances and margin.
    #[command(alias = "balances")]
    Balance,
    /// Show open positions.
    Positions {
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Show open orders.
    Orders {
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Look up one order by venue ID or client order ID.
    Order { order_id: String },
    /// Show recent native TWAP history, optionally filtered by TWAP ID and symbol.
    Twap {
        #[arg(value_parser = parse_pos_uint::<u64>)]
        twap_id: Option<u64>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Show recent fills.
    Fills {
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Show funding payment history.
    Funding {
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Show margin mode and leverage for an instrument.
    Leverage {
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Show risk limits and ledger status.
    Risk,
    /// Show service recovery and connection status.
    #[command(alias = "recovery")]
    Status,
}

impl QueryTarget {
    pub fn symbol(&self) -> Option<&str> {
        match self {
            Self::Instrument { symbol, positional }
            | Self::Quote { symbol, positional }
            | Self::Book {
                symbol, positional, ..
            } => symbol.as_deref().or(positional.as_deref()),
            Self::Positions { symbol }
            | Self::Orders { symbol }
            | Self::Twap { symbol, .. }
            | Self::Fills { symbol }
            | Self::Funding { symbol }
            | Self::Leverage { symbol } => symbol.as_deref(),
            Self::Instruments { .. }
            | Self::Balance
            | Self::Order { .. }
            | Self::Risk
            | Self::Status => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Subcommand)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum AuditCmd {
    /// Read audit events from the selected daemon.
    Logs {
        #[arg(long, value_name = "SEQ")]
        after_seq: Option<u64>,
        #[arg(long,default_value_t=100,value_parser=clap::value_parser!(u32).range(0..=10000))]
        tail: u32,
        #[arg(skip = 256u32)]
        limit: u32,
        #[arg(long="since", value_parser=crate::strategy_log::since)]
        since_ms: Option<u64>,
        #[arg(long)]
        event: Option<String>,
        #[arg(long)]
        grep: Option<String>,
    },
}

fn default_sample() -> u64 {
    1
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Subcommand)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum StratCmd {
    /// List strategy projects.
    List,
    /// Compile (or load --prebuilt) and push a verified bundle to the target velod artifact store.
    Deploy {
        #[arg(value_name = "PROJECT", default_value = "")]
        name: String,
        #[arg(long)]
        #[serde(default)]
        prebuilt: bool,
        #[arg(short = 'p', long = "param")]
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        params: Vec<ParamAssignment>,
        #[arg(skip)]
        #[serde(default, skip_serializing_if = "Option::is_none")]
        payload: Option<Box<crate::strategy_bundle::DeployStrategyPayload>>,
    },
    /// Start a strategy project (defaults to the enclosing project).
    Start {
        #[arg(long, value_name = "NAME@SHA256")]
        #[serde(default, skip_serializing_if = "Option::is_none")]
        artifact: Option<String>,
        #[arg(skip)]
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_ipc_schema_version: Option<u32>,
        #[arg(skip)]
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_engine_parity_version: Option<u32>,
        #[arg(skip)]
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_sdk_sha256: Option<String>,
        #[arg(long, value_enum, default_value = "off")]
        #[serde(default)]
        decision_log: crate::strategy_log::DecisionLogMode,
        #[arg(long, default_value_t=1,value_parser=clap::value_parser!(u64).range(1..))]
        #[serde(default = "default_sample")]
        decision_sample: u64,
        #[arg(long, value_enum, default_value = "info")]
        #[serde(default)]
        log_level: crate::strategy_log::LogLevel,
        #[arg(value_name = "PROJECT", default_value = "")]
        name: String,
        #[arg(long)]
        #[serde(default)]
        prebuilt: bool,
        #[arg(skip)]
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bundle: Option<Box<crate::strategy_bundle::BundleRef>>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long, value_delimiter = ',')]
        bind: Vec<BindSpec>,
        /// Main candle period and optional price, e.g. 1m, 5m:mid, 1h:bid, 1m:ask, 1m:last.
        #[arg(long)]
        candle: Option<String>,
        /// Auto uses exchange candles for LAST and internal aggregation for quotes.
        #[arg(long, value_enum)]
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bar_source: Option<crate::manifest::BarSource>,
        #[arg(short = 'p', long = "param")]
        params: Vec<ParamAssignment>,
    },
    /// Show strategy and runtime logs for a run, name or '*'.
    Logs {
        #[arg(default_value = "")]
        target: String,
        /// Resume after the sequence returned by the previous page.
        #[arg(long, value_name = "SEQ")]
        after_seq: Option<u64>,
        #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(0..=10000))]
        tail: u32,
        #[arg(skip = 256u32)]
        limit: u32,
        #[arg(long = "level", value_enum, default_value = "debug")]
        min_level: crate::strategy_log::LogLevel,
        #[arg(long, value_enum, default_value = "all")]
        source: crate::strategy_log::LogSource,
        #[arg(long = "since", value_name = "DURATION_OR_TS_MS", value_parser = crate::strategy_log::since)]
        since_ms: Option<u64>,
        #[arg(long)]
        grep: Option<String>,
        #[arg(short = 'f', long)]
        #[serde(skip)]
        follow: bool,
        #[arg(long)]
        #[serde(skip)]
        offline: bool,
        #[arg(long)]
        #[serde(skip)]
        json: bool,
    },
    /// Pause a running strategy (`*` for all).
    Pause {
        #[arg(default_value = "")]
        target: String,
    },
    /// Resume a paused strategy (`*` for all).
    Resume {
        #[arg(default_value = "")]
        target: String,
    },
    /// Stop a strategy (`*` for all).
    Stop {
        #[arg(default_value = "")]
        target: String,
    },
    /// Hot-update strategy parameters.
    Set {
        #[arg(default_value = "")]
        target: String,
        #[arg(short = 'p', long = "param", required = true)]
        params: Vec<ParamAssignment>,
    },
    /// Show strategy status.
    Status {
        target: Option<String>,
        #[arg(long, conflicts_with = "target")]
        #[serde(default)]
        all: bool,
        #[arg(long)]
        watch: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Subcommand)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RiskCmd {
    /// Show active risk limits and exposure ledger status.
    Status,
    /// Update account-level or per-strategy risk limits.
    Set {
        #[arg(long, value_parser = parse_positive_decimal)]
        max_order_notional: Option<Decimal>,
        #[arg(long, value_parser = parse_positive_decimal)]
        max_market_exposure: Option<Decimal>,
        #[arg(long, value_parser = parse_positive_decimal)]
        max_account_exposure: Option<Decimal>,
        #[arg(long, value_parser = parse_adverse_price_bps)]
        max_adverse_price_bps: Option<u32>,
        #[arg(long, value_parser = parse_spread_bps)]
        max_spread_bps: Option<u32>,
        /// Minimum distance to liquidation across account positions, in bps of mark.
        #[arg(long, conflicts_with = "strategy", value_parser = clap::value_parser!(u32).range(1..=10000))]
        min_liquidation_buffer_bps: Option<u32>,
        #[arg(long, value_parser = parse_positive_decimal)]
        max_daily_loss: Option<Decimal>,
        /// Pause this strategy after N consecutive order rejections.
        #[arg(long, requires = "strategy", value_parser = clap::value_parser!(u32).range(1..))]
        max_consecutive_rejections: Option<u32>,
        #[arg(long, value_parser = parse_drawdown_pct)]
        max_drawdown_pct: Option<Decimal>,
        #[arg(long, value_parser = parse_positive_usize)]
        max_open_orders: Option<usize>,
        #[arg(long, value_parser = validate_order_rate_limit)]
        max_order_submit_rate: Option<String>,
        #[arg(long, value_parser = validate_order_rate_limit)]
        max_cancel_rate: Option<String>,
        /// Target a specific strategy ID for per-strategy limits or pause.
        #[arg(long)]
        strategy: Option<String>,
        /// Pause or unpause a specific strategy (requires `--strategy`).
        #[arg(long)]
        strategy_paused: Option<bool>,
    },
    /// Clear configured notional/exposure limits (or one strategy's override).
    Clear {
        #[arg(long)]
        strategy: Option<String>,
    },
    /// Reset daily-loss and peak-drawdown watermarks to current equity.
    ResetDrawdown,
}

/// Top-level typed trading & control command shared across CLI, REPL, IPC v8.0, and all modes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Subcommand)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Command {
    /// Select the active session instrument (or `--clear` to deselect).
    Use {
        symbol: Option<String>,
        #[arg(long)]
        clear: bool,
    },
    /// Place a limit order.
    Limit {
        side: Side,
        amount: Amount,
        #[arg(value_parser = parse_positive_decimal)]
        price: Decimal,
        #[arg(long, short = 't')]
        tif: Option<Tif>,
        #[arg(long)]
        post_only: bool,
        #[arg(long)]
        reduce_only: bool,
        #[arg(long, value_parser = parse_positive_decimal)]
        sl: Option<Decimal>,
        #[arg(long, value_parser = parse_positive_decimal)]
        tp: Option<Decimal>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Place a market order (slippage-protected IOC).
    Market {
        side: Side,
        amount: Amount,
        #[arg(long, value_parser = parse_slippage_bps)]
        slippage_bps: Option<u32>,
        #[arg(long)]
        reduce_only: bool,
        #[arg(long, value_parser = parse_positive_decimal)]
        sl: Option<Decimal>,
        #[arg(long, value_parser = parse_positive_decimal)]
        tp: Option<Decimal>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Place or cancel a native Hyperliquid TWAP.
    #[command(
        after_help = "The exchange schedules slices. Use the TWAP ID to check status or stop future slices.\n\n  twap buy 108$ --minutes 5 -s BTC\n  twap sell 0.01 --minutes 30 --randomize --reduce-only -s BTC\n  query twap [TWAP_ID] [-s SYMBOL]\n  twap cancel <TWAP_ID> -s BTC"
    )]
    Twap {
        #[command(subcommand)]
        cmd: TwapCmd,
    },
    /// Shorthand for `market buy <AMOUNT>`.
    Buy {
        amount: Amount,
        #[arg(long, value_parser = parse_slippage_bps)]
        slippage_bps: Option<u32>,
        #[arg(long)]
        reduce_only: bool,
        #[arg(long, value_parser = parse_positive_decimal)]
        sl: Option<Decimal>,
        #[arg(long, value_parser = parse_positive_decimal)]
        tp: Option<Decimal>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Shorthand for `market sell <AMOUNT>`.
    Sell {
        amount: Amount,
        #[arg(long, value_parser = parse_slippage_bps)]
        slippage_bps: Option<u32>,
        #[arg(long)]
        reduce_only: bool,
        #[arg(long, value_parser = parse_positive_decimal)]
        sl: Option<Decimal>,
        #[arg(long, value_parser = parse_positive_decimal)]
        tp: Option<Decimal>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Place a stop-market or stop-limit trigger order.
    Stop {
        side: Side,
        #[arg(value_parser = parse_positive_decimal)]
        trigger: Decimal,
        #[arg(long, short = 'a')]
        amount: Option<Amount>,
        #[arg(long, value_parser = parse_positive_decimal)]
        limit: Option<Decimal>,
        #[arg(long)]
        reduce_only: bool,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Place a take-profit market or limit trigger order.
    Take {
        side: Side,
        #[arg(value_parser = parse_positive_decimal)]
        trigger: Decimal,
        #[arg(long, short = 'a')]
        amount: Option<Amount>,
        #[arg(long, value_parser = parse_positive_decimal)]
        limit: Option<Decimal>,
        #[arg(long)]
        reduce_only: bool,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Cancel one open order by venue ID or client order ID.
    Cancel {
        order_id: String,
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Cancel all open orders (for one symbol or all markets).
    CancelAll {
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Amend an open limit order's price and/or quantity.
    Amend {
        order_id: String,
        #[arg(long, short = 'p', value_parser = parse_positive_decimal)]
        price: Option<Decimal>,
        #[arg(long, short = 'a')]
        amount: Option<Amount>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Close an open position (or `--all` open positions).
    Close {
        amount: Option<Amount>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Update leverage and/or margin mode.
    Leverage {
        #[arg(value_parser = parse_positive_u32)]
        leverage: u32,
        #[arg(long)]
        mode: Option<MarginMode>,
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
    /// Query market data, account state, orders, positions, fills, or risk.
    Query {
        #[command(subcommand)]
        target: QueryTarget,
    },
    /// Query daemon audit events.
    Audit {
        #[command(subcommand)]
        cmd: AuditCmd,
    },
    /// Manage TypeScript strategies.
    Strat {
        #[command(subcommand)]
        cmd: StratCmd,
    },
    /// Inspect or configure risk limits.
    Risk {
        #[command(subcommand)]
        cmd: RiskCmd,
    },
    /// Halt all new opening orders (allows reduce-only exits and cancels).
    Halt,
    /// Resume opening orders after a halt.
    Resume,
    /// Emergency kill-switch: halt, freeze strategies, cancel all orders, optionally force-close positions.
    Nuke {
        #[arg(long)]
        force: bool,
        #[arg(long, short = 's')]
        symbol: Option<String>,
    },
}

#[derive(Parser)]
#[command(name = "velo", about = "Velo HFT command grammar")]
struct CommandCli {
    #[command(subcommand)]
    command: Command,
}

impl Command {
    pub fn canonical_name(&self) -> &'static str {
        crate::json_envelope::canonical_command_name(self)
    }

    /// Canonicalizes shorthand variants (`Buy`/`Sell`) into `Market`.
    #[must_use]
    pub fn canonicalize(self) -> Self {
        match self {
            Self::Buy {
                amount,
                slippage_bps,
                reduce_only,
                sl,
                tp,
                symbol,
                ttl_ms,
            } => Self::Market {
                side: Side::Buy,
                amount,
                slippage_bps,
                reduce_only,
                sl,
                tp,
                symbol,
                ttl_ms,
            },
            Self::Sell {
                amount,
                slippage_bps,
                reduce_only,
                sl,
                tp,
                symbol,
                ttl_ms,
            } => Self::Market {
                side: Side::Sell,
                amount,
                slippage_bps,
                reduce_only,
                sl,
                tp,
                symbol,
                ttl_ms,
            },
            other => other,
        }
    }

    /// Parses a single REPL line via [`split_repl_args`] and `clap`.
    pub fn parse_repl(line: &str) -> Result<Self, CommandError> {
        let tokens =
            split_repl_args(line).map_err(|msg| CommandError::new("invalid_command", msg))?;
        if tokens.is_empty() {
            return Err(CommandError::new("invalid_command", "Empty command"));
        }
        Self::parse_tokens(&tokens)
    }

    /// Parses pre-split argv tokens (without leading binary name) into a canonical [`Command`].
    pub fn parse_tokens<S: AsRef<str>>(tokens: &[S]) -> Result<Self, CommandError> {
        let mut args: Vec<_> = tokens.iter().map(AsRef::as_ref).collect();
        // Accept the original native TWAP grammar used by testnet scripts.
        // Only translate flags directly after the duration, never symbol values.
        match args.as_slice() {
            ["cancel", "twap", ..] => args.swap(0, 1),
            ["twap", "buy" | "sell", _, "over", _, ..] => {
                args[3] = "--minutes";
                for flag in &mut args[5..] {
                    *flag = match *flag {
                        "randomize" => "--randomize",
                        "reduce" => "--reduce-only",
                        _ => break,
                    };
                }
            }
            _ => {}
        }
        CommandCli::try_parse_from(std::iter::once("velo").chain(args))
            .map(|cli| cli.command.canonicalize())
            .map_err(|err| CommandError::new("invalid_command", err.to_string()))
    }

    /// Renders top-level or nested `clap` help, e.g. `twap buy`.
    pub fn render_help(topic: Option<&str>) -> Result<String, CommandError> {
        let mut root = CommandCli::command();
        root.build();
        let mut cmd = &mut root;
        if let Some(topic) = topic {
            for name in topic.split_ascii_whitespace() {
                if !cmd.has_subcommands() {
                    break;
                }
                cmd = cmd.find_subcommand_mut(name).ok_or_else(|| {
                    CommandError::new(
                        "unknown_command",
                        format!("Unknown command {topic:?}. Type `help` to list commands."),
                    )
                })?;
            }
        }
        Ok(cmd.render_help().to_string())
    }

    /// Returns `true` if this command submits one or more new orders.
    #[must_use]
    pub const fn creates_order(&self) -> bool {
        matches!(
            self,
            Self::Limit { .. }
                | Self::Market { .. }
                | Self::Twap {
                    cmd: TwapCmd::Buy(_) | TwapCmd::Sell(_),
                }
                | Self::Buy { .. }
                | Self::Sell { .. }
                | Self::Stop { .. }
                | Self::Take { .. }
                | Self::Close { .. }
        )
    }

    /// Returns the explicit symbol attached to this command, if any.
    #[must_use]
    pub fn explicit_symbol(&self) -> Option<&str> {
        match self {
            Self::Use { symbol, .. }
            | Self::Limit { symbol, .. }
            | Self::Market { symbol, .. }
            | Self::Buy { symbol, .. }
            | Self::Sell { symbol, .. }
            | Self::Stop { symbol, .. }
            | Self::Take { symbol, .. }
            | Self::Cancel { symbol, .. }
            | Self::CancelAll { symbol }
            | Self::Amend { symbol, .. }
            | Self::Close { symbol, .. }
            | Self::Leverage { symbol, .. }
            | Self::Nuke { symbol, .. }
            | Self::Strat {
                cmd: StratCmd::Start { symbol, .. },
            } => symbol.as_deref(),
            Self::Twap { cmd } => match cmd {
                TwapCmd::Buy(args) | TwapCmd::Sell(args) => args.symbol.as_deref(),
                TwapCmd::Cancel { symbol, .. } => symbol.as_deref(),
            },
            Self::Query { target } => target.symbol(),
            Self::Audit { .. }
            | Self::Strat { .. }
            | Self::Risk { .. }
            | Self::Halt
            | Self::Resume => None,
        }
    }

    /// Returns `true` when this command requires a resolved instrument (either explicit `-s` or session `use`).
    #[must_use]
    pub fn requires_symbol(&self) -> bool {
        match self {
            Self::Limit { .. }
            | Self::Market { .. }
            | Self::Twap { .. }
            | Self::Buy { .. }
            | Self::Sell { .. }
            | Self::Stop { .. }
            | Self::Take { .. }
            | Self::Cancel { .. }
            | Self::Amend { .. }
            | Self::Leverage { .. } => true,
            Self::Close { all, .. } => !*all,
            Self::Query { target } => matches!(
                target,
                QueryTarget::Instrument { .. }
                    | QueryTarget::Quote { .. }
                    | QueryTarget::Book { .. }
            ),
            _ => false,
        }
    }
}

/// Splits a REPL line into argv tokens supporting single/double quotes and backslash escapes.
pub fn split_repl_args(line: &str) -> Result<Vec<String>, String> {
    let (mut tokens, mut current, mut in_token, mut quote) =
        (Vec::new(), String::new(), false, None);
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(q) => {
                if ch == '\\' && q == '"' {
                    if let Some(&next) = chars.peek()
                        && matches!(next, '"' | '\\')
                    {
                        current.push(chars.next().unwrap());
                    } else {
                        current.push(ch);
                    }
                } else if ch == q {
                    quote = None;
                } else {
                    current.push(ch);
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    in_token = true;
                }
                c if c.is_ascii_whitespace() => {
                    if in_token {
                        tokens.push(std::mem::take(&mut current));
                        in_token = false;
                    }
                }
                _ => {
                    current.push(ch);
                    in_token = true;
                }
            },
        }
    }
    if let Some(q) = quote {
        return Err(format!("Unterminated {q} quote in command line"));
    }
    if in_token {
        tokens.push(current);
    }
    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn amount_parses_base_quote_usd_and_percent_and_rejects_invalid() {
        assert_eq!(
            "0.01".parse::<Amount>().unwrap(),
            Amount::Base("0.01".parse().unwrap())
        );
        assert_eq!(
            "500$".parse::<Amount>().unwrap(),
            Amount::QuoteUsd("500".parse().unwrap())
        );
        assert_eq!(
            "25%".parse::<Amount>().unwrap(),
            Amount::Percent("25".parse().unwrap())
        );
        assert_eq!(
            "100%".parse::<Amount>().unwrap(),
            Amount::Percent("100".parse().unwrap())
        );
        for bad in ["", "0", "-1", "0$", "0%", "100.1%", "abc", "1e3"] {
            assert!(bad.parse::<Amount>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn split_repl_args_handles_quotes_and_rejects_unterminated() {
        assert_eq!(
            split_repl_args(r#"data load "C:\data\my dir\book.parquet" --from 1000 --to 2000"#)
                .unwrap(),
            vec![
                "data",
                "load",
                r"C:\data\my dir\book.parquet",
                "--from",
                "1000",
                "--to",
                "2000"
            ]
        );
        assert_eq!(
            split_repl_args("strat start mm -p 'spread=1.5' -p \"note=hi \\\"there\\\"\"").unwrap(),
            vec![
                "strat",
                "start",
                "mm",
                "-p",
                "spread=1.5",
                "-p",
                "note=hi \"there\""
            ]
        );
        assert!(split_repl_args("data load \"unterminated").is_err());
    }

    #[test]
    fn clap_commands_parse_and_roundtrip_json() {
        let cases = [
            "use BTC",
            "use --clear",
            "limit buy 0.01 49500 -t alo --post-only -s BTC --ttl-ms 250",
            "market sell 500$ --slippage-bps 25 --reduce-only -s ETH",
            "twap buy 108$ --minutes 5 -s BTC",
            "twap sell 0.01 --minutes 10080 --randomize --reduce-only -s BTC",
            "twap cancel 42 -s BTC",
            "query twap",
            "query twap 42 -s BTC",
            "buy 0.05 -s BTC",
            "sell 25% --reduce-only",
            "stop sell 48000 -a 0.01 --limit 47900 --reduce-only",
            "cancel VELO-1 -s BTC",
            "cancel-all -s BTC",
            "amend VELO-1 -p 49600 -a 0.02",
            "close 50% -s BTC",
            "close --all",
            "leverage 10 --mode isolated -s BTC",
            "query instruments --page 2",
            "query quote BTC",
            "query book BTC --depth 5",
            "query balance",
            "query positions",
            "query orders",
            "query order 12345",
            "query fills",
            "query risk",
            "query status",
            "strat start mm --bind leg1=BTC,leg2=ETH --candle 1m -p spread=2 -p active=true",
            "strat start mm --symbol BTC --candle 1m:mid --bar-source auto",
            "strat start mm --symbol BTC --candle 1m --bar-source external",
            "strat start mm --bind leg1=BTC,leg2=ETH --bar-source internal",
            "strat set run-1 -p spread=3",
            "strat status --watch",
            "risk set --strategy VELO-STRAT-1 --max-daily-loss 50 --max-consecutive-rejections 3",
            "risk set --min-liquidation-buffer-bps 500",
            "risk set --max-daily-loss 500 --max-drawdown-pct 5 --max-open-orders 20 --max-cancel-rate 50/00:00:01",
            "risk clear",
            "halt",
            "resume",
            "nuke --force",
        ];
        for line in cases {
            let cmd = Command::parse_repl(line).unwrap_or_else(|e| panic!("failed {line:?}: {e}"));
            let wire = serde_json::to_vec(&cmd).unwrap();
            let decoded: Command = serde_json::from_slice(&wire).unwrap();
            assert_eq!(decoded, cmd, "{line}");
        }
        assert!(matches!(
            Command::parse_repl("buy 0.05 -s BTC").unwrap(),
            Command::Market {
                side: Side::Buy,
                ..
            }
        ));
    }

    #[test]
    fn twap_parses_native_actions_and_legacy_syntax() {
        let buy = Command::parse_repl("twap buy 108$ --minutes 5 -s BTC").unwrap();
        assert_eq!(
            buy,
            Command::Twap {
                cmd: TwapCmd::Buy(TwapArgs {
                    amount: Amount::QuoteUsd(Decimal::from(108)),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                    symbol: Some("BTC".into()),
                }),
            }
        );
        assert!(buy.creates_order() && buy.requires_symbol());
        assert_eq!(buy.explicit_symbol(), Some("BTC"));
        let sell = Command::parse_repl("twap sell 1 over 10 randomize reduce").unwrap();
        assert_eq!(
            sell,
            Command::parse_repl("twap sell 1 --minutes 10 --randomize --reduce-only").unwrap()
        );
        assert!(sell.creates_order() && sell.requires_symbol());
        assert_eq!(sell.explicit_symbol(), None);

        let cancel = Command::parse_repl("cancel twap 42 -s ETH").unwrap();
        assert_eq!(
            cancel,
            Command::parse_repl("twap cancel 42 -s ETH").unwrap()
        );
        assert!(!cancel.creates_order() && cancel.requires_symbol());
        assert_eq!(cancel.explicit_symbol(), Some("ETH"));
        assert!(matches!(
            Command::parse_repl("cancel 42 -s ETH").unwrap(),
            Command::Cancel { .. }
        ));
        let query = Command::parse_repl("query twap 42 -s BTC").unwrap();
        assert!(!query.creates_order() && !query.requires_symbol());
        assert_eq!(query.explicit_symbol(), Some("BTC"));
        assert!(matches!(
            query,
            Command::Query {
                target: QueryTarget::Twap {
                    twap_id: Some(42),
                    ..
                }
            }
        ));
    }

    #[test]
    fn twap_rejects_invalid_parameters_before_dispatch() {
        for line in [
            "twap buy 1",
            "twap buy 1 --minutes 4",
            "twap sell 1 over 10081",
            "twap buy 1 --minutes 5.5",
            "twap buy 1 into 10",
            "twap buy 0 --minutes 5",
            "twap sell 50% over 5 reduce",
            "twap cancel 0",
            "cancel twap abc",
            "query twap 0",
        ] {
            assert!(Command::parse_repl(line).is_err(), "{line}");
        }
    }
}
