use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::OrderSide,
    events::{
        OrderAccepted, OrderCanceled, OrderDenied, OrderFilled, OrderRejected, OrderTriggered,
        PositionChanged, PositionClosed, PositionOpened,
    },
    identifiers::{InstrumentId, StrategyId},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::{CommandError, SmartOrderSummary};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StrategyHostRequest {
    Start {
        session: crate::strategy_wire::Session,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bar_type: Option<BarType>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        indicator_bars: BTreeMap<String, BarType>,
        bar_type_table: Vec<BarType>,
    },
    Quote {
        quote: QuoteTick,
    },
    TradeTick {
        trade: TradeTick,
    },
    BookDeltas {
        deltas: Box<OrderBookDeltas>,
    },
    Bar {
        bar: Bar,
    },
    Execution {
        execution: Box<StrategyExecutionEvent>,
    },
    Stop,
    FinishStop,
    QueryResult {
        id: u32,
        result: StrategyQueryResult,
    },
    TradeResult {
        id: u32,
        result: StrategyTradeResult,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StrategyHostReply {
    Ready {
        callbacks: StrategyMarketCallbacks,
        #[serde(default)]
        indicators: StrategyIndicatorSubscriptions,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        execution_callbacks: bool,
    },
    Completed {
        logs: Vec<String>,
    },
    Failed {
        message: String,
    },
    Query {
        id: u32,
        query: StrategyQuery,
    },
    Trade {
        id: u32,
        trade: StrategyTrade,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<u32>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SmartOrderEvent {
    pub strategy_id: StrategyId,
    pub instrument_id: InstrumentId,
    pub parent: SmartOrderSummary,
}

/// Strategy-owned execution events backed by the corresponding Nautilus model types.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum StrategyExecutionEvent {
    OrderAccepted(OrderAccepted),
    OrderCanceled(OrderCanceled),
    OrderDenied(OrderDenied),
    OrderFilled(OrderFilled),
    OrderRejected(OrderRejected),
    OrderTriggered(OrderTriggered),
    PositionOpened(PositionOpened),
    PositionChanged(PositionChanged),
    PositionClosed(PositionClosed),
    SmartOrderUpdated(Box<SmartOrderEvent>),
}

impl StrategyExecutionEvent {
    pub fn owner(&self) -> (StrategyId, InstrumentId) {
        match self {
            Self::OrderAccepted(e) => (e.strategy_id, e.instrument_id),
            Self::OrderCanceled(e) => (e.strategy_id, e.instrument_id),
            Self::OrderDenied(e) => (e.strategy_id, e.instrument_id),
            Self::OrderFilled(e) => (e.strategy_id, e.instrument_id),
            Self::OrderRejected(e) => (e.strategy_id, e.instrument_id),
            Self::OrderTriggered(e) => (e.strategy_id, e.instrument_id),
            Self::PositionOpened(e) => (e.strategy_id, e.instrument_id),
            Self::PositionChanged(e) => (e.strategy_id, e.instrument_id),
            Self::PositionClosed(e) => (e.strategy_id, e.instrument_id),
            Self::SmartOrderUpdated(e) => (e.strategy_id, e.instrument_id),
        }
    }

    #[must_use]
    pub const fn is_smart_order_event(&self) -> bool {
        matches!(self, Self::SmartOrderUpdated(_))
    }
}

/// Market callbacks registered by a strategy when its host loads the module.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct StrategyMarketCallbacks {
    pub quote: bool,
    pub trade: bool,
    pub book_deltas: bool,
    pub bar: bool,
}

/// Additional market data required by declared indicators.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyIndicatorSubscriptions {
    /// The bar flag indicates an indicator that inherits the strategy's main period.
    pub inputs: StrategyMarketCallbacks,
    pub timeframes: Vec<String>,
}

pub const SIMULATED_PENDING_TRADES: usize = 8;
pub const LIVE_PENDING_TRADES: usize = 128;
pub const MAX_STRATEGY_BATCH_ORDERS: usize = 50;
pub const STRATEGY_PENDING_TRADES_ENV: &str = "VELO_STRATEGY_PENDING_TRADES";
pub const STRATEGY_STOP_TIMEOUT: Duration = Duration::from_secs(30);
/// Total daemon-side wall-clock budget for a strategy `handover` operation.
/// Strictly shorter than [`HANDOVER_CLI_TIMEOUT`] so `velod` always settles and replies
/// (aborting fail-closed if exceeded) before the CLI transport timeout can fire.
pub const HANDOVER_DAEMON_TIMEOUT: Duration = Duration::from_secs(25);
/// CLI IPC transport timeout for `handover` commands (strictly greater than
/// [`HANDOVER_DAEMON_TIMEOUT`] so the CLI never times out while the daemon continues).
pub const HANDOVER_CLI_TIMEOUT: Duration = Duration::from_secs(45);

/// One order leg inside [`StrategyTrade::Batch`], submitted together as a single `SubmitOrderList`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyBatchOrder {
    Market {
        side: OrderSide,
        amount: String,
        slippage_bps: Option<u32>,
        #[serde(default)]
        reduce_only: bool,
    },
    Limit {
        side: OrderSide,
        amount: String,
        price: String,
        tif: Option<StrategyTimeInForce>,
        #[serde(default)]
        reduce_only: bool,
    },
    Stop {
        side: OrderSide,
        amount: String,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Take {
        side: OrderSide,
        amount: String,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
}

/// The daemon binds every operation to the run's account and instrument.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyTrade {
    Market {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        slippage_bps: Option<u32>,
        sl: Option<String>,
        tp: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Limit {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        price: String,
        tif: Option<StrategyTimeInForce>,
        sl: Option<String>,
        tp: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Stop {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: Option<String>,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Take {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Scale {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        slices: u32,
        from: String,
        to: String,
        cubic: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Twap {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        minutes: u32,
        #[serde(default)]
        randomize: bool,
        #[serde(default)]
        reduce_only: bool,
    },
    Trailing {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        distance: String,
        activation_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Cancel {
        instrument_id: InstrumentId,
        order_id: String,
    },
    Amend {
        instrument_id: InstrumentId,
        order_id: String,
        price: Option<String>,
        amount: Option<String>,
    },
    CancelAll {
        instrument_id: InstrumentId,
    },
    CancelAllOwned {},
    CancelTwap {
        instrument_id: InstrumentId,
        twap_id: String,
    },
    Close {
        instrument_id: InstrumentId,
        amount: Option<String>,
    },
    Protect {
        instrument_id: InstrumentId,
        amount: Option<String>,
        sl: String,
        tp: String,
    },
    Batch {
        instrument_id: InstrumentId,
        orders: Vec<StrategyBatchOrder>,
    },
    Chase {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        target: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repeg_threshold_ticks: Option<u32>,
        #[serde(default)]
        reduce_only: bool,
    },
    Swarm {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        slices: u32,
        #[serde(default)]
        irregular: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seed: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    LocalTwap {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        slices: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    CancelAlgo {
        instrument_id: InstrumentId,
        parent_id: String,
    },
}

impl StrategyTrade {
    pub fn target(&self) -> Option<InstrumentId> {
        match self {
            Self::Market { instrument_id, .. }
            | Self::Limit { instrument_id, .. }
            | Self::Stop { instrument_id, .. }
            | Self::Take { instrument_id, .. }
            | Self::Scale { instrument_id, .. }
            | Self::Twap { instrument_id, .. }
            | Self::Trailing { instrument_id, .. }
            | Self::Cancel { instrument_id, .. }
            | Self::Amend { instrument_id, .. }
            | Self::CancelAll { instrument_id, .. }
            | Self::CancelTwap { instrument_id, .. }
            | Self::Close { instrument_id, .. }
            | Self::Protect { instrument_id, .. }
            | Self::Batch { instrument_id, .. }
            | Self::Chase { instrument_id, .. }
            | Self::Swarm { instrument_id, .. }
            | Self::LocalTwap { instrument_id, .. }
            | Self::CancelAlgo { instrument_id, .. } => Some(*instrument_id),
            Self::CancelAllOwned {} => None,
        }
    }
    pub fn check_target(&self, id: InstrumentId) -> Result<(), CommandError> {
        if self.target().is_some_and(|target| target != id) {
            return Err(CommandError::new(
                "unauthorized_instrument",
                "Target outside the trading binding",
            ));
        }
        Ok(())
    }

    pub fn creates_order(&self) -> bool {
        !matches!(
            self,
            Self::Cancel { .. }
                | Self::CancelAll { .. }
                | Self::CancelAllOwned {}
                | Self::CancelTwap { .. }
                | Self::CancelAlgo { .. }
        )
    }

    #[must_use]
    pub const fn is_smart_order(&self) -> bool {
        matches!(
            self,
            Self::Chase { .. }
                | Self::Swarm { .. }
                | Self::LocalTwap { .. }
                | Self::CancelAlgo { .. }
        )
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StrategyTimeInForce {
    Gtc,
    Ioc,
    Alo,
}

impl StrategyTimeInForce {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gtc => "gtc",
            Self::Ioc => "ioc",
            Self::Alo => "alo",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum StrategyTradeResult {
    Ok {
        data: serde_json::Value,
        dependency_succeeded: bool,
    },
    Error {
        error: CommandError,
    },
}

/// Queries available to a strategy. Account identity is bound by the daemon.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyQuery {
    Quote {
        instrument_id: InstrumentId,
    },
    Instrument {
        instrument_id: InstrumentId,
    },
    Instruments {
        page: Option<u32>,
    },
    Balance {
        instrument: Option<String>,
    },
    Positions {
        instrument: Option<String>,
    },
    Orders {
        instrument: Option<String>,
    },
    Order {
        id: String,
        instrument: Option<String>,
    },
    History {
        instrument: Option<String>,
    },
    Fills {
        instrument: Option<String>,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
    Funding {
        instrument_id: InstrumentId,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
    Leverage {
        instrument_id: InstrumentId,
    },
    Twap {
        instrument_id: InstrumentId,
    },
    Algos {
        instrument: Option<String>,
    },
    Status,
    Pending,
    Risk,
}

impl StrategyQuery {
    pub fn instrument_id(&self) -> Option<InstrumentId> {
        match self {
            Self::Quote { instrument_id }
            | Self::Instrument { instrument_id }
            | Self::Funding { instrument_id, .. }
            | Self::Leverage { instrument_id }
            | Self::Twap { instrument_id } => Some(*instrument_id),
            _ => None,
        }
    }
    pub fn check_target(&self, id: InstrumentId) -> Result<(), CommandError> {
        if self
            .instrument_id()
            .is_some_and(|requested| requested != id)
        {
            return Err(CommandError::new(
                "unknown_instrument",
                "Instrument outside the data binding",
            ));
        }
        Ok(())
    }

    #[must_use]
    pub const fn is_smart_order(&self) -> bool {
        matches!(self, Self::Algos { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum StrategyQueryResult {
    Ok { data: serde_json::Value },
    Error { error: CommandError },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StrategyState {
    Starting,
    Running,
    Paused,
    Faulted,
    Stopped,
}

impl StrategyState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Faulted => "faulted",
            Self::Stopped => "stopped",
        }
    }
}

/// Built-in DSL and CLI keywords reserved against strategy custom command shadowing.
pub const RESERVED_STRATEGY_COMMANDS: &[&str] = &[
    "help",
    "use",
    "buy",
    "sell",
    "limit",
    "market",
    "stop",
    "take",
    "scale",
    "twap",
    "trailing",
    "cancel",
    "amend",
    "close",
    "protect",
    "nuke",
    "halt",
    "resume",
    "connect",
    "disconnect",
    "query",
    "strat",
    "replay",
    "handover",
    "resolve",
    "alias",
    "unalias",
    "indicator",
    "start",
    "status",
    "backtest",
    "bt",
    "chase",
    "swarm",
    "opt",
    "quit",
    "exit",
    "clear",
    "history",
    "leverage",
    "margin",
    "if",
];

pub const MAX_STRATEGY_PARAM_NAME_LEN: usize = 64;
pub const MAX_STRATEGY_COMMAND_NAME_LEN: usize = 64;
const MAX_JS_SAFE_INTEGER: i64 = (1i64 << 53) - 1;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StrategyParamType {
    Number,
    Integer,
    Decimal,
    Boolean,
    String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StrategyParamSpec {
    #[serde(rename = "type")]
    pub param_type: StrategyParamType,
    pub default: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "enum")]
    pub allowed: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StrategyCustomCommandArgSpec {
    #[serde(rename = "type")]
    pub arg_type: StrategyParamType,
    #[serde(default)]
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StrategyCustomCommandSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub args: BTreeMap<String, StrategyCustomCommandArgSpec>,
}

/// Validates a strategy parameter or custom-command argument identifier.
pub fn validate_param_name(name: &str) -> Result<(), String> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_STRATEGY_PARAM_NAME_LEN {
        return Err(format!(
            "Invalid strategy parameter name {name:?}: length must be 1..={MAX_STRATEGY_PARAM_NAME_LEN}"
        ));
    }
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return Err(format!(
            "Invalid strategy parameter name {name:?}: must start with an ASCII letter or '_'"
        ));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
    {
        return Err(format!(
            "Invalid strategy parameter name {name:?}: only ASCII letters, digits, '_', and '-' are allowed"
        ));
    }
    Ok(())
}

/// Validates a strategy custom command name against syntax rules and reserved keywords.
pub fn validate_custom_command_name(name: &str) -> Result<(), String> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_STRATEGY_COMMAND_NAME_LEN {
        return Err(format!(
            "Invalid strategy command name {name:?}: length must be 1..={MAX_STRATEGY_COMMAND_NAME_LEN}"
        ));
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(format!(
            "Invalid strategy command name {name:?}: must start with a lowercase ASCII letter"
        ));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
    {
        return Err(format!(
            "Invalid strategy command name {name:?}: must match [a-z][a-z0-9_-]*"
        ));
    }
    if RESERVED_STRATEGY_COMMANDS.contains(&name) {
        return Err(format!(
            "Strategy command name {name:?} conflicts with a built-in Velo command"
        ));
    }
    Ok(())
}

fn parse_strict_decimal(text: &str) -> Result<Decimal, String> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return Err("Decimal value cannot be empty".to_owned());
    }
    let mut i = 0;
    if bytes[0] == b'-' {
        i = 1;
        if i >= bytes.len() {
            return Err(format!("Invalid decimal string {text:?}"));
        }
    }
    let int_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == int_start {
        return Err(format!("Invalid decimal string {text:?}"));
    }
    if i < bytes.len() {
        if bytes[i] != b'.' {
            return Err(format!("Invalid decimal string {text:?}"));
        }
        i += 1;
        let frac_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == frac_start || i != bytes.len() {
            return Err(format!("Invalid decimal string {text:?}"));
        }
    }
    let parsed = Decimal::from_str_exact(text)
        .map_err(|err| format!("Invalid decimal string {text:?}: {err}"))?;
    Ok(if parsed.is_zero() {
        Decimal::ZERO
    } else {
        parsed.normalize()
    })
}

fn canonicalize_typed_value(
    label: &str,
    param_type: StrategyParamType,
    raw: &Value,
) -> Result<Value, String> {
    match param_type {
        StrategyParamType::Number => {
            let number = raw
                .as_f64()
                .filter(|v| v.is_finite())
                .ok_or_else(|| format!("{label} must be a finite number"))?;
            let number = if number == 0.0 { 0.0 } else { number };
            serde_json::Number::from_f64(number)
                .map(Value::Number)
                .ok_or_else(|| format!("{label} must be a finite number"))
        }
        StrategyParamType::Integer => {
            let integer = raw
                .as_i64()
                .or_else(|| raw.as_u64().and_then(|u| i64::try_from(u).ok()))
                .ok_or_else(|| format!("{label} must be an integer"))?;
            if !(-MAX_JS_SAFE_INTEGER..=MAX_JS_SAFE_INTEGER).contains(&integer) {
                return Err(format!("{label} must be a safe integer"));
            }
            Ok(Value::Number(integer.into()))
        }
        StrategyParamType::Decimal => {
            let text = raw
                .as_str()
                .ok_or_else(|| format!("{label} must be a decimal string"))?;
            let decimal = parse_strict_decimal(text).map_err(|err| format!("{label}: {err}"))?;
            Ok(Value::String(decimal.to_string()))
        }
        StrategyParamType::Boolean => raw
            .as_bool()
            .map(Value::Bool)
            .ok_or_else(|| format!("{label} must be a boolean")),
        StrategyParamType::String => raw
            .as_str()
            .map(|s| Value::String(s.to_owned()))
            .ok_or_else(|| format!("{label} must be a string")),
    }
}

fn check_bounds_and_enum(
    label: &str,
    spec: &StrategyParamSpec,
    canonical: &Value,
) -> Result<(), String> {
    match spec.param_type {
        StrategyParamType::Number => {
            let val = canonical.as_f64().expect("canonical number");
            if let Some(min) = spec.min.as_ref().and_then(Value::as_f64)
                && val < min
            {
                return Err(format!("{label} value {val} is below min {min}"));
            }
            if let Some(max) = spec.max.as_ref().and_then(Value::as_f64)
                && val > max
            {
                return Err(format!("{label} value {val} exceeds max {max}"));
            }
            if let Some(allowed) = &spec.allowed
                && !allowed
                    .iter()
                    .any(|item| item.as_f64().is_some_and(|a| a == val))
            {
                return Err(format!("{label} value {val} is not in allowed enum values"));
            }
        }
        StrategyParamType::Integer => {
            let val = canonical.as_i64().expect("canonical integer");
            if let Some(min) = spec.min.as_ref().and_then(Value::as_i64)
                && val < min
            {
                return Err(format!("{label} value {val} is below min {min}"));
            }
            if let Some(max) = spec.max.as_ref().and_then(Value::as_i64)
                && val > max
            {
                return Err(format!("{label} value {val} exceeds max {max}"));
            }
            if let Some(allowed) = &spec.allowed
                && !allowed.iter().any(|item| item.as_i64() == Some(val))
            {
                return Err(format!("{label} value {val} is not in allowed enum values"));
            }
        }
        StrategyParamType::Decimal => {
            let text = canonical.as_str().expect("canonical decimal");
            let val = parse_strict_decimal(text)?;
            if let Some(min_text) = spec.min.as_ref().and_then(Value::as_str) {
                let min = parse_strict_decimal(min_text)?;
                if val < min {
                    return Err(format!("{label} value {val} is below min {min}"));
                }
            }
            if let Some(max_text) = spec.max.as_ref().and_then(Value::as_str) {
                let max = parse_strict_decimal(max_text)?;
                if val > max {
                    return Err(format!("{label} value {val} exceeds max {max}"));
                }
            }
            if let Some(allowed) = &spec.allowed {
                let mut matched = false;
                for item in allowed {
                    if let Some(s) = item.as_str()
                        && let Ok(d) = parse_strict_decimal(s)
                        && d == val
                    {
                        matched = true;
                        break;
                    }
                }
                if !matched {
                    return Err(format!("{label} value {val} is not in allowed enum values"));
                }
            }
        }
        StrategyParamType::Boolean => {
            if let Some(allowed) = &spec.allowed
                && !allowed.contains(canonical)
            {
                return Err(format!("{label} value is not in allowed enum values"));
            }
        }
        StrategyParamType::String => {
            if let Some(allowed) = &spec.allowed
                && !allowed.contains(canonical)
            {
                return Err(format!(
                    "{label} value {} is not in allowed enum values",
                    canonical
                ));
            }
        }
    }
    Ok(())
}

/// A validated strategy parameter schema and its default values.
type ValidatedParamSchema = (BTreeMap<String, StrategyParamSpec>, BTreeMap<String, Value>);

/// Validates and canonicalizes a strategy parameter schema and its default values.
pub fn validate_param_schema(
    raw: BTreeMap<String, StrategyParamSpec>,
) -> Result<ValidatedParamSchema, String> {
    let mut validated_schema = BTreeMap::new();
    let mut defaults = BTreeMap::new();

    for (name, mut spec) in raw {
        validate_param_name(&name)?;
        let label = format!("Parameter '{name}'");
        if matches!(
            spec.param_type,
            StrategyParamType::Boolean | StrategyParamType::String
        ) && (spec.min.is_some() || spec.max.is_some())
        {
            return Err(format!(
                "{label} of type {:?} cannot specify min or max",
                spec.param_type
            ));
        }

        if let Some(min_val) = &spec.min {
            spec.min = Some(canonicalize_typed_value(
                &format!("{label} min"),
                spec.param_type,
                min_val,
            )?);
        }
        if let Some(max_val) = &spec.max {
            spec.max = Some(canonicalize_typed_value(
                &format!("{label} max"),
                spec.param_type,
                max_val,
            )?);
        }
        if let (Some(min_val), Some(max_val)) = (&spec.min, &spec.max) {
            let min_gt_max = match spec.param_type {
                StrategyParamType::Number => {
                    min_val.as_f64().expect("min") > max_val.as_f64().expect("max")
                }
                StrategyParamType::Integer => {
                    min_val.as_i64().expect("min") > max_val.as_i64().expect("max")
                }
                StrategyParamType::Decimal => {
                    parse_strict_decimal(min_val.as_str().expect("min"))?
                        > parse_strict_decimal(max_val.as_str().expect("max"))?
                }
                StrategyParamType::Boolean | StrategyParamType::String => false,
            };
            if min_gt_max {
                return Err(format!("{label} min cannot be greater than max"));
            }
        }

        if let Some(allowed) = &spec.allowed {
            if allowed.is_empty() {
                return Err(format!("{label} enum must contain at least one value"));
            }
            let mut canonical_allowed = Vec::with_capacity(allowed.len());
            for item in allowed {
                let canonical_item = canonicalize_typed_value(
                    &format!("{label} enum entry"),
                    spec.param_type,
                    item,
                )?;
                canonical_allowed.push(canonical_item);
            }
            spec.allowed = Some(canonical_allowed);
        }

        let canonical_default =
            canonicalize_typed_value(&format!("{label} default"), spec.param_type, &spec.default)?;
        check_bounds_and_enum(&format!("{label} default"), &spec, &canonical_default)?;
        spec.default = canonical_default.clone();
        defaults.insert(name.clone(), canonical_default);
        validated_schema.insert(name, spec);
    }

    Ok((validated_schema, defaults))
}

/// Validates and canonicalizes a single parameter value against its declared spec.
pub fn validate_param_value(
    name: &str,
    spec: &StrategyParamSpec,
    raw: &Value,
) -> Result<Value, String> {
    let label = format!("Parameter '{name}'");
    let canonical = canonicalize_typed_value(&label, spec.param_type, raw)?;
    check_bounds_and_enum(&label, spec, &canonical)?;
    Ok(canonical)
}

/// Atomically validates a batch of parameter updates against `schema`, returning the full
/// candidate parameter map if every entry is valid.
pub fn validate_param_updates(
    schema: &BTreeMap<String, StrategyParamSpec>,
    current: &BTreeMap<String, Value>,
    updates: &BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Value>, String> {
    if updates.is_empty() {
        return Err("At least one parameter update is required".to_owned());
    }
    let mut next = current.clone();
    for (name, raw) in updates {
        let spec = schema
            .get(name)
            .ok_or_else(|| format!("Unknown strategy parameter '{name}'"))?;
        let canonical = validate_param_value(name, spec, raw)?;
        next.insert(name.clone(), canonical);
    }
    Ok(next)
}

/// Validates a strategy's declared custom commands (names, reserved keywords, duplicates, arg specs).
pub fn validate_command_specs(
    raw: Vec<StrategyCustomCommandSpec>,
) -> Result<Vec<StrategyCustomCommandSpec>, String> {
    let mut seen = BTreeSet::new();
    let mut validated = Vec::with_capacity(raw.len());
    for mut spec in raw {
        validate_custom_command_name(&spec.name)?;
        if !seen.insert(spec.name.clone()) {
            return Err(format!("Duplicate strategy command name {:?}", spec.name));
        }
        let mut validated_args = BTreeMap::new();
        for (arg_name, mut arg_spec) in spec.args {
            validate_param_name(&arg_name)?;
            if let Some(default_val) = &arg_spec.default {
                let canonical = canonicalize_typed_value(
                    &format!("Command '{}' argument '{}' default", spec.name, arg_name),
                    arg_spec.arg_type,
                    default_val,
                )?;
                arg_spec.default = Some(canonical);
            }
            validated_args.insert(arg_name, arg_spec);
        }
        spec.args = validated_args;
        validated.push(spec);
    }
    Ok(validated)
}

/// Validates and fills defaults for arguments passed to a custom strategy command.
pub fn validate_command_args(
    spec: &StrategyCustomCommandSpec,
    raw_args: &BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Value>, String> {
    for arg_name in raw_args.keys() {
        if !spec.args.contains_key(arg_name) {
            return Err(format!(
                "Unknown argument '{arg_name}' for strategy command '{}'",
                spec.name
            ));
        }
    }
    let mut resolved = BTreeMap::new();
    for (arg_name, arg_spec) in &spec.args {
        if let Some(raw) = raw_args.get(arg_name) {
            let canonical = canonicalize_typed_value(
                &format!("Command '{}' argument '{arg_name}'", spec.name),
                arg_spec.arg_type,
                raw,
            )?;
            resolved.insert(arg_name.clone(), canonical);
        } else if let Some(default_val) = &arg_spec.default {
            resolved.insert(arg_name.clone(), default_val.clone());
        } else if arg_spec.required {
            return Err(format!(
                "Missing required argument '{arg_name}' for strategy command '{}'",
                spec.name
            ));
        }
    }
    Ok(resolved)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyStatus {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_id: Option<InstrumentId>,
    pub run_id: String,
    pub version: String,
    pub state: StrategyState,
    pub quotes_processed: u64,
    #[serde(default)]
    pub trades_processed: u64,
    #[serde(default)]
    pub book_updates_processed: u64,
    #[serde(default)]
    pub bars_processed: u64,
    #[serde(default)]
    pub market_events_dropped: u64,
    #[serde(default)]
    pub bars_dropped: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candle_interval: Option<String>,
    pub recent_logs: Vec<String>,
    pub last_error: Option<String>,
    #[serde(default)]
    pub param_version: u64,
    #[serde(default)]
    pub params: BTreeMap<String, Value>,
    #[serde(default)]
    pub param_schema: BTreeMap<String, StrategyParamSpec>,
    #[serde(default)]
    pub commands: Vec<StrategyCustomCommandSpec>,
    #[serde(default)]
    pub run_epoch: u64,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn strategy_queries_only_accept_declared_read_only_arguments() {
        let wire = json!({
            "event": "query",
            "id": 3,
            "query": {"kind": "order", "id": "9007199254740993"}
        });
        assert_eq!(
            serde_json::from_value::<StrategyHostReply>(wire).unwrap(),
            StrategyHostReply::Query {
                id: 3,
                query: StrategyQuery::Order {
                    id: "9007199254740993".into(),
                    instrument: None,
                },
            }
        );
        for query in [
            json!({"kind": "place_order", "side": "buy"}),
            json!({"kind": "balance", "account": "different-account"}),
        ] {
            assert!(serde_json::from_value::<StrategyQuery>(query).is_err());
        }
    }

    #[test]
    fn strategy_start_binds_the_instrument() {
        let start = StrategyHostRequest::Start {
            session: crate::strategy_wire::Session::all(InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            )),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: vec![],
        };
        let wire = serde_json::to_value(&start).unwrap();
        assert_eq!(
            wire["session"]["instrument_table"][0],
            "BTC-USD-PERP.HYPERLIQUID"
        );
        assert_eq!(
            serde_json::from_value::<StrategyHostRequest>(wire).unwrap(),
            start
        );
    }

    #[test]
    fn native_trade_tick_is_distinct_from_a_trade_request_and_receipt() {
        use nautilus_model::{
            enums::AggressorSide,
            identifiers::TradeId,
            types::{Price, Quantity},
        };
        let trade = TradeTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("44000.20"),
            Quantity::from("0.00400"),
            AggressorSide::Sell,
            TradeId::new("9007199254740993"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let request = StrategyHostRequest::TradeTick { trade };
        let wire = serde_json::to_value(&request).unwrap();
        assert_eq!(wire["event"], "trade_tick");
        assert_eq!(wire["trade"]["type"], "TradeTick");
        assert_eq!(wire["trade"]["trade_id"], "9007199254740993");
        assert_eq!(
            serde_json::from_value::<StrategyHostRequest>(wire).unwrap(),
            request
        );
    }

    #[test]
    fn strategy_batch_trade_round_trips_mixed_order_legs() {
        let trade = StrategyTrade::Batch {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            orders: vec![
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "49900".into(),
                    tif: Some(StrategyTimeInForce::Alo),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    price: "50100".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: true,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    slippage_bps: Some(25),
                    reduce_only: false,
                },
            ],
        };
        assert!(trade.creates_order());
        let wire = serde_json::to_value(&trade).unwrap();
        assert_eq!(wire["kind"], "batch");
        assert_eq!(wire["orders"].as_array().unwrap().len(), 3);
        assert_eq!(
            serde_json::from_value::<StrategyTrade>(wire).unwrap(),
            trade
        );
    }

    #[test]
    fn strategy_status_defaults_drop_counters_for_backward_compat() {
        let legacy = json!({
            "name": "candle_perf",
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "run_id": "1-1",
            "version": "v1",
            "state": "running",
            "quotes_processed": 0,
            "trades_processed": 0,
            "book_updates_processed": 0,
            "bars_processed": 42,
            "candle_interval": "1m",
            "recent_logs": [],
            "last_error": null
        });
        let status: StrategyStatus = serde_json::from_value(legacy).unwrap();
        assert_eq!(status.bars_processed, 42);
        assert_eq!(status.market_events_dropped, 0);
        assert_eq!(status.bars_dropped, 0);

        let wire = serde_json::to_value(&status).unwrap();
        assert_eq!(wire["market_events_dropped"], 0);
        assert_eq!(wire["bars_dropped"], 0);
    }
}
