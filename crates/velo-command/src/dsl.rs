//! Typed, side-effect-free syntax for command input and layout bindings.

mod expr;
mod help;
mod lex;
mod parser;

use std::collections::BTreeMap;

use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::ClientOrderId,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::strategy::StrategyParamType;

pub use help::{COMMAND_HELP, COMMAND_HELP_NOTES, CommandHelp, help_for_expression};

pub const MIN_NATIVE_TWAP_MINUTES: u32 = 5;
pub const MAX_NATIVE_TWAP_MINUTES: u32 = 7 * 24 * 60;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CompiledCommand {
    pub action: Action,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub account_scope: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    pub condition: Option<Expr>,
    pub dependencies: Vec<String>,
    pub required_capabilities: Vec<RequiredCapability>,
    pub edge: bool,
    pub reduce_only: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequiredCapability {
    Read,
    Trade,
    Algorithms,
    Strategy,
    Emergency,
    Edge,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarginMode {
    Cross,
    Isolated,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Action {
    Limit {
        side: OrderSide,
        amount: Expr,
        price: Expr,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        time_in_force: Option<TimeInForce>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        post_only: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sl: Option<Expr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tp: Option<Expr>,
    },
    Cancel {
        order_id: ClientOrderId,
    },
    CancelAll,
    CancelTwap {
        twap_id: u64,
    },
    CancelAlgo {
        parent_id: String,
    },
    ResolveTwap {
        attempt_seq: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        twap_id: Option<u64>,
    },
    Halt,
    Resume,
    Connect {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_order_notional: Option<Decimal>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_market_exposure: Option<Decimal>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_account_exposure: Option<Decimal>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_adverse_price_bps: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_spread_bps: Option<u32>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        clear_risk_limits: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ws_action_inflight: Option<u16>,
    },
    Disconnect,
    Amend {
        order_id: ClientOrderId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        price: Option<Expr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        amount: Option<Expr>,
    },
    Protect {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        amount: Option<Expr>,
        stop: Expr,
        take: Expr,
    },
    Close {
        amount: Option<Expr>,
    },
    CloseAll,
    Leverage {
        leverage: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<MarginMode>,
    },
    Margin {
        mode: MarginMode,
    },
    IsolatedMargin {
        add: bool,
        amount: Expr,
    },
    Use {
        symbol: String,
    },
    Query {
        target: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instrument: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<u32>,
    },
    Market {
        side: OrderSide,
        amount: Expr,
        risk: bool,
        stop: Option<Expr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slippage_bps: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sl: Option<Expr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tp: Option<Expr>,
    },
    Stop {
        side: OrderSide,
        amount: Option<Expr>,
        price: Expr,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit_price: Option<Expr>,
    },
    Take {
        side: OrderSide,
        amount: Expr,
        price: Expr,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit_price: Option<Expr>,
    },
    Chase {
        side: OrderSide,
        amount: Expr,
        risk: bool,
        stop: Option<Expr>,
        target: Expr,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline: Option<Expr>,
    },
    Scale {
        side: OrderSide,
        amount: Expr,
        slices: Expr,
        from: Expr,
        to: Expr,
        cubic: Option<Expr>,
    },
    Swarm {
        side: OrderSide,
        amount: Expr,
        slices: Expr,
        irregular: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seed: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration: Option<Expr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit_price: Option<Expr>,
    },
    Twap {
        side: OrderSide,
        amount: Expr,
        slices: Expr,
        duration: Option<Expr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit_price: Option<Expr>,
    },
    NativeTwap {
        side: OrderSide,
        amount: Expr,
        minutes: u32,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        randomize: bool,
    },
    TrailingStop {
        side: OrderSide,
        amount: Expr,
        retracement: Expr,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        activation_price: Option<Expr>,
    },
    Strategy {
        command: StrategyCommand,
    },
    Replay {
        command: ReplayCommand,
    },
    Handover {
        #[serde(default, skip_serializing_if = "Launch::is_empty")]
        launch: Launch,
        from: String,
        to: String,
    },
    CustomStrategyCommand {
        command: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        args: BTreeMap<String, StrategyArgValue>,
    },
    Nuke {
        all: bool,
        #[serde(default)]
        force_close_all: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum ReplayCommand {
    Load { path: std::path::PathBuf },
    Input { spec: ReplayInput },
    Start,
    Pause,
    Resume,
    Stop,
    Status { watch: bool },
    Account { balance_usdc: Decimal },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplayInput {
    pub path: std::path::PathBuf,
    pub from: u64,
    pub to: u64,
    pub speed: Decimal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Launch {
    pub roles: Vec<(String, String)>,
    pub params: BTreeMap<String, StrategyArgValue>,
}
impl Launch {
    fn is_empty(&self) -> bool {
        self.params.is_empty() && self.roles.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum StrategyCommand {
    Start {
        #[serde(default, skip_serializing_if = "Launch::is_empty")]
        launch: Launch,
        target: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        candle_interval: Option<String>,
    },
    Pause {
        target: String,
    },
    Resume {
        target: String,
    },
    Stop {
        target: String,
    },
    Status {
        target: Option<String>,
    },
    Set {
        target: String,
        parameters: Vec<StrategyParameter>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_version: Option<u64>,
    },
    Commands {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<String>,
    },
    InvokeCommand {
        target: String,
        command: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        args: BTreeMap<String, StrategyArgValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_version: Option<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StrategyArgValue {
    /// Exact numeric literal text (preserves arbitrary precision for decimal/number/integer).
    Number {
        value: String,
    },
    Boolean {
        value: bool,
    },
    String {
        value: String,
    },
}

impl StrategyArgValue {
    /// Converts this parsed DSL argument into a JSON value for schema validation,
    /// preserving full decimal string precision when `expected` is `StrategyParamType::Decimal`.
    #[must_use]
    pub fn to_json_value(&self, expected: Option<StrategyParamType>) -> serde_json::Value {
        match self {
            Self::Boolean { value } => serde_json::Value::Bool(*value),
            Self::String { value } => serde_json::Value::String(value.clone()),
            Self::Number { value } => {
                if expected == Some(StrategyParamType::Decimal) {
                    return serde_json::Value::String(value.clone());
                }
                if !value.contains('.')
                    && let Ok(int_val) = value.parse::<i64>()
                {
                    return serde_json::Value::Number(int_val.into());
                }
                if let Ok(float_val) = value.parse::<f64>()
                    && let Some(num) = serde_json::Number::from_f64(float_val)
                {
                    return serde_json::Value::Number(num);
                }
                serde_json::Value::String(value.clone())
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StrategyParameter {
    pub name: String,
    pub value: StrategyArgValue,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionKind {
    Limit,
    Cancel,
    Resolve,
    Halt,
    Resume,
    Connect,
    Disconnect,
    Amend,
    Protect,
    Close,
    Leverage,
    Margin,
    Use,
    Query,
    Market,
    Stop,
    Take,
    Chase,
    Scale,
    Swarm,
    Twap,
    Trailing,
    Strategy,
    Replay,
    Handover,
    CustomStrategyCommand,
    Nuke,
}

impl Action {
    pub fn creates_order(&self) -> bool {
        matches!(
            self,
            Self::Limit { .. }
                | Self::Amend { .. }
                | Self::Protect { .. }
                | Self::Close { .. }
                | Self::CloseAll
                | Self::Market { .. }
                | Self::Stop { .. }
                | Self::Take { .. }
                | Self::Chase { .. }
                | Self::Scale { .. }
                | Self::Swarm { .. }
                | Self::Twap { .. }
                | Self::NativeTwap { .. }
                | Self::TrailingStop { .. }
        )
    }

    /// Whether this action can specify its own market with `for <symbol>`.
    pub fn supports_explicit_trade_instrument(&self) -> bool {
        matches!(
            self,
            Self::Market { .. }
                | Self::Limit { .. }
                | Self::Stop { .. }
                | Self::Take { .. }
                | Self::Chase { .. }
                | Self::Scale { .. }
                | Self::Swarm { .. }
                | Self::Twap { .. }
                | Self::NativeTwap { .. }
                | Self::TrailingStop { .. }
                | Self::Close { .. }
                | Self::CloseAll
                | Self::Protect { .. }
                | Self::Amend { .. }
                | Self::Cancel { .. }
                | Self::CancelAll
                | Self::CancelTwap { .. }
                | Self::ResolveTwap { .. }
        )
    }

    pub const fn kind(&self) -> ActionKind {
        match self {
            Self::Limit { .. } => ActionKind::Limit,
            Self::Cancel { .. }
            | Self::CancelAll
            | Self::CancelTwap { .. }
            | Self::CancelAlgo { .. } => ActionKind::Cancel,
            Self::ResolveTwap { .. } => ActionKind::Resolve,
            Self::Halt => ActionKind::Halt,
            Self::Resume => ActionKind::Resume,
            Self::Connect { .. } => ActionKind::Connect,
            Self::Disconnect => ActionKind::Disconnect,
            Self::Amend { .. } => ActionKind::Amend,
            Self::Protect { .. } => ActionKind::Protect,
            Self::Close { .. } | Self::CloseAll => ActionKind::Close,
            Self::Leverage { .. } => ActionKind::Leverage,
            Self::Margin { .. } | Self::IsolatedMargin { .. } => ActionKind::Margin,
            Self::Use { .. } => ActionKind::Use,
            Self::Query { .. } => ActionKind::Query,
            Self::Market { .. } => ActionKind::Market,
            Self::Stop { .. } => ActionKind::Stop,
            Self::Take { .. } => ActionKind::Take,
            Self::Chase { .. } => ActionKind::Chase,
            Self::Scale { .. } => ActionKind::Scale,
            Self::Swarm { .. } => ActionKind::Swarm,
            Self::Twap { .. } | Self::NativeTwap { .. } => ActionKind::Twap,
            Self::TrailingStop { .. } => ActionKind::Trailing,
            Self::Strategy { .. } => ActionKind::Strategy,
            Self::Replay { .. } => ActionKind::Replay,
            Self::Handover { .. } => ActionKind::Handover,
            Self::CustomStrategyCommand { .. } => ActionKind::CustomStrategyCommand,
            Self::Nuke { .. } => ActionKind::Nuke,
        }
    }

    fn required_capabilities(&self) -> &'static [RequiredCapability] {
        match self {
            Self::NativeTwap { .. } => &[RequiredCapability::Trade],
            _ => self.kind().required_capabilities(),
        }
    }
}

impl ActionKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::Cancel => "cancel",
            Self::Resolve => "resolve",
            Self::Halt => "halt",
            Self::Resume => "resume",
            Self::Connect => "connect",
            Self::Disconnect => "disconnect",
            Self::Amend => "amend",
            Self::Protect => "protect",
            Self::Close => "close",
            Self::Leverage => "leverage",
            Self::Margin => "margin",
            Self::Use => "use",
            Self::Query => "query",
            Self::Market => "market",
            Self::Stop => "stop",
            Self::Take => "take",
            Self::Chase => "chase",
            Self::Scale => "scale",
            Self::Swarm => "swarm",
            Self::Twap => "twap",
            Self::Trailing => "trailing",
            Self::Strategy => "strat",
            Self::Replay => "replay",
            Self::Handover => "handover",
            Self::CustomStrategyCommand => "custom_command",
            Self::Nuke => "nuke",
        }
    }

    pub const fn required_capabilities(self) -> &'static [RequiredCapability] {
        use RequiredCapability::{Algorithms, Emergency, Read, Strategy, Trade};

        match self {
            Self::Use | Self::Query | Self::Replay => &[Read],
            Self::Limit
            | Self::Cancel
            | Self::Resolve
            | Self::Halt
            | Self::Resume
            | Self::Connect
            | Self::Disconnect
            | Self::Amend
            | Self::Protect
            | Self::Close
            | Self::Leverage
            | Self::Margin
            | Self::Market
            | Self::Stop
            | Self::Take
            | Self::Trailing => &[Trade],
            Self::Chase | Self::Scale | Self::Swarm | Self::Twap => &[Trade, Algorithms],
            Self::Strategy | Self::Handover | Self::CustomStrategyCommand => &[Strategy],
            Self::Nuke => &[Trade, Emergency],
        }
    }
}

/// Built-in keywords and their base capabilities. `--edge` adds `Edge`.
pub const BUILTIN_ACTIONS: &[ActionKind] = &[
    ActionKind::Limit,
    ActionKind::Cancel,
    ActionKind::Resolve,
    ActionKind::Halt,
    ActionKind::Resume,
    ActionKind::Connect,
    ActionKind::Disconnect,
    ActionKind::Amend,
    ActionKind::Protect,
    ActionKind::Close,
    ActionKind::Leverage,
    ActionKind::Margin,
    ActionKind::Use,
    ActionKind::Query,
    ActionKind::Market,
    ActionKind::Stop,
    ActionKind::Take,
    ActionKind::Chase,
    ActionKind::Scale,
    ActionKind::Swarm,
    ActionKind::Twap,
    ActionKind::Trailing,
    ActionKind::Strategy,
    ActionKind::Replay,
    ActionKind::Handover,
    ActionKind::Nuke,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unit {
    Scalar,
    Price,
    Quantity,
    QuoteAmount,
    Percent,
    BasisPoints,
    Boolean,
    Unspecified,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Expr {
    pub unit: Unit,
    pub value: Expression,
}

impl Expr {
    /// Exact decimal digits of a bare literal, excluding any unit suffix.
    pub fn literal(&self) -> Option<&str> {
        match &self.value {
            Expression::Number { decimal } => Some(decimal),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Expression {
    Number {
        decimal: String,
    },
    Boolean {
        value: bool,
    },
    Context {
        name: String,
        period: Option<u32>,
    },
    Variable {
        name: String,
    },
    RelativePrice {
        offset: Box<Expr>,
    },
    Unary {
        op: UnaryOp,
        operand: Box<Expr>,
    },
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnaryOp {
    Positive,
    Negate,
    Not,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinaryOp {
    Or,
    And,
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    Add,
    Subtract,
    Multiply,
    Divide,
}

#[derive(Clone, Debug, Eq, Error, PartialEq, Serialize, Deserialize)]
#[error("{message} (byte {offset})")]
pub struct DslError {
    pub code: String,
    pub offset: usize,
    pub message: String,
}

impl DslError {
    fn new(code: &str, offset: usize, message: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            offset,
            message: message.into(),
        }
    }
}

/// Compiles a complete command without reading market data or dispatching an action.
/// Errors include a byte offset, including the insertion point for incomplete input.
pub fn compile(input: &str) -> Result<CompiledCommand, DslError> {
    parser::Parser::new(input)?.compile()
}

#[cfg(test)]
mod tests;
