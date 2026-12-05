//! Typed, side-effect-free syntax for command input and layout bindings.

mod expr;
mod help;
mod lex;
mod parser;

use nautilus_model::{enums::OrderSide, identifiers::ClientOrderId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use help::{COMMAND_HELP, COMMAND_HELP_NOTES, CommandHelp, help_for_expression};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CompiledCommand {
    pub action: Action,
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Action {
    Limit {
        side: OrderSide,
        amount: Expr,
        price: Expr,
    },
    Cancel {
        order_id: ClientOrderId,
    },
    Close {
        amount: Option<Expr>,
    },
    Query {
        target: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order_id: Option<String>,
    },
    Market {
        side: OrderSide,
        amount: Expr,
        risk: bool,
        stop: Option<Expr>,
    },
    Stop {
        side: OrderSide,
        amount: Option<Expr>,
        price: Expr,
    },
    Chase {
        side: OrderSide,
        amount: Expr,
        risk: bool,
        stop: Option<Expr>,
        target: Expr,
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
    },
    Twap {
        side: OrderSide,
        amount: Expr,
        slices: Expr,
        duration: Option<Expr>,
    },
    Strategy {
        command: StrategyCommand,
    },
    Handover {
        instrument: String,
        strategy: String,
    },
    Nuke {
        all: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum StrategyCommand {
    Start {
        target: String,
    },
    Pause {
        target: String,
    },
    Status {
        target: Option<String>,
    },
    Set {
        target: String,
        parameters: Vec<StrategyParameter>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StrategyParameter {
    pub name: String,
    pub value: Expr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionKind {
    Limit,
    Cancel,
    Close,
    Query,
    Market,
    Stop,
    Chase,
    Scale,
    Swarm,
    Twap,
    Strategy,
    Handover,
    Nuke,
}

impl Action {
    pub const fn kind(&self) -> ActionKind {
        match self {
            Self::Limit { .. } => ActionKind::Limit,
            Self::Cancel { .. } => ActionKind::Cancel,
            Self::Close { .. } => ActionKind::Close,
            Self::Query { .. } => ActionKind::Query,
            Self::Market { .. } => ActionKind::Market,
            Self::Stop { .. } => ActionKind::Stop,
            Self::Chase { .. } => ActionKind::Chase,
            Self::Scale { .. } => ActionKind::Scale,
            Self::Swarm { .. } => ActionKind::Swarm,
            Self::Twap { .. } => ActionKind::Twap,
            Self::Strategy { .. } => ActionKind::Strategy,
            Self::Handover { .. } => ActionKind::Handover,
            Self::Nuke { .. } => ActionKind::Nuke,
        }
    }
}

impl ActionKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::Cancel => "cancel",
            Self::Close => "close",
            Self::Query => "query",
            Self::Market => "market",
            Self::Stop => "stop",
            Self::Chase => "chase",
            Self::Scale => "scale",
            Self::Swarm => "swarm",
            Self::Twap => "twap",
            Self::Strategy => "strat",
            Self::Handover => "handover",
            Self::Nuke => "nuke",
        }
    }

    pub const fn required_capabilities(self) -> &'static [RequiredCapability] {
        use RequiredCapability::{Algorithms, Emergency, Read, Strategy, Trade};

        match self {
            Self::Query => &[Read],
            Self::Limit | Self::Cancel | Self::Close | Self::Market | Self::Stop => &[Trade],
            Self::Chase | Self::Scale | Self::Swarm | Self::Twap => &[Trade, Algorithms],
            Self::Strategy | Self::Handover => &[Strategy],
            Self::Nuke => &[Trade, Emergency],
        }
    }
}

/// Built-in keywords and their base capabilities. `--edge` adds `Edge`.
pub const BUILTIN_ACTIONS: &[ActionKind] = &[
    ActionKind::Limit,
    ActionKind::Cancel,
    ActionKind::Close,
    ActionKind::Query,
    ActionKind::Market,
    ActionKind::Stop,
    ActionKind::Chase,
    ActionKind::Scale,
    ActionKind::Swarm,
    ActionKind::Twap,
    ActionKind::Strategy,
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
