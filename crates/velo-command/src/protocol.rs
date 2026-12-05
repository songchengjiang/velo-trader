use std::{fmt, str::FromStr};

use nautilus_model::{
    data::QuoteTick,
    events::AccountState,
    identifiers::InstrumentId,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Money, Price, Quantity},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::dsl::{CompiledCommand, DslError};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    #[default]
    Paper,
    Testnet,
}

impl Environment {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Paper => "paper",
            Self::Testnet => "testnet",
        }
    }
}

impl fmt::Display for Environment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for Environment {
    type Err = UnknownEnvironment;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        match input {
            "paper" => Ok(Self::Paper),
            "testnet" => Ok(Self::Testnet),
            _ => Err(UnknownEnvironment(input.to_owned())),
        }
    }
}

#[derive(Debug, Error, Eq, PartialEq)]
#[error("unknown environment {0:?}. Expected paper or testnet")]
pub struct UnknownEnvironment(String);

#[derive(Debug, Deserialize, Serialize)]
pub struct Request {
    pub expression: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Reply {
    CommandResult {
        simulated: bool,
        result: CommandResult,
    },
    CommandError {
        error: CommandError,
    },
}

impl From<Result<CommandResult, CommandError>> for Reply {
    fn from(result: Result<CommandResult, CommandError>) -> Self {
        match result {
            Ok(result) => Self::CommandResult {
                simulated: true,
                result,
            },
            Err(error) => Self::CommandError { error },
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CommandResult {
    pub command: CompiledCommand,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<LimitResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote: Option<QuoteTick>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_estimate: Option<MarketEstimate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange: Option<ExchangeResult>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum ExchangeResult {
    Order(OrderStatusReport),
    Cancel(CancelResult),
    Orders(Vec<OrderStatusReport>),
    Fills(Vec<FillReport>),
    Positions(Vec<PositionStatusReport>),
    Account(AccountState),
    OrderStatus(Option<Value>),
}

/// Identifies an order whose cancellation was acknowledged by the venue.
#[derive(Debug, Deserialize, Serialize)]
pub struct CancelResult {
    pub order_id: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct LimitResult {
    pub instrument: InstrumentId,
    pub quantity: Quantity,
    pub limit_price: Price,
    pub notional: Money,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MarketEstimate {
    pub reference_price: Price,
    pub quantity: Quantity,
    pub notional: Money,
}

#[derive(Debug, Deserialize, Error, Serialize)]
#[error("{code}: {message}")]
pub struct CommandError {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<usize>,
}

impl CommandError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            message: message.into(),
            offset: None,
        }
    }
}

impl From<DslError> for CommandError {
    fn from(error: DslError) -> Self {
        Self {
            code: error.code,
            message: error.message,
            offset: Some(error.offset),
        }
    }
}
