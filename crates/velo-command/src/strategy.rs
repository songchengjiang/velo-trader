use std::{collections::BTreeMap, fmt, time::Duration};

use nautilus_model::{
    enums::OrderSide,
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
        OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected, OrderRejected,
        OrderTriggered, OrderUpdated, PositionChanged, PositionClosed, PositionOpened,
    },
    identifiers::{InstrumentId, StrategyId},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::CommandError;

/// Strategy-owned execution events backed by the corresponding Nautilus model types.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum StrategyExecutionEvent {
    OrderAccepted(OrderAccepted),
    OrderCanceled(OrderCanceled),
    OrderCancelDenied(OrderCancelDenied),
    OrderCancelRejected(OrderCancelRejected),
    OrderDenied(OrderDenied),
    OrderExpired(OrderExpired),
    OrderFilled(OrderFilled),
    OrderModifyDenied(OrderModifyDenied),
    OrderModifyRejected(OrderModifyRejected),
    OrderRejected(OrderRejected),
    OrderTriggered(OrderTriggered),
    OrderUpdated(OrderUpdated),
    PositionOpened(PositionOpened),
    PositionChanged(PositionChanged),
    PositionClosed(PositionClosed),
}

impl StrategyExecutionEvent {
    pub fn owner(&self) -> (StrategyId, InstrumentId) {
        self.metadata().0
    }

    pub fn ts_event_ns(&self) -> u64 {
        self.metadata().1
    }

    fn metadata(&self) -> ((StrategyId, InstrumentId), u64) {
        match self {
            Self::OrderAccepted(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderCanceled(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderCancelDenied(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderCancelRejected(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderDenied(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderExpired(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderFilled(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderModifyDenied(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderModifyRejected(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderRejected(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderTriggered(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderUpdated(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::PositionOpened(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::PositionChanged(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::PositionClosed(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
        }
    }
}

/// Mark price & funding rate update delivered to strategies (`on_mark_funding`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct MarkFundingEvent {
    pub instrument_id: InstrumentId,
    pub mark_price: f64,
    pub index_price: f64,
    pub funding_rate: f64,
    pub next_funding_ts_ms: u64,
    pub ts_event_ns: u64,
    /// Local receive time of the latest component. Older payloads use event time.
    #[serde(default)]
    pub ts_init_ns: u64,
}

/// Top-N L2 order book snapshot cached locally for zero-latency `ctx.book(instrument?, depth?)`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BookSnapshot {
    pub instrument_id: InstrumentId,
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub ts_ms: u64,
}

/// Market callbacks registered by a strategy when its host loads the module.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct StrategyMarketCallbacks {
    pub quote: bool,
    pub trade: bool,
    pub book_deltas: bool,
    pub bar: bool,
    #[serde(default)]
    pub mark_funding: bool,
    #[serde(default)]
    pub timer_ms: Option<u64>,
}

/// Additional market data required by declared indicators.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyIndicatorSubscriptions {
    #[serde(default)]
    pub conflate_quotes: bool,
    #[serde(default)]
    pub roles: Vec<crate::binding::RoleSpec>,
    #[serde(default)]
    pub indicator_inputs: BTreeMap<String, Vec<crate::binding::IndicatorInput>>,
    /// The bar flag indicates an indicator that inherits the strategy's main period.
    pub inputs: StrategyMarketCallbacks,
    pub timeframes: Vec<String>,
}

pub const SIMULATED_PENDING_TRADES: usize = 8;
pub const LIVE_PENDING_TRADES: usize = 128;
pub const MAX_STRATEGY_BATCH_ORDERS: usize = 50;
pub const STRATEGY_PENDING_TRADES_ENV: &str = "VELO_STRATEGY_PENDING_TRADES";
pub const STRATEGY_STOP_TIMEOUT: Duration = Duration::from_secs(30);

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

/// One leg inside [`StrategyTrade::BatchModify`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StrategyBatchModifyLeg {
    pub order_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount: Option<String>,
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
        #[serde(default)]
        ttl_ms: Option<u64>,
        #[serde(default)]
        client_order_id: Option<String>,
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
        #[serde(default)]
        ttl_ms: Option<u64>,
        #[serde(default)]
        client_order_id: Option<String>,
    },
    Stop {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: Option<String>,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
        #[serde(default)]
        ttl_ms: Option<u64>,
        #[serde(default)]
        client_order_id: Option<String>,
    },
    Take {
        instrument_id: InstrumentId,
        side: OrderSide,
        amount: String,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
        #[serde(default)]
        ttl_ms: Option<u64>,
        #[serde(default)]
        client_order_id: Option<String>,
    },
    Cancel {
        instrument_id: InstrumentId,
        order_id: String,
    },
    BatchCancel {
        instrument_id: InstrumentId,
        order_ids: Vec<String>,
    },
    Amend {
        instrument_id: InstrumentId,
        order_id: String,
        price: Option<String>,
        amount: Option<String>,
        #[serde(default)]
        ttl_ms: Option<u64>,
    },
    BatchModify {
        instrument_id: InstrumentId,
        modifies: Vec<StrategyBatchModifyLeg>,
        #[serde(default)]
        ttl_ms: Option<u64>,
    },
    CancelAll {
        instrument_id: InstrumentId,
    },
    CancelAllOwned {},
    Close {
        instrument_id: InstrumentId,
        amount: Option<String>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        #[serde(default)]
        client_order_id: Option<String>,
    },
    Batch {
        instrument_id: InstrumentId,
        orders: Vec<StrategyBatchOrder>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        #[serde(default)]
        client_order_id: Option<String>,
    },
}

impl StrategyTrade {
    pub fn target(&self) -> Option<InstrumentId> {
        match self {
            Self::Market { instrument_id, .. }
            | Self::Limit { instrument_id, .. }
            | Self::Stop { instrument_id, .. }
            | Self::Take { instrument_id, .. }
            | Self::Cancel { instrument_id, .. }
            | Self::BatchCancel { instrument_id, .. }
            | Self::Amend { instrument_id, .. }
            | Self::BatchModify { instrument_id, .. }
            | Self::CancelAll { instrument_id, .. }
            | Self::Close { instrument_id, .. }
            | Self::Batch { instrument_id, .. } => Some(*instrument_id),
            Self::CancelAllOwned {} => None,
        }
    }

    pub fn client_order_id(&self) -> Option<&str> {
        match self {
            Self::Market {
                client_order_id, ..
            }
            | Self::Limit {
                client_order_id, ..
            }
            | Self::Stop {
                client_order_id, ..
            }
            | Self::Take {
                client_order_id, ..
            }
            | Self::Close {
                client_order_id, ..
            }
            | Self::Batch {
                client_order_id, ..
            } => client_order_id.as_deref(),
            _ => None,
        }
    }

    pub fn ttl_ms(&self) -> Option<u64> {
        match self {
            Self::Market { ttl_ms, .. }
            | Self::Limit { ttl_ms, .. }
            | Self::Stop { ttl_ms, .. }
            | Self::Take { ttl_ms, .. }
            | Self::Amend { ttl_ms, .. }
            | Self::BatchModify { ttl_ms, .. }
            | Self::Close { ttl_ms, .. }
            | Self::Batch { ttl_ms, .. } => *ttl_ms,
            _ => None,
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
                | Self::BatchCancel { .. }
                | Self::CancelAll { .. }
                | Self::CancelAllOwned {}
        )
    }

    pub fn is_opening(&self) -> bool {
        match self {
            Self::Market { reduce_only, .. }
            | Self::Limit { reduce_only, .. }
            | Self::Stop { reduce_only, .. }
            | Self::Take { reduce_only, .. } => !*reduce_only,
            Self::Batch { orders, .. } => orders.iter().any(|o| match o {
                StrategyBatchOrder::Market { reduce_only, .. }
                | StrategyBatchOrder::Limit { reduce_only, .. }
                | StrategyBatchOrder::Stop { reduce_only, .. }
                | StrategyBatchOrder::Take { reduce_only, .. } => !*reduce_only,
            }),
            _ => false,
        }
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

/// Queries available to a strategy. Account identity is bound by the daemon.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyQuery {
    /// Resolve a selector against the fixed binding and any active catalog.
    ResolveMarket {
        instrument: String,
    },
    Quote {
        instrument_id: InstrumentId,
    },
    Book {
        instrument_id: InstrumentId,
        #[serde(default)]
        depth: Option<u16>,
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
    Status,
    Risk,
}

impl StrategyQuery {
    pub fn instrument_id(&self) -> Option<InstrumentId> {
        match self {
            Self::Quote { instrument_id }
            | Self::Book { instrument_id, .. }
            | Self::Instrument { instrument_id }
            | Self::Funding { instrument_id, .. }
            | Self::Leverage { instrument_id } => Some(*instrument_id),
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
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum StrategyQueryResult {
    Ok { data: serde_json::Value },
    Error { error: CommandError },
}

/// Stringifies JavaScript-unsafe integer fields in-place before delivering JSON payloads to V8.
pub fn normalize_strategy_data(value: &mut Value, field: Option<&str>) {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    match value {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|i| normalize_strategy_data(i, None)),
        Value::Object(fields) => fields
            .iter_mut()
            .for_each(|(k, v)| normalize_strategy_data(v, Some(k))),
        Value::Number(n)
            if matches!(
                field,
                Some(
                    "ts_event"
                        | "ts_init"
                        | "ts_last"
                        | "ts_accepted"
                        | "ts_triggered"
                        | "expire_time"
                        | "oid"
                        | "twap_id"
                        | "order_id"
                )
            ) || n.as_u64().is_some_and(|v| v > MAX_SAFE_INTEGER)
                || n.as_i64()
                    .is_some_and(|v| v.unsigned_abs() > MAX_SAFE_INTEGER) =>
        {
            *value = Value::String(n.to_string());
        }
        _ => {}
    }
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

pub const MAX_STRATEGY_PARAM_NAME_LEN: usize = 64;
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

/// Validates a strategy parameter identifier.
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

fn parse_strict_decimal(text: &str) -> Result<Decimal, String> {
    if text.is_empty() {
        return Err("Decimal value cannot be empty".to_owned());
    }
    let body = text.strip_prefix('-').unwrap_or(text);
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let valid = match body.split_once('.') {
        Some((int_part, frac_part)) => digits(int_part) && digits(frac_part),
        None => digits(body),
    };
    if !valid {
        return Err(format!("Invalid decimal string {text:?}"));
    }
    let parsed = Decimal::from_str_exact(text)
        .map_err(|e| format!("Invalid decimal string {text:?}: {e}"))?;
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
            let n = raw
                .as_f64()
                .filter(|v| v.is_finite())
                .ok_or_else(|| format!("{label} must be a finite number"))?;
            let n = if n == 0.0 { 0.0 } else { n };
            serde_json::Number::from_f64(n)
                .map(Value::Number)
                .ok_or_else(|| format!("{label} must be a finite number"))
        }
        StrategyParamType::Integer => {
            let i = raw
                .as_i64()
                .or_else(|| raw.as_u64().and_then(|u| i64::try_from(u).ok()))
                .ok_or_else(|| format!("{label} must be an integer"))?;
            if !(-MAX_JS_SAFE_INTEGER..=MAX_JS_SAFE_INTEGER).contains(&i) {
                return Err(format!("{label} must be a safe integer"));
            }
            Ok(Value::Number(i.into()))
        }
        StrategyParamType::Decimal => {
            let text = raw
                .as_str()
                .ok_or_else(|| format!("{label} must be a decimal string"))?;
            Ok(Value::String(
                parse_strict_decimal(text)
                    .map_err(|e| format!("{label}: {e}"))?
                    .to_string(),
            ))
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

fn check_ord_bounds<T: PartialOrd + fmt::Display>(
    label: &str,
    val: T,
    min: Option<T>,
    max: Option<T>,
    allowed: Option<&[Value]>,
    extract: impl Fn(&Value) -> Option<T>,
) -> Result<(), String> {
    if let Some(min) = min
        && val < min
    {
        return Err(format!("{label} value {val} is below min {min}"));
    }
    if let Some(max) = max
        && val > max
    {
        return Err(format!("{label} value {val} exceeds max {max}"));
    }
    if let Some(items) = allowed
        && !items.iter().any(|v| extract(v).is_some_and(|a| a == val))
    {
        return Err(format!("{label} value {val} is not in allowed enum values"));
    }
    Ok(())
}

fn check_bounds_and_enum(
    label: &str,
    spec: &StrategyParamSpec,
    canonical: &Value,
) -> Result<(), String> {
    match spec.param_type {
        StrategyParamType::Number => check_ord_bounds(
            label,
            canonical.as_f64().expect("canonical number"),
            spec.min.as_ref().and_then(Value::as_f64),
            spec.max.as_ref().and_then(Value::as_f64),
            spec.allowed.as_deref(),
            Value::as_f64,
        ),
        StrategyParamType::Integer => check_ord_bounds(
            label,
            canonical.as_i64().expect("canonical integer"),
            spec.min.as_ref().and_then(Value::as_i64),
            spec.max.as_ref().and_then(Value::as_i64),
            spec.allowed.as_deref(),
            Value::as_i64,
        ),
        StrategyParamType::Decimal => {
            let val = parse_strict_decimal(canonical.as_str().expect("canonical decimal"))?;
            let min = spec
                .min
                .as_ref()
                .and_then(Value::as_str)
                .map(parse_strict_decimal)
                .transpose()?;
            let max = spec
                .max
                .as_ref()
                .and_then(Value::as_str)
                .map(parse_strict_decimal)
                .transpose()?;
            check_ord_bounds(label, val, min, max, spec.allowed.as_deref(), |v| {
                v.as_str().and_then(|s| parse_strict_decimal(s).ok())
            })
        }
        StrategyParamType::Boolean => {
            if spec
                .allowed
                .as_ref()
                .is_some_and(|a| !a.contains(canonical))
            {
                return Err(format!("{label} value is not in allowed enum values"));
            }
            Ok(())
        }
        StrategyParamType::String => {
            if spec
                .allowed
                .as_ref()
                .is_some_and(|a| !a.contains(canonical))
            {
                return Err(format!(
                    "{label} value {canonical} is not in allowed enum values"
                ));
            }
            Ok(())
        }
    }
}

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
        if let (Some(min_v), Some(max_v)) = (&spec.min, &spec.max) {
            let min_gt_max = match spec.param_type {
                StrategyParamType::Number => {
                    min_v.as_f64().expect("min") > max_v.as_f64().expect("max")
                }
                StrategyParamType::Integer => {
                    min_v.as_i64().expect("min") > max_v.as_i64().expect("max")
                }
                StrategyParamType::Decimal => {
                    parse_strict_decimal(min_v.as_str().expect("min"))?
                        > parse_strict_decimal(max_v.as_str().expect("max"))?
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
            spec.allowed = Some(
                allowed
                    .iter()
                    .map(|item| {
                        canonicalize_typed_value(
                            &format!("{label} enum entry"),
                            spec.param_type,
                            item,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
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

/// Coerces raw CLI `--param KEY=VALUE` strings against a strategy's declared parameter schema.
pub fn coerce_cli_params(
    schema: &BTreeMap<String, StrategyParamSpec>,
    raw_params: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Value>, String> {
    let mut coerced = BTreeMap::new();
    for (key, raw) in raw_params {
        let spec = schema
            .get(key)
            .ok_or_else(|| format!("Unknown strategy parameter '{key}'"))?;
        let value = match spec.param_type {
            StrategyParamType::Number => {
                if raw.trim() != raw || raw.is_empty() {
                    return Err(format!(
                        "Parameter '{key}' must be a finite number, got {raw:?}"
                    ));
                }
                let parsed = raw
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .ok_or_else(|| {
                        format!("Parameter '{key}' must be a finite number, got {raw:?}")
                    })?;
                let num = serde_json::Number::from_f64(if parsed == 0.0 { 0.0 } else { parsed })
                    .ok_or_else(|| {
                        format!("Parameter '{key}' must be a finite number, got {raw:?}")
                    })?;
                Value::Number(num)
            }
            StrategyParamType::Integer => {
                if raw.trim() != raw || raw.is_empty() {
                    return Err(format!("Parameter '{key}' must be an integer, got {raw:?}"));
                }
                Value::Number(
                    raw.parse::<i64>()
                        .map_err(|_| format!("Parameter '{key}' must be an integer, got {raw:?}"))?
                        .into(),
                )
            }
            StrategyParamType::Decimal => {
                if raw.trim() != raw || raw.is_empty() || raw.starts_with('+') {
                    return Err(format!(
                        "Parameter '{key}' must be a valid decimal string, got {raw:?}"
                    ));
                }
                Decimal::from_str_exact(raw).map_err(|err| {
                    format!("Parameter '{key}' must be a valid decimal string, got {raw:?}: {err}")
                })?;
                Value::String(raw.clone())
            }
            StrategyParamType::Boolean => match raw.as_str() {
                "true" => Value::Bool(true),
                "false" => Value::Bool(false),
                _ => {
                    return Err(format!(
                        "Parameter '{key}' must be 'true' or 'false', got {raw:?}"
                    ));
                }
            },
            StrategyParamType::String => Value::String(raw.clone()),
        };
        coerced.insert(key.clone(), value);
    }
    Ok(coerced)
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

/// Atomically validates a batch of parameter updates against `schema`.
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
        next.insert(name.clone(), validate_param_value(name, spec, raw)?);
    }
    Ok(next)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LatencySummary {
    pub count: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyMetrics {
    pub latency: BTreeMap<String, LatencySummary>,
    pub queue_high_water: u64,
    pub query_conflicts: u64,
    pub query_timeouts: u64,
    pub snapshot_hits: u64,
    pub local_denials: u64,
    pub rejections: u64,
    pub pending_acks: usize,
    pub untracked: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Box<StrategyMetrics>>,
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
    #[serde(default)]
    pub conflated_quotes: u64,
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
    pub run_epoch: u64,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn mark_funding_reads_legacy_json_and_round_trips_receive_time() {
        let legacy: MarkFundingEvent = serde_json::from_value(json!({
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "mark_price": 99.0,
            "index_price": 98.0,
            "funding_rate": 0.0002,
            "next_funding_ts_ms": 0,
            "ts_event_ns": 900_000_000
        }))
        .unwrap();
        assert_eq!(legacy.ts_init_ns, 0);
        let current = MarkFundingEvent {
            ts_init_ns: 1_000_001_000,
            ..legacy
        };
        let wire = serde_json::to_value(current).unwrap();
        assert_eq!(wire["ts_event_ns"], 900_000_000);
        assert_eq!(wire["ts_init_ns"], current.ts_init_ns);
        assert_eq!(
            serde_json::from_value::<MarkFundingEvent>(wire).unwrap(),
            current
        );
    }

    #[test]
    fn strategy_queries_only_accept_declared_read_only_arguments() {
        let query: StrategyQuery = serde_json::from_value(json!({
            "kind": "order",
            "id": "9007199254740993"
        }))
        .unwrap();
        assert_eq!(
            query,
            StrategyQuery::Order {
                id: "9007199254740993".into(),
                instrument: None,
            }
        );
        for bad in [
            json!({"kind": "place_order", "side": "buy"}),
            json!({"kind": "balance", "account": "different-account"}),
        ] {
            assert!(serde_json::from_value::<StrategyQuery>(bad).is_err());
        }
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
            ttl_ms: Some(1500),
            client_order_id: Some("S1-1".into()),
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
