use std::{ffi::OsStr, fmt, path::PathBuf, str::FromStr, time::Duration};

use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderStatus},
    events::AccountState,
    identifiers::InstrumentId,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    dsl::{CompiledCommand, DslError, MarginMode},
    strategy::{StrategyCustomCommandSpec, StrategyStatus},
};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    #[default]
    Paper,
    Testnet,
    Mainnet,
    Replay,
}

impl Environment {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Paper => "paper",
            Self::Testnet => "testnet",
            Self::Mainnet => "mainnet",
            Self::Replay => "replay",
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
            "mainnet" => Ok(Self::Mainnet),
            "replay" => Ok(Self::Replay),
            "backtest" => Err(UnknownEnvironment::BacktestRemoved),
            _ => Err(UnknownEnvironment::Unknown(input.to_owned())),
        }
    }
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum UnknownEnvironment {
    #[error(
        "interactive backtest environment has been removed; use `velo backtest run ...` (or `velo-runner run ...`) for headless backtests"
    )]
    BacktestRemoved,
    #[error("unknown environment {0:?}. Expected paper, testnet, mainnet, or replay")]
    Unknown(String),
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "control", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlRequest {
    DaemonInfo,
    Shutdown,
}

/// Guarded command request carrying an explicit `expected_execute_mode` alongside a nested
/// `guarded_command` payload (no top-level `expression` or `control` field), ensuring pre-UX-1
/// `7.0` `velod` instances fail deserialization before dispatch rather than silently ignoring
/// `expected_execute_mode`.
#[derive(Debug, Deserialize, Serialize)]
pub struct GuardedCommandRequest {
    pub guarded_command: Request,
    pub expected_execute_mode: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum IpcRequest {
    Control(ControlRequest),
    GuardedCommand(GuardedCommandRequest),
    Command(Request),
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct DbHealthSummary {
    pub schema_version: u32,
    pub expected_schema_version: u32,
    pub integrity_ok: bool,
    pub writable: bool,
    pub owner_epoch: u64,
    pub restored_requires_reconcile: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_backup_ms: Option<u64>,
    pub db_path: String,
}

/// Authoritative daemon execution mode, keeping simulated execution (`paper` / `replay`)
/// strictly distinct from live venue activation (`testnet` / `mainnet` via `connect`).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonExecutionMode {
    ReadOnly,
    Live,
    Simulated,
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct DaemonInfo {
    pub pid: u32,
    pub environment: Environment,
    pub execute_enabled: bool,
    pub offline: bool,
    pub book_feed: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_notional: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_market_exposure: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_submit_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_modify_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws_action_inflight: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_health: Option<DbHealthSummary>,
}

impl DaemonInfo {
    /// Returns the authoritative daemon execution mode, never confusing local `paper` / `replay`
    /// simulation with live venue execution (`testnet` / `mainnet` activated via `connect`).
    #[must_use]
    pub const fn execution_mode(&self) -> DaemonExecutionMode {
        match self.environment {
            Environment::Paper | Environment::Replay => DaemonExecutionMode::Simulated,
            Environment::Testnet | Environment::Mainnet => {
                if self.execute_enabled {
                    DaemonExecutionMode::Live
                } else {
                    DaemonExecutionMode::ReadOnly
                }
            }
        }
    }

    /// Returns `true` only when a live venue environment (`testnet` / `mainnet`) has active
    /// execution enabled.
    #[must_use]
    pub const fn is_live_execution_enabled(&self) -> bool {
        matches!(self.execution_mode(), DaemonExecutionMode::Live)
    }
}

/// Encodes a local OS path into lossy UTF-8 for [`DaemonInfo::log_path`] so non-UTF-8 paths
/// never fail JSON serialization.
pub fn lossy_log_path(path: &OsStr) -> Option<String> {
    (!path.is_empty()).then(|| path.to_string_lossy().into_owned())
}

/// Default Nautilus-format order submission/modification rate limit (`<limit>/<HH:MM:SS>`).
pub const DEFAULT_ORDER_RATE_LIMIT: &str = "100/00:00:01";

/// Parses a positive risk-limit decimal string using the exact `rust_decimal::Decimal::from_str_exact`
/// parser used by `velod` CLI flags (rejecting surrounding whitespace, scientific notation like
/// `1e3`, and leading `_`).
pub fn parse_risk_decimal(input: &str) -> Option<Decimal> {
    Decimal::from_str_exact(input)
        .ok()
        .filter(|amount| *amount > Decimal::ZERO)
}

fn parse_ascii_uint<T: FromStr>(part: &str) -> Option<T> {
    let digits = part.strip_prefix('+').unwrap_or(part);
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse::<T>().ok())
        .flatten()
}

/// Parses a Nautilus-format order rate limit (`<limit>/<HH:MM:SS>`) into
/// `(limit, window, canonical_spec)` with a positive limit, unsigned ASCII-digit components
/// (preserving Rust/Nautilus acceptance of a single optional leading `+`), positive total
/// interval duration, and nanosecond-range overflow checking matching Nautilus
/// `LiveRiskEngineConfig`.
///
/// Non-canonical minute/second rollovers and leading `+` prefixes (such as `100/00:00:60`,
/// `100/00:60:00`, `100/+00:00:01`, and `+100/+00:+00:+60`) are accepted and canonicalized to
/// `<limit>/<HH:MM:SS>` (e.g. `100/00:01:00`, `100/01:00:00`, and `100/00:00:01`).
pub fn parse_order_rate_limit(input: &str) -> Result<(usize, Duration, String), String> {
    let trimmed = input.trim();
    let invalid = || {
        format!(
            "Invalid rate limit '{trimmed}' (expected <limit>/<HH:MM:SS> with positive limit and interval, e.g. {DEFAULT_ORDER_RATE_LIMIT})"
        )
    };
    let (limit_str, interval) = trimmed.split_once('/').ok_or_else(invalid)?;
    let limit = parse_ascii_uint::<usize>(limit_str)
        .filter(|&v| v > 0)
        .ok_or_else(invalid)?;
    let mut parts = interval.split(':');
    let hours = parts
        .next()
        .and_then(parse_ascii_uint::<u64>)
        .ok_or_else(invalid)?;
    let minutes = parts
        .next()
        .and_then(parse_ascii_uint::<u64>)
        .ok_or_else(invalid)?;
    let seconds = parts
        .next()
        .and_then(parse_ascii_uint::<u64>)
        .ok_or_else(invalid)?;
    if parts.next().is_some() {
        return Err(invalid());
    }
    let interval_secs = hours
        .checked_mul(3_600)
        .and_then(|h| minutes.checked_mul(60).and_then(|m| h.checked_add(m)))
        .and_then(|hm| hm.checked_add(seconds))
        .filter(|&total| total > 0 && total.checked_mul(1_000_000_000).is_some())
        .ok_or_else(invalid)?;
    let norm_hours = interval_secs / 3_600;
    let norm_minutes = (interval_secs % 3_600) / 60;
    let norm_seconds = interval_secs % 60;
    let canonical = format!("{limit}/{norm_hours:02}:{norm_minutes:02}:{norm_seconds:02}");
    Ok((limit, Duration::from_secs(interval_secs), canonical))
}

/// Validates and canonicalizes a Nautilus-format order rate limit (`<limit>/<HH:MM:SS>`) with a
/// positive limit and positive, nanosecond-representable total interval duration.
pub fn validate_order_rate_limit(input: &str) -> Result<String, String> {
    parse_order_rate_limit(input).map(|(_, _, canonical)| canonical)
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Request {
    pub expression: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workdir: Option<PathBuf>,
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
    DaemonInfo {
        info: DaemonInfo,
    },
    ShutdownAck,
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
    Instrument(InstrumentInfo),
    Instruments(InstrumentPage),
    RecoveryStatus(RecoveryStatus),
    AccountConnection(AccountConnectionStatus),
    RiskStatus(RiskStatus),
    PendingOrders(PendingOrders),
    StrategyRuns(Vec<StrategyStatus>),
    StrategyCommands(Vec<RegisteredStrategyCommand>),
    StrategyCommandResult(StrategyCommandExecution),
    StrategyHandover(StrategyHandoverResult),
    ReplayStatus(ReplayStatus),
    Order(OrderStatusReport),
    OrderBatch(OrderBatchResult),
    Scale(ScaleResult),
    ProtectedEntry(ProtectedEntryResult),
    Amend(AmendResult),
    Cancel(CancelResult),
    CancelBatch(CancelBatchResult),
    CloseBatch(CloseBatchResult),
    TwapPlaced(TwapPlacedResult),
    TwapHistory(Vec<TwapHistoryRow>),
    TwapCancel(TwapCancelResult),
    TrailingStopPlaced(TrailingStopPlacedResult),
    Orders(Vec<OrderStatusReport>),
    OrderHistory(Vec<OrderStatusReport>),
    Protection(Vec<ProtectionLegResult>),
    Fills(Vec<FillReport>),
    Funding(Vec<FundingPayment>),
    Positions(Vec<PositionStatusReport>),
    PositionDetails(Vec<PositionDetails>),
    MarginSettings(MarginSettings),
    MarginSettingsChange(MarginSettingsChange),
    MarginAdjustment(MarginAdjustment),
    Account(AccountState),
    OrderStatus(Option<OrderStatusReport>),
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct RegisteredStrategyCommand {
    pub run_id: String,
    pub strategy: String,
    pub version: String,
    pub command: StrategyCustomCommandSpec,
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct StrategyCommandExecution {
    pub run_id: String,
    pub version: String,
    pub command: String,
    pub data: serde_json::Value,
    #[serde(default)]
    pub logs: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct StrategyHandoverResult {
    pub from_run_id: String,
    pub to_run_id: String,
    pub instrument_id: InstrumentId,
    pub old_run_epoch: u64,
    pub new_run_epoch: u64,
    pub canceled_orders: usize,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayState {
    #[default]
    Idle,
    Ready,
    Running,
    Paused,
    Stopped,
    Completed,
    Failed,
}

impl ReplayState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Ready => "ready",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Running | Self::Paused)
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReplayStatus {
    pub state: ReplayState,
    pub job_id: Option<u64>,
    pub frames: u64,
    pub time_ms: Option<u64>,
    pub error: Option<String>,
    pub configured_initial_balance: Option<Money>,
    pub job_initial_balance: Option<Money>,
}

/// Standardized backtest performance summary produced upon completion or stop.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct BacktestSummary {
    pub start_time_ms: Option<u64>,
    pub end_time_ms: Option<u64>,
    pub frames: u64,
    pub initial_balance: Option<Money>,
    pub final_balance: Option<Money>,
    pub final_equity: Option<Money>,
    pub realized_pnl: Decimal,
    pub unrealized_pnl: Decimal,
    pub total_fees: Decimal,
    pub fill_count: u64,
    pub max_drawdown: Decimal,
    pub pending_unsubmitted_commands: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketProduct {
    Perpetual,
    Hip3,
    Spot,
    Outcome,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InstrumentInfo {
    pub symbol: String,
    pub instrument: InstrumentId,
    pub product: MarketProduct,
    pub price_increment: Price,
    pub size_increment: Quantity,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct InstrumentPage {
    pub instruments: Vec<InstrumentInfo>,
    pub page: u32,
    pub page_size: u32,
    pub total: u32,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryState {
    #[default]
    Disabled,
    Initializing,
    Ready,
    WaitingForReconciliation,
}

#[derive(Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct RecoveryStatus {
    pub state: RecoveryState,
    pub pending_count: u32,
    pub native_unconfirmed_count: u32,
    pub account_configured: bool,
    pub execution_connected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db: Option<DbHealthSummary>,
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct AccountConnectionStatus {
    pub environment: Environment,
    pub connected: bool,
    pub already_in_state: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_notional: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_market_exposure: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws_action_inflight: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db: Option<DbHealthSummary>,
}

/// Account admission settings. Limits use each instrument's quote currency.
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RiskStatus {
    pub paused: bool,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
}

#[derive(Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PendingOrders {
    pub total: u32,
    pub orders: Vec<PendingOrder>,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PendingOrder {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    pub intent: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PositionDetails {
    pub position: PositionStatusReport,
    pub mark_price: Option<Price>,
    pub unrealized_pnl: Option<Money>,
    pub margin_used: Option<Money>,
    pub leverage: Option<u32>,
    pub mode: Option<MarginMode>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct FundingPayment {
    pub ts_ms: u64,
    pub amount: Money,
    pub position_size: Decimal,
    pub funding_rate: Decimal,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MarginSettings {
    pub leverage: u32,
    pub mode: MarginMode,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MarginSettingsChange {
    pub requested: MarginSettings,
    pub observed: Option<MarginSettings>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MarginAdjustment {
    pub change: Money,
    pub margin_used: Option<Money>,
}

/// Identifies an order whose cancellation was acknowledged by the venue.
#[derive(Debug, Deserialize, Serialize)]
pub struct CancelResult {
    pub order_id: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct AmendResult {
    pub order_id: String,
    pub cloid: String,
    pub limit_price: Price,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity: Option<Quantity>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ScaleResult {
    pub instrument: InstrumentId,
    pub orders: Vec<ScaleOrderResult>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ScaleOrderResult {
    pub price: Price,
    pub quantity: Quantity,
    pub cloid: String,
    pub outcome: ScaleOrderOutcome,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "status", content = "data", rename_all = "snake_case")]
pub enum ScaleOrderOutcome {
    Accepted(OrderStatusReport),
    Rejected(CommandError),
    Unknown(CommandError),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OrderBatchResult {
    pub instrument: InstrumentId,
    pub accepted: usize,
    pub filled: usize,
    #[serde(default)]
    pub canceled: usize,
    pub denied: usize,
    pub rejected: usize,
    pub unknown: usize,
    pub orders: Vec<OrderBatchItem>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OrderBatchItem {
    pub client_order_id: String,
    pub outcome: OrderBatchOutcome,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "status", content = "data", rename_all = "snake_case")]
pub enum OrderBatchOutcome {
    Accepted(OrderStatusReport),
    Filled(OrderStatusReport),
    Canceled(OrderStatusReport),
    Denied(CommandError),
    Rejected(CommandError),
    Unknown(CommandError),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TwapHistoryRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub twap_id: Option<u64>,
    pub instrument: InstrumentId,
    pub side: OrderSide,
    pub size: Decimal,
    pub executed_size: Decimal,
    pub executed_notional: Decimal,
    pub minutes: u32,
    pub reduce_only: bool,
    pub randomize: bool,
    pub status: String,
    pub status_description: String,
    pub ts_ms: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TwapCancelResult {
    pub twap_id: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TwapPlacedResult {
    pub instrument: InstrumentId,
    pub side: OrderSide,
    pub quantity: Quantity,
    pub twap_id: u64,
    pub minutes: u32,
    pub randomize: bool,
    pub reduce_only: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TrailingStopPlacedResult {
    pub instrument: InstrumentId,
    pub side: OrderSide,
    pub quantity: Quantity,
    pub order_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retracement_percent: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retracement_price: Option<Price>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation_price: Option<Price>,
    pub reduce_only: bool,
}

pub const CANCEL_BATCH_CONFIRM_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Deserialize, Serialize)]
pub struct CancelBatchResult {
    pub canceled: usize,
    pub rejected: usize,
    pub unknown: usize,
    pub not_sent: usize,
    #[serde(default)]
    pub omitted: usize,
    pub items: Vec<CancelBatchItem>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CancelBatchItem {
    pub order_id: String,
    pub status: CancelBatchStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelBatchStatus {
    Canceled,
    Rejected,
    Unknown,
    NotSent,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CloseBatchResult {
    pub items: Vec<CloseBatchItem>,
    #[serde(default)]
    pub omitted: usize,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CloseBatchItem {
    pub instrument: InstrumentId,
    pub outcome: CloseBatchOutcome,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "status", content = "data", rename_all = "snake_case")]
pub enum CloseBatchOutcome {
    Flat,
    Submitted(OrderStatusReport),
    Failed(CommandError),
    Unknown(CommandError),
}

impl CloseBatchOutcome {
    pub fn is_incomplete(&self) -> bool {
        match self {
            Self::Flat => false,
            Self::Submitted(order) => {
                order.order_status != OrderStatus::Filled || order.filled_qty < order.quantity
            }
            Self::Failed(_) | Self::Unknown(_) => true,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtectionKind {
    StopLoss,
    TakeProfit,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ProtectionLegResult {
    pub kind: ProtectionKind,
    pub cloid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_price: Option<Price>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<OrderStatusReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<CommandError>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ProtectedEntryResult {
    pub entry_cloid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<OrderStatusReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_error: Option<CommandError>,
    pub legs: Vec<AttachedProtectionLeg>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct AttachedProtectionLeg {
    pub kind: ProtectionKind,
    pub cloid: String,
    pub state: AttachedProtectionState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_price: Option<Price>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<OrderStatusReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<CommandError>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachedProtectionState {
    WaitingForFill,
    WaitingForTrigger,
    Working,
    Finished,
    NotPlaced,
    Rejected,
    Unknown,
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

#[derive(Debug, Clone, Deserialize, Error, PartialEq, Eq, Serialize)]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_batch_accepts_legacy_replies_without_an_omitted_count() {
        let result: CancelBatchResult = serde_json::from_str(
            r#"{"canceled":1,"rejected":0,"unknown":0,"not_sent":0,"items":[{"order_id":"1","status":"canceled"}]}"#,
        )
        .unwrap();
        assert_eq!(result.canceled, 1);
        assert_eq!(result.omitted, 0);
        assert_eq!(result.items.len(), 1);
    }

    #[test]
    fn environment_labels_round_trip_and_paper_is_the_default() {
        assert_eq!(Environment::default(), Environment::Paper);
        for (environment, label) in [
            (Environment::Paper, "paper"),
            (Environment::Testnet, "testnet"),
            (Environment::Mainnet, "mainnet"),
            (Environment::Replay, "replay"),
        ] {
            assert_eq!(environment.to_string(), label);
            assert_eq!(label.parse::<Environment>(), Ok(environment));
            let value = serde_json::to_value(environment).unwrap();
            assert_eq!(value, label);
            assert_eq!(
                serde_json::from_value::<Environment>(value).unwrap(),
                environment
            );
        }
        assert_eq!(
            "backtest".parse::<Environment>(),
            Err(UnknownEnvironment::BacktestRemoved)
        );
        assert!(
            "backtest"
                .parse::<Environment>()
                .unwrap_err()
                .to_string()
                .contains("velo backtest run")
        );
    }

    #[test]
    fn risk_status_preserves_configured_decimal_limits() {
        let limit = "9007199254740993.125".parse().unwrap();
        let result = ExchangeResult::RiskStatus(RiskStatus {
            paused: true,
            max_order_notional: Some(limit),
            max_market_exposure: None,
        });
        let body = serde_json::to_value(result).unwrap();
        assert_eq!(body["kind"], "risk_status");
        let ExchangeResult::RiskStatus(decoded) = serde_json::from_value(body).unwrap() else {
            panic!("expected risk status");
        };
        assert!(decoded.paused);
        assert_eq!(decoded.max_order_notional, Some(limit));
        assert_eq!(decoded.max_market_exposure, None);
    }

    #[test]
    fn request_instrument_is_optional_and_preserved() {
        let body = serde_json::json!({"expression": "query quote"});
        let mut request: Request = serde_json::from_value(body.clone()).unwrap();
        assert!(request.instrument.is_none());
        assert_eq!(serde_json::to_value(&request).unwrap(), body);

        request.instrument = Some("dex:COIN".into());
        let body = serde_json::to_value(&request).unwrap();
        assert_eq!(body["instrument"], "dex:COIN");
        let decoded: Request = serde_json::from_value(body).unwrap();
        assert_eq!(decoded.instrument.as_deref(), Some("dex:COIN"));
    }

    #[test]
    fn ipc_request_and_reply_extend_protocol_without_breaking_legacy_requests() {
        let legacy = serde_json::json!({
            "expression": "query quote",
            "instrument": "BTC",
            "workdir": "/tmp/work"
        });
        let decoded: IpcRequest = serde_json::from_value(legacy.clone()).unwrap();
        assert!(matches!(
            decoded,
            IpcRequest::Command(Request { ref expression, .. }) if expression == "query quote"
        ));
        assert_eq!(serde_json::to_value(&decoded).unwrap(), legacy);

        let info_req = IpcRequest::Control(ControlRequest::DaemonInfo);
        let info_json = serde_json::to_value(&info_req).unwrap();
        assert_eq!(info_json, serde_json::json!({"control": "daemon_info"}));
        assert!(matches!(
            serde_json::from_value::<IpcRequest>(info_json).unwrap(),
            IpcRequest::Control(ControlRequest::DaemonInfo)
        ));

        let shutdown_req = IpcRequest::Control(ControlRequest::Shutdown);
        let shutdown_json = serde_json::to_value(&shutdown_req).unwrap();
        assert_eq!(shutdown_json, serde_json::json!({"control": "shutdown"}));
        assert!(matches!(
            serde_json::from_value::<IpcRequest>(shutdown_json).unwrap(),
            IpcRequest::Control(ControlRequest::Shutdown)
        ));

        let info = DaemonInfo {
            pid: 4242,
            environment: Environment::Testnet,
            execute_enabled: true,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: Some("/tmp/velod-testnet.log".into()),
            max_order_notional: Some("5000".parse().unwrap()),
            max_market_exposure: None,
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            ws_action_inflight: Some(24),
            db_health: None,
        };
        let reply = Reply::DaemonInfo { info: info.clone() };
        let reply_json = serde_json::to_value(&reply).unwrap();
        assert_eq!(reply_json["event"], "daemon_info");
        let Reply::DaemonInfo { info: decoded_info } = serde_json::from_value(reply_json).unwrap()
        else {
            panic!("expected daemon_info reply");
        };
        assert_eq!(decoded_info, info);

        let ack_json = serde_json::to_value(Reply::ShutdownAck).unwrap();
        assert_eq!(ack_json, serde_json::json!({"event": "shutdown_ack"}));
        assert!(matches!(
            serde_json::from_value::<Reply>(ack_json).unwrap(),
            Reply::ShutdownAck
        ));
    }

    #[test]
    fn parse_risk_decimal_matches_velod_decimal_semantics() {
        let thousand = parse_risk_decimal("1000").unwrap();
        assert_eq!(parse_risk_decimal("1_000"), Some(thousand));
        assert_eq!(parse_risk_decimal("1000.00"), Some(thousand));
        assert_eq!(parse_risk_decimal("1_000.0_0"), Some(thousand));
        assert_eq!(parse_risk_decimal(" 1000 "), None);
        assert_eq!(parse_risk_decimal("1e3"), None);
        assert_eq!(parse_risk_decimal("_1000"), None);
        assert_eq!(parse_risk_decimal("0"), None);
        assert_eq!(parse_risk_decimal("-100"), None);
        assert_eq!(parse_risk_decimal("abc"), None);
    }

    #[test]
    fn validate_order_rate_limit_checks_syntax_bounds_and_positive_duration() {
        assert_eq!(
            validate_order_rate_limit("100/00:00:01").unwrap(),
            "100/00:00:01"
        );
        assert_eq!(
            validate_order_rate_limit(" 400/00:01:30 ").unwrap(),
            "400/00:01:30"
        );
        assert_eq!(
            parse_order_rate_limit("100/00:00:60").unwrap(),
            (100, Duration::from_secs(60), "100/00:01:00".to_owned())
        );
        assert_eq!(
            validate_order_rate_limit("100/00:00:60").unwrap(),
            "100/00:01:00"
        );
        assert_eq!(
            parse_order_rate_limit("100/00:60:00").unwrap(),
            (100, Duration::from_secs(3_600), "100/01:00:00".to_owned())
        );
        assert_eq!(
            validate_order_rate_limit("100/00:60:00").unwrap(),
            "100/01:00:00"
        );
        assert_eq!(
            validate_order_rate_limit("100/00:01:00").unwrap(),
            "100/00:01:00"
        );
        assert_eq!(
            validate_order_rate_limit("00100/0:59:60").unwrap(),
            "100/01:00:00"
        );
        assert_eq!(
            parse_order_rate_limit("50/100:00:00").unwrap(),
            (50, Duration::from_secs(360_000), "50/100:00:00".to_owned())
        );
        assert_eq!(
            parse_order_rate_limit("+100/00:00:01").unwrap(),
            (100, Duration::from_secs(1), "100/00:00:01".to_owned())
        );
        assert_eq!(
            parse_order_rate_limit("100/+00:00:01").unwrap(),
            (100, Duration::from_secs(1), "100/00:00:01".to_owned())
        );
        assert_eq!(
            parse_order_rate_limit("+100/+00:+00:+01").unwrap(),
            (100, Duration::from_secs(1), "100/00:00:01".to_owned())
        );
        assert_eq!(
            parse_order_rate_limit("+100/+00:+00:+60").unwrap(),
            (100, Duration::from_secs(60), "100/00:01:00".to_owned())
        );
        assert_eq!(
            validate_order_rate_limit("100/+00:+60:+00").unwrap(),
            "100/01:00:00"
        );
        // Exact Nautilus DurationNanos::MAX boundary (u64::MAX / 1_000_000_000 = 18_446_744_073s).
        assert_eq!(
            parse_order_rate_limit("100/5124095:34:33").unwrap(),
            (
                100,
                Duration::from_secs(18_446_744_073),
                "100/5124095:34:33".to_owned()
            )
        );
        for bad in [
            "bogus",
            "0/00:00:01",
            "+0/00:00:01",
            "100/00:00:00",
            "100/+00:+00:+00",
            "100/00:01",
            "100/00:00:01:00",
            "-1/00:00:01",
            "100/-00:00:01",
            "100/00:-1:00",
            "++100/00:00:01",
            "100/++00:00:01",
            "+-100/00:00:01",
            "-+100/00:00:01",
            "+/00:00:01",
            "100/+:00:01",
            "100/00:+:01",
            "100/00:00:+",
            "100/+ 00:00:01",
            "100/00:00:01a",
            "100 /00:00:01",
            "100/ 00:00:01",
            "100/00: 01:00",
            "1_00/00:00:01",
            "100/5124095:34:34",
            "100/18446744073709551615:00:00",
            "18446744073709551616/00:00:01",
        ] {
            assert!(
                validate_order_rate_limit(bad).is_err(),
                "expected err for {bad:?}"
            );
            assert!(
                parse_order_rate_limit(bad).is_err(),
                "expected parse err for {bad:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn daemon_info_serializes_non_utf8_log_path_lossily() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let raw = OsString::from_vec(b"/tmp/velod-\xff-paper.log".to_vec());
        let encoded = lossy_log_path(&raw).unwrap();
        assert!(encoded.contains('\u{FFFD}'));
        let info = DaemonInfo {
            pid: 7,
            environment: Environment::Paper,
            execute_enabled: false,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: Some(encoded),
            max_order_notional: None,
            max_market_exposure: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: None,
            db_health: None,
        };
        let wire = serde_json::to_string(&Reply::DaemonInfo { info: info.clone() }).unwrap();
        let Reply::DaemonInfo { info: decoded } = serde_json::from_str(&wire).unwrap() else {
            panic!("expected daemon_info reply");
        };
        assert_eq!(decoded, info);
    }

    #[test]
    fn daemon_info_and_service_status_db_health_are_backward_compatible() {
        let legacy_info = serde_json::json!({
            "pid": 123,
            "environment": "testnet",
            "execute_enabled": true,
            "offline": false,
            "book_feed": "l2Book"
        });
        let decoded: DaemonInfo = serde_json::from_value(legacy_info).unwrap();
        assert_eq!(decoded.db_health, None);

        let health = DbHealthSummary {
            schema_version: 2,
            expected_schema_version: 2,
            integrity_ok: true,
            writable: true,
            owner_epoch: 3,
            restored_requires_reconcile: true,
            last_backup_ms: Some(1_700_000_000_500),
            db_path: "/tmp/velo-testnet.sqlite3".into(),
        };
        let mut with_health = decoded;
        with_health.db_health = Some(health.clone());
        let encoded = serde_json::to_value(&with_health).unwrap();
        assert_eq!(encoded["db_health"]["schema_version"], 2);
        assert_eq!(encoded["db_health"]["owner_epoch"], 3);
        assert_eq!(encoded["db_health"]["restored_requires_reconcile"], true);
        let round_trip: DaemonInfo = serde_json::from_value(encoded).unwrap();
        assert_eq!(round_trip, with_health);

        let status = ExchangeResult::RecoveryStatus(RecoveryStatus {
            state: RecoveryState::Ready,
            pending_count: 1,
            native_unconfirmed_count: 0,
            account_configured: true,
            execution_connected: true,
            last_error: None,
            db: Some(health.clone()),
        });
        let status_json = serde_json::to_value(&status).unwrap();
        assert_eq!(status_json["kind"], "recovery_status");
        assert_eq!(status_json["data"]["state"], "ready");
        assert_eq!(status_json["data"]["pending_count"], 1);
        assert_eq!(status_json["data"]["account_configured"], true);
        assert_eq!(status_json["data"]["execution_connected"], true);
        assert_eq!(status_json["data"]["db"]["schema_version"], 2);
        assert_eq!(status_json["data"]["db"]["owner_epoch"], 3);
        let ExchangeResult::RecoveryStatus(decoded_status) =
            serde_json::from_value(status_json).unwrap()
        else {
            panic!("expected RecoveryStatus");
        };
        assert_eq!(decoded_status.pending_count, 1);
        assert_eq!(decoded_status.db, Some(health));

        let without_db = ExchangeResult::RecoveryStatus(RecoveryStatus::default());
        let without_db_json = serde_json::to_value(&without_db).unwrap();
        assert_eq!(without_db_json["kind"], "recovery_status");
        assert!(without_db_json["data"].get("db").is_none());

        // Legacy RecoveryStatus JSON without `"db"` deserializes cleanly with `db: None`.
        let legacy_status = serde_json::json!({
            "kind": "recovery_status",
            "data": {
                "state": "ready",
                "pending_count": 0,
                "native_unconfirmed_count": 0,
                "account_configured": true,
                "execution_connected": true
            }
        });
        let ExchangeResult::RecoveryStatus(legacy_decoded) =
            serde_json::from_value(legacy_status).unwrap()
        else {
            panic!("expected legacy RecoveryStatus");
        };
        assert_eq!(legacy_decoded.db, None);
    }

    #[test]
    fn account_connection_status_round_trips_with_and_without_db_health() {
        let db = DbHealthSummary {
            schema_version: 2,
            expected_schema_version: 2,
            integrity_ok: true,
            writable: true,
            owner_epoch: 5,
            restored_requires_reconcile: false,
            last_backup_ms: Some(1_700_000_000_000),
            db_path: "/tmp/velo-testnet.sqlite3".into(),
        };
        let connected = ExchangeResult::AccountConnection(AccountConnectionStatus {
            environment: Environment::Testnet,
            connected: true,
            already_in_state: false,
            account_id: Some("HYPERLIQUID-001".into()),
            max_order_notional: Some("1000".parse().unwrap()),
            max_market_exposure: Some("5000".parse().unwrap()),
            ws_action_inflight: Some(64),
            db: Some(db.clone()),
        });
        let encoded = serde_json::to_value(&connected).unwrap();
        assert_eq!(encoded["kind"], "account_connection");
        assert_eq!(encoded["data"]["environment"], "testnet");
        assert_eq!(encoded["data"]["connected"], true);
        assert_eq!(encoded["data"]["already_in_state"], false);
        assert_eq!(encoded["data"]["account_id"], "HYPERLIQUID-001");
        assert_eq!(encoded["data"]["ws_action_inflight"], 64);
        assert_eq!(encoded["data"]["db"]["owner_epoch"], 5);
        let ExchangeResult::AccountConnection(decoded) = serde_json::from_value(encoded).unwrap()
        else {
            panic!("expected AccountConnection");
        };
        assert!(decoded.connected);
        assert_eq!(decoded.db, Some(db));

        let disconnected = ExchangeResult::AccountConnection(AccountConnectionStatus {
            environment: Environment::Mainnet,
            connected: false,
            already_in_state: true,
            account_id: None,
            max_order_notional: None,
            max_market_exposure: None,
            ws_action_inflight: None,
            db: None,
        });
        let disc_json = serde_json::to_value(&disconnected).unwrap();
        assert_eq!(disc_json["kind"], "account_connection");
        assert_eq!(disc_json["data"]["connected"], false);
        assert_eq!(disc_json["data"]["already_in_state"], true);
        assert!(disc_json["data"].get("db").is_none());
        let ExchangeResult::AccountConnection(disc_decoded) =
            serde_json::from_value(disc_json).unwrap()
        else {
            panic!("expected AccountConnection");
        };
        assert!(!disc_decoded.connected);
        assert!(disc_decoded.already_in_state);
    }

    #[test]
    fn guarded_command_roundtrips_on_current_ipc_and_fails_deserialization_on_legacy_70_velod() {
        // Exact pre-UX-1 7.0 `IpcRequest` mirror (`Request` without `deny_unknown_fields`).
        #[derive(Debug, Deserialize)]
        #[serde(tag = "control", rename_all = "snake_case", deny_unknown_fields)]
        enum Legacy70ControlRequest {
            DaemonInfo,
            Shutdown,
        }

        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct Legacy70Request {
            expression: String,
            #[serde(default)]
            instrument: Option<String>,
            #[serde(default)]
            workdir: Option<PathBuf>,
        }

        #[derive(Debug, Deserialize)]
        #[serde(untagged)]
        #[allow(dead_code)]
        enum Legacy70IpcRequest {
            Control(Legacy70ControlRequest),
            Command(Legacy70Request),
        }

        let guarded = IpcRequest::GuardedCommand(GuardedCommandRequest {
            guarded_command: Request {
                expression: "limit buy 0.01 at 50000 for BTC".into(),
                instrument: Some("BTC".into()),
                workdir: None,
            },
            expected_execute_mode: false,
        });

        let encoded = serde_json::to_value(&guarded).unwrap();
        assert_eq!(encoded["expected_execute_mode"], false);
        assert_eq!(
            encoded["guarded_command"]["expression"],
            "limit buy 0.01 at 50000 for BTC"
        );
        assert!(
            encoded.get("expression").is_none(),
            "guarded command must not carry a top-level expression field: {encoded}"
        );
        assert!(
            encoded.get("control").is_none(),
            "guarded command must not carry a top-level control tag: {encoded}"
        );

        // Current UX-1 `IpcRequest` round-trips cleanly.
        let decoded: IpcRequest = serde_json::from_value(encoded.clone()).unwrap();
        let IpcRequest::GuardedCommand(roundtripped) = decoded else {
            panic!("expected GuardedCommand variant, got {decoded:?}");
        };
        assert!(!roundtripped.expected_execute_mode);
        assert_eq!(
            roundtripped.guarded_command.expression,
            "limit buy 0.01 at 50000 for BTC"
        );
        assert_eq!(
            roundtripped.guarded_command.instrument.as_deref(),
            Some("BTC")
        );

        // Pre-UX-1 7.0 `velod` MUST reject the guarded wire frame during deserialization before dispatch.
        let wire_str = serde_json::to_string(&guarded).unwrap();
        assert!(
            serde_json::from_str::<Legacy70IpcRequest>(&wire_str).is_err(),
            "legacy 7.0 IpcRequest must reject GuardedCommand before dispatch: {wire_str}"
        );
    }
}
