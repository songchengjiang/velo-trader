use std::{collections::BTreeMap, ffi::OsStr, fmt, path::PathBuf, str::FromStr, time::Duration};

use nautilus_model::{
    data::QuoteTick,
    enums::OrderStatus,
    events::AccountState,
    identifiers::InstrumentId,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    command::{Command, MarginMode},
    strategy::StrategyStatus,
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

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
#[expect(
    clippy::large_enum_variant,
    reason = "IPC request enum decoded once per frame"
)]
pub enum IpcRequest {
    Control(ControlRequest),
    Command(Request),
}

/// Authoritative daemon execution mode.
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
    pub max_account_exposure: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_adverse_price_bps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_spread_bps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_submit_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_modify_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws_action_inflight: Option<usize>,
}

impl DaemonInfo {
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

    #[must_use]
    pub const fn is_live_execution_enabled(&self) -> bool {
        matches!(self.execution_mode(), DaemonExecutionMode::Live)
    }
}

pub fn lossy_log_path(path: &OsStr) -> Option<String> {
    (!path.is_empty()).then(|| path.to_string_lossy().into_owned())
}

pub const DEFAULT_ORDER_RATE_LIMIT: &str = "100/00:00:01";
pub const DEFAULT_MAX_ADVERSE_PRICE_BPS: u32 = 500;
pub const DEFAULT_MAX_SPREAD_BPS: u32 = 200;
pub const MAX_ADVERSE_PRICE_BPS_LIMIT: u32 = 9_999;
pub const MAX_SPREAD_BPS_LIMIT: u32 = 10_000;

pub fn parse_risk_decimal(input: &str) -> Option<Decimal> {
    Decimal::from_str_exact(input)
        .ok()
        .filter(|amount| *amount > Decimal::ZERO)
}

pub fn parse_adverse_price_bps(input: &str) -> Result<u32, String> {
    if input.is_empty() || !input.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "Invalid max-adverse-price-bps {input:?}: expected a positive integer in 1..={MAX_ADVERSE_PRICE_BPS_LIMIT}"
        ));
    }
    let value = input.parse::<u32>().map_err(|_| {
        format!(
            "Invalid max-adverse-price-bps {input:?}: expected a positive integer in 1..={MAX_ADVERSE_PRICE_BPS_LIMIT}"
        )
    })?;
    if !(1..=MAX_ADVERSE_PRICE_BPS_LIMIT).contains(&value) {
        return Err(format!(
            "Invalid max-adverse-price-bps {value}: expected a value in 1..={MAX_ADVERSE_PRICE_BPS_LIMIT}"
        ));
    }
    Ok(value)
}

pub fn parse_spread_bps(input: &str) -> Result<u32, String> {
    if input.is_empty() || !input.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "Invalid max-spread-bps {input:?}: expected a positive integer in 1..={MAX_SPREAD_BPS_LIMIT}"
        ));
    }
    let value = input.parse::<u32>().map_err(|_| {
        format!(
            "Invalid max-spread-bps {input:?}: expected a positive integer in 1..={MAX_SPREAD_BPS_LIMIT}"
        )
    })?;
    if !(1..=MAX_SPREAD_BPS_LIMIT).contains(&value) {
        return Err(format!(
            "Invalid max-spread-bps {value}: expected a value in 1..={MAX_SPREAD_BPS_LIMIT}"
        ));
    }
    Ok(value)
}

fn parse_ascii_uint<T: FromStr>(part: &str) -> Option<T> {
    let digits = part.strip_prefix('+').unwrap_or(part);
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse::<T>().ok())
        .flatten()
}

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

pub fn validate_order_rate_limit(input: &str) -> Result<String, String> {
    parse_order_rate_limit(input).map(|(_, _, canonical)| canonical)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Request {
    pub command: Command,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workdir: Option<PathBuf>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
#[expect(
    clippy::large_enum_variant,
    reason = "Keep Reply payloads compact on the wire"
)]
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
    pub command: Command,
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
    Book(BookSnapshotResult),
    RecoveryStatus(RecoveryStatus),
    RiskStatus(RiskStatus),
    StrategyRuns(Vec<StrategyStatus>),
    ReplayStatus(ReplayStatus),
    Order(OrderStatusReport),
    OrderBatch(OrderBatchResult),
    Amend(AmendResult),
    Cancel(CancelResult),
    CancelBatch(CancelBatchResult),
    CloseBatch(CloseBatchResult),
    Nuke(NukeReport),
    Orders(Vec<OrderStatusReport>),
    Fills(Vec<FillReport>),
    Funding(Vec<FundingPayment>),
    Positions(Vec<PositionStatusReport>),
    PositionDetails(Vec<PositionDetails>),
    MarginSettings(MarginSettings),
    MarginSettingsChange(MarginSettingsChange),
    Account(AccountState),
    OrderStatus(Option<OrderStatusReport>),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BookLevel {
    pub price: Price,
    pub size: Quantity,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BookSnapshotResult {
    pub instrument: InstrumentId,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub ts_event: u64,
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

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct BacktestSummary {
    pub start_time_ms: Option<u64>,
    pub end_time_ms: Option<u64>,
    pub frames: u64,
    pub initial_balance: Option<Money>,
    pub final_balance: Option<Money>,
    #[serde(default)]
    pub final_available_balance: Option<Money>,
    #[serde(default)]
    pub funding_cashflow: Decimal,
    #[serde(default)]
    pub funding_disabled: bool,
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
    #[serde(default)]
    pub orphan_open_order_count: u32,
    pub account_configured: bool,
    pub execution_connected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nuke_task: Option<NukeStatusSummary>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NukeTaskState {
    Latched,
    FreezingParticipants,
    Canceling,
    ReconcilingFills,
    Reducing,
    Verifying,
    CompletedLatched,
    HaltedForManualReview,
}

impl NukeTaskState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Latched => "latched",
            Self::FreezingParticipants => "freezing_participants",
            Self::Canceling => "canceling",
            Self::ReconcilingFills => "reconciling_fills",
            Self::Reducing => "reducing",
            Self::Verifying => "verifying",
            Self::CompletedLatched => "completed_latched",
            Self::HaltedForManualReview => "halted_for_manual_review",
        }
    }

    #[must_use]
    pub fn parse(input: &str) -> Option<Self> {
        match input {
            "latched" => Some(Self::Latched),
            "freezing_participants" => Some(Self::FreezingParticipants),
            "canceling" => Some(Self::Canceling),
            "reconciling_fills" => Some(Self::ReconcilingFills),
            "reducing" => Some(Self::Reducing),
            "verifying" => Some(Self::Verifying),
            "completed_latched" => Some(Self::CompletedLatched),
            "halted_for_manual_review" => Some(Self::HaltedForManualReview),
            _ => None,
        }
    }

    #[must_use]
    pub const fn is_in_progress(self) -> bool {
        !matches!(self, Self::CompletedLatched | Self::HaltedForManualReview)
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::CompletedLatched | Self::HaltedForManualReview)
    }
}

impl fmt::Display for NukeTaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NukeTaskState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or_else(|| format!("unknown nuke task state {s:?}"))
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct NukeParticipantSummary {
    pub participant: String,
    pub frozen_count: usize,
    pub canceled_pending_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub frozen_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NukeOrderSummary {
    pub instrument: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub venue_order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloid: Option<String>,
    pub side: String,
    pub quantity: Decimal,
    pub filled_qty: Decimal,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NukeCloseAttempt {
    pub instrument: String,
    pub action_id: String,
    pub side: String,
    pub requested_qty: Decimal,
    pub filled_qty: Decimal,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub venue_order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NukeResidualPosition {
    pub instrument: String,
    pub side: String,
    pub quantity: Decimal,
    #[serde(default)]
    pub unattributed: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NukeScope {
    All,
    Instrument { instrument: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NukeReport {
    pub task_id: String,
    pub account_id: String,
    pub state: NukeTaskState,
    pub force_close_all: bool,
    pub latched: bool,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_at_ms: Option<u64>,
    pub scope: NukeScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_scope: Option<String>,
    #[serde(default)]
    pub frozen_participants: Vec<NukeParticipantSummary>,
    #[serde(default)]
    pub canceled_orders: Vec<NukeOrderSummary>,
    #[serde(default)]
    pub close_attempts: Vec<NukeCloseAttempt>,
    #[serde(default)]
    pub residual_positions: Vec<NukeResidualPosition>,
    #[serde(default)]
    pub failure_reasons: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NukeStatusSummary {
    pub task_id: String,
    pub state: NukeTaskState,
    pub force_close_all: bool,
    pub latched: bool,
    pub updated_at_ms: u64,
    pub residual_position_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failure_reasons: Vec<String>,
}

impl NukeReport {
    #[must_use]
    pub fn to_status_summary(&self, currently_latched: bool) -> NukeStatusSummary {
        NukeStatusSummary {
            task_id: self.task_id.clone(),
            state: self.state,
            force_close_all: self.force_close_all,
            latched: currently_latched,
            updated_at_ms: self.updated_at_ms,
            residual_position_count: self.residual_positions.len(),
            failure_reasons: self.failure_reasons.clone(),
        }
    }
}

/// Per-strategy risk summary shown in `risk status` / `query risk`.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct StrategyRiskStatus {
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_notional: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_market_exposure: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_orders: Option<usize>,
    #[serde(default)]
    pub open_notional: Decimal,
}

/// Account admission settings and live O(1) ledger summary.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct RiskStatus {
    pub paused: bool,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_account_exposure: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_adverse_price_bps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_spread_bps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_daily_loss: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_drawdown_pct: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_orders: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_submit_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cancel_rate: Option<String>,
    #[serde(default)]
    pub open_orders_count: usize,
    #[serde(default)]
    pub total_open_notional: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_equity: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_equity: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub day_start_equity: Option<Decimal>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub per_strategy: BTreeMap<String, StrategyRiskStatus>,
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

pub const CANCEL_BATCH_CONFIRM_TIMEOUT: Duration = Duration::from_secs(15);
pub const NUKE_INLINE_WAIT: Duration = Duration::from_secs(55);
pub const CLOSE_BATCH_DEADLINE_BUDGET: Duration = Duration::from_secs(34);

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

pub const CLOSE_UNSUBMITTED_DEADLINE_CODE: &str = "close_deadline_exceeded";
pub const CLOSE_UNSUBMITTED_DISCONNECTED_CODE: &str = "client_disconnected";

#[must_use]
pub fn is_unsubmitted_close_error(error: &CommandError) -> bool {
    matches!(
        error.code.as_str(),
        CLOSE_UNSUBMITTED_DEADLINE_CODE | CLOSE_UNSUBMITTED_DISCONNECTED_CODE
    )
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct CloseBatchSummary {
    pub total: usize,
    pub submitted: usize,
    pub filled: usize,
    pub incomplete: usize,
    pub unknown: usize,
    pub failed: usize,
    pub unsubmitted: usize,
    #[serde(default)]
    pub flat: usize,
}

impl CloseBatchSummary {
    #[must_use]
    pub fn from_items(items: &[CloseBatchItem]) -> Self {
        let mut summary = Self::default();
        for item in items {
            summary.total += 1;
            match &item.outcome {
                CloseBatchOutcome::Flat => summary.flat += 1,
                CloseBatchOutcome::Submitted(order) => {
                    summary.submitted += 1;
                    if is_incomplete_close_order(order) {
                        summary.incomplete += 1;
                    } else {
                        summary.filled += 1;
                    }
                }
                CloseBatchOutcome::Unknown(_) => summary.unknown += 1,
                CloseBatchOutcome::Failed(error) if is_unsubmitted_close_error(error) => {
                    summary.unsubmitted += 1;
                }
                CloseBatchOutcome::Failed(_) => summary.failed += 1,
            }
        }
        summary
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CloseBatchResult {
    pub items: Vec<CloseBatchItem>,
    #[serde(default)]
    pub omitted: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<CloseBatchSummary>,
}

impl CloseBatchResult {
    #[must_use]
    pub fn from_items(items: Vec<CloseBatchItem>) -> Self {
        let summary = CloseBatchSummary::from_items(&items);
        Self {
            items,
            omitted: 0,
            summary: Some(summary),
        }
    }

    #[must_use]
    pub fn effective_summary(&self) -> CloseBatchSummary {
        self.summary
            .unwrap_or_else(|| CloseBatchSummary::from_items(&self.items))
    }

    #[must_use]
    pub fn is_incomplete(&self) -> bool {
        let summary = self.effective_summary();
        self.omitted > 0
            || summary.incomplete > 0
            || summary.unknown > 0
            || summary.failed > 0
            || summary.unsubmitted > 0
            || self.items.iter().any(|item| item.outcome.is_incomplete())
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CloseBatchItem {
    pub instrument: InstrumentId,
    pub outcome: CloseBatchOutcome,
}

#[must_use]
pub fn is_incomplete_close_order(order: &OrderStatusReport) -> bool {
    order.order_status != OrderStatus::Filled || order.filled_qty < order.quantity
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "status", content = "data", rename_all = "snake_case")]
#[expect(
    clippy::large_enum_variant,
    reason = "Keep close batch receipts simple"
)]
pub enum CloseBatchOutcome {
    Flat,
    Submitted(OrderStatusReport),
    Failed(CommandError),
    Unknown(CommandError),
}

impl CloseBatchOutcome {
    #[must_use]
    pub fn unsubmitted(error: CommandError) -> Self {
        debug_assert!(is_unsubmitted_close_error(&error));
        Self::Failed(error)
    }

    #[must_use]
    pub fn is_unsubmitted(&self) -> bool {
        matches!(self, Self::Failed(error) if is_unsubmitted_close_error(error))
    }

    pub fn is_incomplete(&self) -> bool {
        match self {
            Self::Flat => false,
            Self::Submitted(order) => is_incomplete_close_order(order),
            Self::Failed(_) | Self::Unknown(_) => true,
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::QueryTarget;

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
    }

    #[test]
    fn typed_request_and_control_requests_round_trip() {
        let req = IpcRequest::Command(Request {
            command: Command::Query {
                target: QueryTarget::Quote {
                    symbol: Some("BTC".into()),
                    positional: None,
                },
            },
            instrument: Some("BTC".into()),
            workdir: None,
        });
        let wire = serde_json::to_value(&req).unwrap();
        let decoded: IpcRequest = serde_json::from_value(wire).unwrap();
        assert!(matches!(decoded, IpcRequest::Command(Request { .. })));

        let info_req = IpcRequest::Control(ControlRequest::DaemonInfo);
        let info_json = serde_json::to_value(&info_req).unwrap();
        assert_eq!(info_json, serde_json::json!({"control": "daemon_info"}));
        assert!(matches!(
            serde_json::from_value::<IpcRequest>(info_json).unwrap(),
            IpcRequest::Control(ControlRequest::DaemonInfo)
        ));
    }

    #[test]
    fn validate_order_rate_limit_checks_syntax_bounds_and_positive_duration() {
        assert_eq!(
            validate_order_rate_limit("100/00:00:01").unwrap(),
            "100/00:00:01"
        );
        assert_eq!(
            validate_order_rate_limit("100/00:00:60").unwrap(),
            "100/00:01:00"
        );
        assert_eq!(
            validate_order_rate_limit("100/00:60:00").unwrap(),
            "100/01:00:00"
        );
        for bad in [
            "bogus",
            "0/00:00:01",
            "100/00:00:00",
            "100/00:01",
            "-1/00:00:01",
            "100/5124095:34:34",
        ] {
            assert!(validate_order_rate_limit(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn risk_status_round_trips_extended_hft_limits() {
        let status = RiskStatus {
            paused: true,
            max_order_notional: Some(Decimal::from(5_000)),
            max_market_exposure: Some(Decimal::from(20_000)),
            max_account_exposure: Some(Decimal::from(50_000)),
            max_adverse_price_bps: Some(500),
            max_spread_bps: Some(200),
            max_daily_loss: Some(Decimal::from(1_000)),
            max_drawdown_pct: Some(Decimal::from(5)),
            max_open_orders: Some(32),
            max_order_submit_rate: Some("200/00:00:01".into()),
            max_cancel_rate: Some("100/00:00:01".into()),
            open_orders_count: 4,
            total_open_notional: Decimal::from(2_500),
            current_equity: Some(Decimal::from(99_500)),
            peak_equity: Some(Decimal::from(100_000)),
            day_start_equity: Some(Decimal::from(100_000)),
            per_strategy: BTreeMap::from([(
                "mm-btc".into(),
                StrategyRiskStatus {
                    paused: false,
                    max_order_notional: Some(Decimal::from(1_000)),
                    max_market_exposure: Some(Decimal::from(5_000)),
                    max_open_orders: Some(10),
                    open_notional: Decimal::from(500),
                },
            )]),
        };
        let wire = serde_json::to_value(ExchangeResult::RiskStatus(status.clone())).unwrap();
        let ExchangeResult::RiskStatus(decoded) = serde_json::from_value(wire).unwrap() else {
            panic!("expected RiskStatus");
        };
        assert_eq!(decoded, status);
    }
}
