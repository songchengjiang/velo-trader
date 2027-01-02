// SPDX-License-Identifier: MIT OR Apache-2.0
use crate::{
    command::{Command, MarginMode, Side},
    strategy::StrategyStatus,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, ffi::OsStr, fmt, str::FromStr, time::Duration};
use thiserror::Error;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    #[default]
    Paper,
    Testnet,
    Mainnet,
    Backtest,
}

impl Environment {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Paper => "paper",
            Self::Testnet => "testnet",
            Self::Mainnet => "mainnet",
            Self::Backtest => "backtest",
        }
    }
}
impl fmt::Display for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl FromStr for Environment {
    type Err = UnknownEnvironment;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        match input {
            "paper" => Ok(Self::Paper),
            "testnet" => Ok(Self::Testnet),
            "mainnet" => Ok(Self::Mainnet),
            "backtest" => Ok(Self::Backtest),
            _ => Err(UnknownEnvironment::Unknown(input.to_owned())),
        }
    }
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum UnknownEnvironment {
    #[error("unknown environment {0:?}. Expected paper, testnet, mainnet or backtest")]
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
pub enum IpcRequest {
    Control(ControlRequest),
    Backtest(crate::jobs::JobRequest),
    Command(Request),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonExecutionMode {
    ReadOnly,
    Live,
    Simulated,
}

pub const IPC_SCHEMA_VERSION: u32 = 1;
pub const ENGINE_PARITY_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonKind {
    #[default]
    Velod,
    Velot,
}

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct DaemonInfo {
    #[serde(default)]
    pub daemon_kind: DaemonKind,
    #[serde(default)]
    pub daemon_version: String,
    #[serde(default)]
    pub ipc_schema_version: u32,
    #[serde(default)]
    pub engine_parity_version: u32,
    #[serde(default)]
    pub sdk_version: String,
    #[serde(default)]
    pub sdk_sha256: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_instance_id: Option<String>,
    /// Admitted jobs, including those waiting for a worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_jobs: Option<usize>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_dexes: Option<Vec<String>>,
    /// Live configuration: 0 is off, positive seconds require DMS. Older daemons omit this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dms_timeout_secs: Option<u64>,
}

impl DaemonInfo {
    #[must_use]
    pub const fn execution_mode(&self) -> DaemonExecutionMode {
        match self.environment {
            Environment::Backtest => DaemonExecutionMode::ReadOnly,
            Environment::Paper => DaemonExecutionMode::Simulated,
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

fn parse_bps(input: &str, flag: &str, max: u32) -> Result<u32, String> {
    let value = (!input.is_empty() && input.bytes().all(|b| b.is_ascii_digit()))
        .then(|| input.parse::<u32>().ok())
        .flatten()
        .ok_or_else(|| {
            format!("Invalid {flag} {input:?}: expected a positive integer in 1..={max}")
        })?;
    if !(1..=max).contains(&value) {
        return Err(format!(
            "Invalid {flag} {value}: expected a value in 1..={max}"
        ));
    }
    Ok(value)
}

pub fn parse_adverse_price_bps(input: &str) -> Result<u32, String> {
    parse_bps(input, "max-adverse-price-bps", MAX_ADVERSE_PRICE_BPS_LIMIT)
}
pub fn parse_spread_bps(input: &str) -> Result<u32, String> {
    parse_bps(input, "max-spread-bps", MAX_SPREAD_BPS_LIMIT)
}

fn parse_ascii_uint<T: FromStr>(part: &str) -> Option<T> {
    let d = part.strip_prefix('+').unwrap_or(part);
    (!d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
        .then(|| d.parse::<T>().ok())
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
    let mut next_u64 = || {
        parts
            .next()
            .and_then(parse_ascii_uint::<u64>)
            .ok_or_else(invalid)
    };
    let (hours, minutes, seconds) = (next_u64()?, next_u64()?, next_u64()?);
    if parts.next().is_some() {
        return Err(invalid());
    }
    let secs = hours
        .checked_mul(3_600)
        .and_then(|h| minutes.checked_mul(60).and_then(|m| h.checked_add(m)))
        .and_then(|hm| hm.checked_add(seconds))
        .filter(|&total| total > 0 && total.checked_mul(1_000_000_000).is_some())
        .ok_or_else(invalid)?;
    Ok((
        limit,
        Duration::from_secs(secs),
        format!(
            "{limit}/{:02}:{:02}:{:02}",
            secs / 3_600,
            (secs % 3_600) / 60,
            secs % 60
        ),
    ))
}

pub fn validate_order_rate_limit(input: &str) -> Result<String, String> {
    parse_order_rate_limit(input).map(|(_, _, c)| c)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Request {
    pub command: Command,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    #[serde(default)]
    pub project_scoped: bool,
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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VeloOrderType {
    Market,
    Limit,
    StopMarket,
    StopLimit,
    MarketToLimit,
    MarketIfTouched,
    LimitIfTouched,
    TrailingStopMarket,
    TrailingStopLimit,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VeloTimeInForce {
    Gtc,
    Ioc,
    Fok,
    Gtd,
    Day,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VeloOrderStatus {
    Initialized,
    Denied,
    Submitted,
    Accepted,
    Rejected,
    Canceled,
    Expired,
    Triggered,
    PendingUpdate,
    PendingCancel,
    PartiallyFilled,
    Filled,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VeloLiquiditySide {
    Maker,
    Taker,
    Unknown,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VeloPositionSide {
    Flat,
    Long,
    Short,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct QuoteSnapshot {
    pub instrument_id: String,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub ts_event_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AccountSummary {
    pub account_id: String,
    pub account_type: String,
    pub base_currency: Option<String>,
    pub balances: Vec<AccountBalanceEntry>,
    pub margins: Vec<MarginBalanceEntry>,
    pub ts_event_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AccountBalanceEntry {
    pub currency: String,
    pub total: Decimal,
    pub locked: Decimal,
    pub free: Decimal,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MarginBalanceEntry {
    pub currency: String,
    pub initial: Decimal,
    pub maintenance: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct OrderReport {
    pub account_id: String,
    pub instrument_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    pub venue_order_id: String,
    pub side: Side,
    pub order_type: VeloOrderType,
    pub time_in_force: VeloTimeInForce,
    pub status: VeloOrderStatus,
    pub quantity: Decimal,
    pub filled_qty: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_price: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avg_px: Option<Decimal>,
    pub post_only: bool,
    pub reduce_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    pub ts_accepted_ms: u64,
    pub ts_last_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FillRecord {
    pub account_id: String,
    pub instrument_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    pub venue_order_id: String,
    pub trade_id: String,
    pub side: Side,
    pub last_qty: Decimal,
    pub last_px: Decimal,
    pub commission: Decimal,
    pub commission_currency: String,
    pub liquidity_side: VeloLiquiditySide,
    pub ts_event_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PositionReport {
    pub account_id: String,
    pub instrument_id: String,
    pub side: VeloPositionSide,
    pub quantity: Decimal,
    pub signed_qty: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avg_px_open: Option<Decimal>,
    pub ts_last_ms: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CommandResult {
    pub command: Command,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<LimitResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote: Option<QuoteSnapshot>,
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
    StrategyDeployed(crate::strategy_bundle::DeployedArtifact),
    AuditLogs(crate::audit_log::AuditLogPage),
    StrategyLogs(crate::strategy_log::StrategyLogPage),
    Order(OrderReport),
    OrderBatch(OrderBatchResult),
    Amend(AmendResult),
    Cancel(CancelResult),
    CancelBatch(CancelBatchResult),
    CloseBatch(CloseBatchResult),
    Nuke(NukeReport),
    Orders(Vec<OrderReport>),
    Fills(Vec<FillRecord>),
    Funding(Vec<FundingPayment>),
    Positions(Vec<PositionReport>),
    PositionDetails(Vec<PositionDetails>),
    MarginSettings(MarginSettings),
    MarginSettingsChange(MarginSettingsChange),
    TwapPlaced(TwapPlaced),
    TwapCancel(TwapCancel),
    TwapHistory(Vec<TwapHistoryEntry>),
    Account(AccountSummary),
    OrderStatus(Option<OrderReport>),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TwapPlaced {
    pub twap_id: u64,
    pub instrument: String,
    pub side: Side,
    pub size: Decimal,
    pub minutes: u32,
    pub randomize: bool,
    pub reduce_only: bool,
}

/// The venue acknowledged cancellation. Final executed size comes from history.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TwapCancel {
    pub twap_id: u64,
    pub instrument: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TwapHistoryEntry {
    pub twap_id: u64,
    pub coin: String,
    pub side: Side,
    pub size: Decimal,
    pub executed_size: Decimal,
    pub executed_notional: Decimal,
    pub minutes: u32,
    pub randomize: bool,
    pub reduce_only: bool,
    pub status: String,
    pub ts_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BookSnapshotResult {
    pub instrument: String,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub ts_event_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestState {
    #[default]
    Idle,
    Running,
    Stopped,
    Completed,
    Failed,
}

impl BacktestState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Stopped => "stopped",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Running)
    }
}

fn default_usdc() -> String {
    "USDC".into()
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BacktestSummary {
    #[serde(default = "default_usdc")]
    pub currency: String,
    pub start_time_ms: Option<u64>,
    pub end_time_ms: Option<u64>,
    pub frames: u64,
    pub initial_balance: Option<Decimal>,
    pub final_balance: Option<Decimal>,
    #[serde(default)]
    pub final_available_balance: Option<Decimal>,
    #[serde(default)]
    pub funding_cashflow: Decimal,
    #[serde(default)]
    pub funding_disabled: bool,
    pub final_equity: Option<Decimal>,
    pub realized_pnl: Decimal,
    pub unrealized_pnl: Decimal,
    pub total_fees: Decimal,
    pub fill_count: u64,
    pub max_drawdown: Decimal,
    pub pending_unsubmitted_commands: u64,
    #[serde(default)]
    pub maker_fills: u64,
    #[serde(default)]
    pub taker_fills: u64,
    #[serde(default)]
    pub maker_volume_ratio: Decimal,
    #[serde(default)]
    pub gross_pnl: Decimal,
    #[serde(default)]
    pub total_funding: Decimal,
    #[serde(default)]
    pub turnover_notional: Decimal,
    #[serde(default)]
    pub avg_hold_ms: u64,
    #[serde(default)]
    pub order_count: u64,
    #[serde(default)]
    pub cancel_count: u64,
    #[serde(default)]
    pub order_to_trade_ratio: Decimal,
}

impl Default for BacktestSummary {
    fn default() -> Self {
        Self {
            currency: default_usdc(),
            start_time_ms: Default::default(),
            end_time_ms: Default::default(),
            frames: Default::default(),
            initial_balance: Default::default(),
            final_balance: Default::default(),
            final_available_balance: Default::default(),
            funding_cashflow: Default::default(),
            funding_disabled: Default::default(),
            final_equity: Default::default(),
            realized_pnl: Default::default(),
            unrealized_pnl: Default::default(),
            total_fees: Default::default(),
            fill_count: Default::default(),
            max_drawdown: Default::default(),
            pending_unsubmitted_commands: Default::default(),
            maker_fills: Default::default(),
            taker_fills: Default::default(),
            maker_volume_ratio: Default::default(),
            gross_pnl: Default::default(),
            total_funding: Default::default(),
            turnover_notional: Default::default(),
            avg_hold_ms: Default::default(),
            order_count: Default::default(),
            cancel_count: Default::default(),
            order_to_trade_ratio: Default::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketProduct {
    Perpetual,
    Hip3,
    Spot,
    Outcome,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct InstrumentInfo {
    pub symbol: String,
    pub instrument: String,
    pub product: MarketProduct,
    pub price_increment: Decimal,
    pub size_increment: Decimal,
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
    #[serde(default)]
    pub unverified_fault_orders: usize,
    pub account_configured: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub funding_unsettled: bool,
    pub execution_connected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_health: Option<serde_json::Value>,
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
        !self.is_terminal()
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

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NukePositionVerification {
    #[default]
    NotApplicable,
    Unverified,
    VerifiedFlat,
    VerifiedWithResiduals,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NukeReport {
    #[serde(default)]
    pub position_verification: NukePositionVerification,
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
    #[serde(default)]
    pub position_verification: NukePositionVerification,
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
            position_verification: self.position_verification,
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

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct StrategyRiskStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub halt_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_daily_loss: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_consecutive_rejections: Option<u32>,
    #[serde(default)]
    pub daily_pnl: Decimal,
    #[serde(default)]
    pub consecutive_rejections: u32,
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

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct RiskStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub halt_reason: Option<String>,
    #[serde(default)]
    pub recovering: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_liquidation_buffer_bps: Option<u32>,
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
    #[serde(default)]
    pub audit_dropped: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub per_strategy: BTreeMap<String, StrategyRiskStatus>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PositionDetails {
    #[serde(default = "default_usdc")]
    pub currency: String,
    pub position: PositionReport,
    pub mark_price: Option<Decimal>,
    pub unrealized_pnl: Option<Decimal>,
    pub margin_used: Option<Decimal>,
    pub leverage: Option<u32>,
    pub mode: Option<MarginMode>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct FundingPayment {
    pub ts_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_id: Option<String>,
    pub currency: String,
    pub amount: Decimal,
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
    pub limit_price: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity: Option<Decimal>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OrderBatchResult {
    pub instrument: String,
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
    Accepted(OrderReport),
    Filled(OrderReport),
    Canceled(OrderReport),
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
        let mut s = Self::default();
        for item in items {
            s.total += 1;
            match &item.outcome {
                CloseBatchOutcome::Flat => s.flat += 1,
                CloseBatchOutcome::Submitted(order) => {
                    s.submitted += 1;
                    if is_incomplete_close_order(order) {
                        s.incomplete += 1;
                    } else {
                        s.filled += 1;
                    }
                }
                CloseBatchOutcome::Unknown(_) => s.unknown += 1,
                CloseBatchOutcome::Failed(err) if is_unsubmitted_close_error(err) => {
                    s.unsubmitted += 1
                }
                CloseBatchOutcome::Failed(_) => s.failed += 1,
            }
        }
        s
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
        let s = self.effective_summary();
        self.omitted > 0
            || s.incomplete > 0
            || s.unknown > 0
            || s.failed > 0
            || s.unsubmitted > 0
            || self.items.iter().any(|item| item.outcome.is_incomplete())
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CloseBatchItem {
    pub instrument: String,
    pub outcome: CloseBatchOutcome,
}

#[must_use]
pub fn is_incomplete_close_order(order: &OrderReport) -> bool {
    order.status != VeloOrderStatus::Filled || order.filled_qty < order.quantity
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "status", content = "data", rename_all = "snake_case")]
pub enum CloseBatchOutcome {
    Flat,
    Submitted(OrderReport),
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
    pub instrument: String,
    pub quantity: Decimal,
    pub limit_price: Decimal,
    pub notional: Decimal,
    pub currency: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MarketEstimate {
    pub reference_price: Decimal,
    pub quantity: Decimal,
    pub notional: Decimal,
    pub currency: String,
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
        assert_eq!("backtest".parse::<Environment>(), Ok(Environment::Backtest));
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
            project_scoped: false,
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
            halt_reason: Some("daily loss".into()),
            recovering: false,
            min_liquidation_buffer_bps: Some(250),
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
            audit_dropped: 0,
            per_strategy: BTreeMap::from([(
                "mm-btc".into(),
                StrategyRiskStatus {
                    halt_reason: None,
                    paused: false,
                    max_order_notional: Some(Decimal::from(1_000)),
                    max_market_exposure: Some(Decimal::from(5_000)),
                    max_open_orders: Some(10),
                    open_notional: Decimal::from(500),
                    max_daily_loss: Some(Decimal::from(100)),
                    max_consecutive_rejections: Some(3),
                    daily_pnl: Decimal::from(-5),
                    consecutive_rejections: 1,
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

#[test]
fn summary_amounts_are_decimal_strings_with_a_single_currency() {
    let summary = BacktestSummary {
        initial_balance: Some(Decimal::new(10000, 2)),
        final_balance: Some(Decimal::new(10200, 2)),
        final_available_balance: Some(Decimal::new(9900, 2)),
        final_equity: Some(Decimal::new(10300, 2)),
        ..Default::default()
    };
    let mut json = serde_json::to_value(&summary).unwrap();
    assert_eq!(json["currency"], "USDC");
    for (field, expected) in [
        ("initial_balance", "100.00"),
        ("final_balance", "102.00"),
        ("final_available_balance", "99.00"),
        ("final_equity", "103.00"),
    ] {
        assert_eq!(json[field], expected);
    }
    json.as_object_mut().unwrap().remove("currency");
    assert_eq!(
        serde_json::from_value::<BacktestSummary>(json).unwrap(),
        summary
    );
}
