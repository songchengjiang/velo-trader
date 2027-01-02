// SPDX-License-Identifier: MIT OR Apache-2.0
//! Versioned CLI output. These types do not participate in the IPC wire protocol.
use crate::{
    command::{Command, QueryTarget, RiskCmd, StratCmd, TwapCmd},
    protocol::{CommandError, Environment},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const CLI_JSON_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
pub struct CliEnvelope<T = Value> {
    pub schema_version: u32,
    pub ok: bool,
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<Environment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<CliError>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CliError {
    pub code: String,
    pub category: ErrorCategory,
    pub message: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCategory {
    InvalidInput,
    PolicyDenied,
    DaemonUnavailable,
    RiskDenied,
    StrategyError,
    ExecutionIncomplete,
    Canceled,
    InternalError,
}

pub fn classify_command_error(code: &str) -> (ErrorCategory, bool) {
    use ErrorCategory::*;
    let category = match code {
        "invalid_command"
        | "invalid_input"
        | "remote_profile_not_configured"
        | "invalid_binding"
        | "invalid_strategy_target"
        | "invalid_strategy_project"
        | "instrument_required"
        | "unknown_instrument"
        | "wrong_environment"
        | "unsupported_protocol_version"
        | "retired_command"
        | "session_only_command"
        | "interactive_only" => InvalidInput,
        "mainnet_account_not_configured"
        | "testnet_account_not_configured"
        | "account_not_configured"
        | "master_wallet_forbidden"
        | "agent_wallet_unauthorized"
        | "agent_wallet_expired"
        | "remote_credentials_unavailable"
        | "remote_auth_required"
        | "remote_auth_failed"
        | "remote_auth_expired"
        | "remote_auth_denied"
        | "read_only"
        | "unauthorized_instrument" => PolicyDenied,
        "daemon_version_mismatch" => return (DaemonUnavailable, false),
        "daemon_not_running"
        | "daemon_unavailable"
        | "ipc_timeout"
        | "ipc_error"
        | "too_many_requests"
        | "market_data_unavailable"
        | "reconciling"
        | "recovering" => DaemonUnavailable,
        "execution_incomplete"
        | "close_deadline_exceeded"
        | "client_disconnected"
        | "twap_unknown"
        | "nuke_unverified" => ExecutionIncomplete,
        "canceled" => Canceled,
        _ if code.starts_with("risk_")
            || [
                "notional",
                "exposure",
                "drawdown",
                "daily_loss",
                "spread",
                "adverse_price",
                "liquidation",
                "rate_limit",
                "stp",
                "dms",
                "halted",
                "paused",
                "opening_blocked",
            ]
            .iter()
            .any(|term| code.contains(term)) =>
        {
            RiskDenied
        }
        "audit_log_failed" => InternalError,
        "parity_version_mismatch" | "artifact_not_deployed" | "no_matching_tests" => StrategyError,
        _ if ["strategy_", "bundle_", "sandbox_", "ERR_"]
            .iter()
            .any(|prefix| code.starts_with(prefix)) =>
        {
            StrategyError
        }
        _ => InternalError,
    };
    (category, matches!(category, DaemonUnavailable | Canceled))
}

impl From<CommandError> for CliError {
    fn from(error: CommandError) -> Self {
        let (category, retryable) = classify_command_error(&error.code);
        Self {
            code: error.code,
            category,
            message: error.message,
            retryable,
            details: error.offset.map(|offset| json!({ "offset": offset })),
        }
    }
}

/// Match the parsed command, never its arguments or the user's alias.
pub fn canonical_command_name(command: &Command) -> &'static str {
    match command {
        Command::Use { .. } => "use",
        Command::Limit { .. } => "limit",
        Command::Market { .. } | Command::Buy { .. } | Command::Sell { .. } => "market",
        Command::Stop { .. } => "stop",
        Command::Take { .. } => "take",
        Command::Cancel { .. } => "cancel",
        Command::CancelAll { .. } => "cancel-all",
        Command::Amend { .. } => "amend",
        Command::Close { .. } => "close",
        Command::Leverage { .. } => "leverage",
        Command::Halt => "halt",
        Command::Resume => "resume",
        Command::Nuke { .. } => "nuke",
        Command::Twap { cmd } => match cmd {
            TwapCmd::Buy(_) => "twap.buy",
            TwapCmd::Sell(_) => "twap.sell",
            TwapCmd::Cancel { .. } => "twap.cancel",
        },
        Command::Risk { cmd } => match cmd {
            RiskCmd::Status => "risk.status",
            RiskCmd::Set { .. } => "risk.set",
            RiskCmd::Clear { .. } => "risk.clear",
            RiskCmd::ResetDrawdown => "risk.reset-drawdown",
        },
        Command::Query { target } => match target {
            QueryTarget::Instruments { .. } => "query.instruments",
            QueryTarget::Instrument { .. } => "query.instrument",
            QueryTarget::Quote { .. } => "query.quote",
            QueryTarget::Book { .. } => "query.book",
            QueryTarget::Balance => "query.balance",
            QueryTarget::Positions { .. } => "query.positions",
            QueryTarget::Orders { .. } => "query.orders",
            QueryTarget::Order { .. } => "query.order",
            QueryTarget::Twap { .. } => "query.twap",
            QueryTarget::Fills { .. } => "query.fills",
            QueryTarget::Funding { .. } => "query.funding",
            QueryTarget::Leverage { .. } => "query.leverage",
            QueryTarget::Risk => "query.risk",
            QueryTarget::Status => "query.status",
        },
        Command::Audit { .. } => "audit.logs",
        Command::Strat { cmd } => match cmd {
            StratCmd::Deploy { .. } => "strat.deploy",
            StratCmd::List => "strat.list",
            StratCmd::Start { .. } => "strat.start",
            StratCmd::Logs { .. } => "strat.logs",
            StratCmd::Pause { .. } => "strat.pause",
            StratCmd::Resume { .. } => "strat.resume",
            StratCmd::Stop { .. } => "strat.stop",
            StratCmd::Set { .. } => "strat.set",
            StratCmd::Status { .. } => "strat.status",
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserve_codes_offsets_and_retry_policy() {
        use ErrorCategory::*;
        for (category, retryable, codes) in [
            (
                InvalidInput,
                false,
                "invalid_command invalid_strategy_target retired_command session_only_command interactive_only",
            ),
            (
                PolicyDenied,
                false,
                "read_only mainnet_account_not_configured unauthorized_instrument",
            ),
            (
                DaemonUnavailable,
                true,
                "daemon_not_running ipc_error ipc_timeout recovering too_many_requests",
            ),
            (
                RiskDenied,
                false,
                "risk_rejected max_notional account_halted spread_guard dms_timeout",
            ),
            (
                StrategyError,
                false,
                "strategy_control_unavailable bundle_invalid sandbox_violation ERR_BUILD no_matching_tests",
            ),
            (
                ExecutionIncomplete,
                false,
                "execution_incomplete close_deadline_exceeded client_disconnected twap_unknown nuke_unverified",
            ),
            (Canceled, true, "canceled"),
            (InternalError, false, "future_error"),
        ] {
            for code in codes.split_whitespace() {
                let mut source = CommandError::new(code, "failure");
                source.offset = Some(7);
                let error = CliError::from(source);
                assert_eq!(error.code, code);
                assert_eq!(error.details, Some(json!({"offset":7})));
                assert_eq!(
                    (error.category, error.retryable),
                    (category, retryable),
                    "{code}"
                );
            }
        }
    }

    #[test]
    fn aliases_use_canonical_names() {
        for (input, name) in [
            ("query balances", "query.balance"),
            ("query recovery", "query.status"),
            ("cancel twap 7", "twap.cancel"),
            ("buy 1", "market"),
            ("strat logs x --after-seq 7", "strat.logs"),
        ] {
            assert_eq!(Command::parse_repl(input).unwrap().canonical_name(), name);
        }
    }
}
