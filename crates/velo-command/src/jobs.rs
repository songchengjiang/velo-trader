// SPDX-License-Identifier: MIT OR Apache-2.0
//! Dedicated single-job IPC session, negotiated using DaemonInfo over IPC v8.
use serde::{Deserialize, Serialize};
pub const CAPABILITY: &str = "backtest_jobs_v1";
pub const CAPABILITY_V2: &str = "backtest_jobs_v2";
pub const CHUNK_BYTES: usize = 64 * 1024;
pub const HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(2);
pub const FRAME_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(8);
pub const DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobRequest {
    pub server_instance_id: String,
    pub session_id: String,
    pub request_id: u64,
    pub args: Vec<String>,
    #[serde(default)]
    pub bundles: Vec<crate::strategy_bundle::BundleRef>,
    pub cwd: std::path::PathBuf,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "control", rename_all = "snake_case")]
pub enum JobControl {
    Heartbeat,
    Cancel { job_id: u64 },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamKind {
    Report,
    Trades,
    /// Optional JSONL stream, sent only for an explicit --export-logs.
    Logs,
    Equity,
    Positions,
    AnalyticsJson,
    HtmlReport,
}

pub const REPORT_FILES: [(StreamKind, &str, &str); 5] = [
    (StreamKind::Trades, "--export-trades", "trades.csv"),
    (StreamKind::Equity, "--export-equity", "equity.csv"),
    (StreamKind::Positions, "--export-positions", "positions.csv"),
    (StreamKind::AnalyticsJson, "--export-json", "summary.json"),
    (StreamKind::HtmlReport, "--export-html", "report.html"),
];
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum JobEvent {
    BacktestAccepted {
        job_id: u64,
    },
    Heartbeat,
    CancelAck {
        job_id: u64,
    },
    Chunk {
        job_id: u64,
        kind: StreamKind,
        seq: u64,
        data: Vec<u8>,
    },
    End {
        job_id: u64,
        kind: StreamKind,
        seq: u64,
        total_bytes: u64,
        sha256: String,
    },
    BacktestCanceled {
        job_id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        partial: Option<serde_json::Value>,
    },
    Finished {
        job_id: u64,
        code: u8,
        error: Option<String>,
    },
}
