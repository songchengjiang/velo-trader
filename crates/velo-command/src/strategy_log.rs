// SPDX-License-Identifier: MIT OR Apache-2.0
//! Shared wire format for the strategy log, including the offline JSONL reader.
use crate::strategy::StrategyState;
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(
    Clone, Copy, Default, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ValueEnum,
)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Debug,
    #[default]
    Info,
    Warn,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum LogSource {
    All,
    Strategy,
    Runtime,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogLine {
    pub level: LogLevel,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hook: Option<String>,
    pub msg: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StrategyLogEntry {
    pub v: u8,
    pub seq: u64,
    pub ts_ms: u64,
    pub run_id: String,
    pub strategy: String,
    pub source: LogSource,
    #[serde(flatten)]
    pub line: LogLine,
}
impl StrategyLogEntry {
    /// Account for escaping, UTF-8 and the complete host envelope.
    pub fn bound(&mut self) {
        self.line.msg.retain(|c| !c.is_control());
        if let Some((end, _)) = self.line.msg.char_indices().nth(512) {
            self.line.msg.truncate(end);
        }
        loop {
            let len = serde_json::to_vec(self).expect("log is JSON").len();
            if len <= 1024 {
                break;
            }
            if self.line.fields.pop_last().is_none() {
                let s = &mut self.line.msg;
                if s.is_empty() {
                    break;
                }
                s.truncate(s.floor_char_boundary(s.len().saturating_sub(len - 1024)));
            }
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StrategyLogPage {
    pub entries: Vec<StrategyLogEntry>,
    pub next_seq: u64,
    pub dropped_total: u64,
    pub has_more: bool,
    pub run_state: Option<StrategyState>,
    pub log_path: Option<String>,
    /// Pin follow to the resolved instance even when the filter matched nothing.
    #[serde(default)]
    pub run_id: Option<String>,
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn since(s: &str) -> Result<u64, String> {
    if let Ok(ms) = s.parse::<u64>() {
        return Ok(ms);
    }
    for (suffix, multiplier) in [
        ("ms", 1),
        ("s", 1000),
        ("m", 60_000),
        ("h", 3_600_000),
        ("d", 86_400_000),
    ] {
        if let Some(offset) = s
            .strip_suffix(suffix)
            .and_then(|n| n.parse::<u64>().ok())
            .and_then(|n| n.checked_mul(multiplier))
        {
            return Ok(now_ms().saturating_sub(offset));
        }
    }
    Err("expected ts_ms or duration such as 30s, 5m, 1h, 2d".into())
}
