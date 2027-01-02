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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum DecisionLogMode {
    #[default]
    Off,
    Actions,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDecisionSummary {
    pub frame_index: u64,
    pub frame_ts_ms: u64,
    pub bbo: BTreeMap<String, [String; 2]>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mark: BTreeMap<String, String>,
    pub action_count: u64,
    pub actions_sha256: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub denials: Vec<String>,
}

pub fn verify_step_decision_parity(
    cloud: &[StrategyLogEntry],
    local: &[StrategyLogEntry],
) -> Result<(), String> {
    fn summaries(entries: &[StrategyLogEntry]) -> Result<Vec<StepDecisionSummary>, String> {
        entries
            .iter()
            .filter(|e| {
                e.source == LogSource::Runtime
                    && e.line.fields.get("event").and_then(Value::as_str) == Some("step_decision")
            })
            .map(|e| {
                let summary: StepDecisionSummary =
                    serde_json::from_value(serde_json::json!(&e.line.fields))
                        .map_err(|err| format!("Invalid step_decision seq {}: {err}", e.seq))?;
                if summary.actions_sha256.len() != 64
                    || !summary
                        .actions_sha256
                        .bytes()
                        .all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
                {
                    return Err(format!(
                        "Invalid actions_sha256 at frame_index {}",
                        summary.frame_index
                    ));
                }
                Ok(summary)
            })
            .collect()
    }
    let cloud = summaries(cloud)?;
    let local = summaries(local)?;
    if cloud.is_empty() && local.is_empty() {
        return Err("No step_decision entries".into());
    }
    for i in 0..cloud.len().max(local.len()) {
        if cloud.get(i) != local.get(i) {
            return Err(format!(
                "step_decision mismatch at {i}: cloud {:?}, local {:?}",
                cloud.get(i),
                local.get(i)
            ));
        }
    }
    Ok(())
}

#[test]
fn parity_requires_real_runtime_frames_and_reports_both_hashes() {
    let row=StrategyLogEntry{v:1,seq:1,ts_ms:0,run_id:"x".into(),strategy:"demo".into(),source:LogSource::Runtime,
        line:LogLine{level:LogLevel::Info,hook:None,msg:"step_decision".into(),fields:serde_json::from_value(serde_json::json!({
            "event":"step_decision","frame_index":2,"frame_ts_ms":23,"bbo":{},"action_count":1,"actions_sha256":"a".repeat(64)
        })).unwrap()}};
    let mut other = row.clone();
    let entries = std::slice::from_ref(&row);
    assert!(verify_step_decision_parity(entries, entries).is_ok());
    assert!(verify_step_decision_parity(&[], &[]).is_err());
    other.source = LogSource::Strategy;
    assert!(verify_step_decision_parity(entries, &[other.clone()]).is_err());
    other.source = LogSource::Runtime;
    other
        .line
        .fields
        .insert("actions_sha256".into(), "b".repeat(64).into());
    let err = verify_step_decision_parity(entries, &[other]).unwrap_err();
    for field in [
        "frame_index",
        "frame_ts_ms",
        &"a".repeat(64),
        &"b".repeat(64),
    ] {
        assert!(err.contains(field))
    }
}
