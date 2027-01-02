// SPDX-License-Identifier: MIT OR Apache-2.0
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditLogEntry {
    pub seq: u64,
    pub ts_ms: u64,
    pub event: String,
    #[serde(flatten)]
    pub fields: Map<String, Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditLogPage {
    pub entries: Vec<AuditLogEntry>,
    pub next_seq: u64,
    pub has_more: bool,
    pub truncated: bool,
    pub dropped_total: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub malformed_lines: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}
