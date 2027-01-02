// SPDX-License-Identifier: LGPL-3.0-or-later
//! Optional per-frame diagnostics. Keep run-local IDs in the execution path.
use super::{StrategyExecutionEvent, StrategyTrade, StrategyTradeAction};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use velo_command::strategy_log::{DecisionLogMode, LogLevel, LogLine, StepDecisionSummary};

pub type DecisionSink = Arc<dyn Fn(LogLine) + Send + Sync>;

pub fn compute_actions_sha256(actions: &[StrategyTradeAction]) -> String {
    let canonical: Vec<_> = actions
        .iter()
        .map(StrategyTradeAction::canonicalized)
        .collect();
    velo_command::strategy_bundle::sha256(
        &serde_json::to_vec(&canonical).expect("serializable strategy actions"),
    )
}

use std::{
    fs::File,
    io::{self, Write},
    path::PathBuf,
};

#[must_use]
pub fn canonicalize_auto_cloid(id: &str) -> String {
    if let Some((tag, seq)) = id.strip_prefix('S').and_then(|s| s.split_once('-'))
        && !tag.is_empty()
        && tag.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !seq.is_empty()
        && seq.bytes().all(|b| b.is_ascii_digit())
    {
        return format!("S#-{seq}");
    }
    id.to_owned()
}

impl StrategyTradeAction {
    #[must_use]
    pub fn canonicalized(&self) -> Self {
        let mut trade = self.trade.clone();
        let normalize = |id: &mut String| *id = canonicalize_auto_cloid(id);
        match &mut trade {
            StrategyTrade::Market {
                client_order_id, ..
            }
            | StrategyTrade::Limit {
                client_order_id, ..
            }
            | StrategyTrade::Stop {
                client_order_id, ..
            }
            | StrategyTrade::Take {
                client_order_id, ..
            }
            | StrategyTrade::Close {
                client_order_id, ..
            }
            | StrategyTrade::Batch {
                client_order_id, ..
            } => {
                if let Some(id) = client_order_id {
                    normalize(id);
                }
            }
            StrategyTrade::Amend { order_id, .. } | StrategyTrade::Cancel { order_id, .. } => {
                normalize(order_id)
            }
            StrategyTrade::BatchCancel { order_ids, .. } => {
                order_ids.iter_mut().for_each(normalize)
            }
            StrategyTrade::BatchModify { modifies, .. } => {
                for leg in modifies {
                    normalize(&mut leg.order_id);
                }
            }
            StrategyTrade::CancelAll { .. } | StrategyTrade::CancelAllOwned {} => {}
        }
        Self {
            cloid: canonicalize_auto_cloid(&self.cloid),
            trade,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDenialRecord {
    pub cloid: String,
    pub instrument_id: String,
    pub code: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDecisionRecord {
    pub frame_index: u64,
    pub ts_event_ms: u64,
    pub actions: Vec<StrategyTradeAction>,
    #[serde(default)]
    pub bbo: BTreeMap<String, [String; 2]>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mark: BTreeMap<String, String>,
    #[serde(default)]
    pub actions_sha256: String,
    pub risk_denials: Vec<StepDenialRecord>,
}

pub struct DecisionTrace {
    file: Option<File>,
    sink: Option<DecisionSink>,
    mode: DecisionLogMode,
    sample: u64,
    next: u64,
    frame: Option<StepDecisionRecord>,
}

impl DecisionTrace {
    pub fn from_env() -> io::Result<Option<Self>> {
        Self::configured(DecisionLogMode::Off, 1, None)
    }

    pub fn configured(
        mode: DecisionLogMode,
        sample: u64,
        sink: Option<DecisionSink>,
    ) -> io::Result<Option<Self>> {
        let file = std::env::var_os("VELO_STEP_DECISION_TRACE")
            .filter(|p| !p.is_empty())
            .map(|path| velo_command::data_dir::open_private_append(&PathBuf::from(path)))
            .transpose()?;
        let sink = sink.filter(|_| mode != DecisionLogMode::Off);
        if file.is_none() && sink.is_none() {
            return Ok(None);
        }
        if sample == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Some(Self {
            file,
            sink,
            sample,
            mode,
            next: 0,
            frame: None,
        }))
    }

    /// Execution-only callbacks stay with their market frame until the next
    /// market input, an explicit drain barrier, or the end of the run.
    pub fn begin(&mut self, ts_event_ms: u64) -> io::Result<()> {
        self.finish()?;
        self.frame = Some(StepDecisionRecord {
            frame_index: self.next,
            ts_event_ms,
            actions: Vec::new(),
            bbo: Default::default(),
            mark: Default::default(),
            actions_sha256: String::new(),
            risk_denials: Vec::new(),
        });
        self.next += 1;
        Ok(())
    }

    pub fn quote(&mut self, q: &nautilus_model::data::QuoteTick) {
        if let Some(frame) = &mut self.frame
            && frame.bbo.len() < 4
        {
            frame.bbo.insert(
                q.instrument_id.to_string(),
                [
                    q.bid_price.as_decimal().normalize().to_string(),
                    q.ask_price.as_decimal().normalize().to_string(),
                ],
            );
        }
    }

    pub fn mark(&mut self, m: &super::MarkFundingEvent) {
        if let Some(frame) = &mut self.frame
            && m.mark_price.is_finite()
            && m.mark_price > 0.0
            && frame.mark.len() < 4
        {
            frame
                .mark
                .insert(m.instrument_id.to_string(), m.mark_price.to_string());
        }
    }

    pub fn actions(&mut self, actions: &[StrategyTradeAction]) {
        if let Some(frame) = &mut self.frame {
            frame
                .actions
                .extend(actions.iter().map(StrategyTradeAction::canonicalized));
        }
    }

    pub fn receipt(&mut self, event: &StrategyExecutionEvent) {
        if let StrategyExecutionEvent::OrderDenied(e) = event {
            self.denial(
                e.client_order_id.as_str(),
                e.instrument_id,
                e.reason.as_str().split(':').next().unwrap_or_default(),
            );
        }
    }

    pub fn denial(&mut self, id: &str, instrument: super::InstrumentId, code: &str) {
        if let Some(frame) = &mut self.frame {
            // Preserve the established SDK wire codes in callbacks.
            let code = match code {
                "cold_indicator" => "strategy_not_warmed",
                "risk_order_limit" => "risk_order_notional",
                "adverse_price_deviation" => "risk_adverse_price",
                code => code,
            };
            frame.risk_denials.push(StepDenialRecord {
                cloid: canonicalize_auto_cloid(id),
                instrument_id: instrument.to_string(),
                code: code.into(),
            });
        }
    }

    pub fn finish(&mut self) -> io::Result<()> {
        let Some(mut frame) = self.frame.take() else {
            return Ok(());
        };
        let emit = self.sink.as_ref().filter(|_| {
            frame.frame_index.is_multiple_of(self.sample)
                && (self.mode == DecisionLogMode::All
                    || !frame.actions.is_empty()
                    || !frame.risk_denials.is_empty())
        });
        if self.file.is_none() && emit.is_none() {
            return Ok(());
        }
        frame.actions_sha256 = compute_actions_sha256(&frame.actions);
        if let Some(file) = &mut self.file {
            let mut line = serde_json::to_vec(&frame)?;
            line.push(b'\n');
            file.write_all(&line)?;
        }
        if let Some(sink) = emit {
            let mut summary = StepDecisionSummary {
                frame_index: frame.frame_index,
                frame_ts_ms: frame.ts_event_ms,
                bbo: frame.bbo,
                mark: frame.mark,
                action_count: frame.actions.len() as u64,
                actions_sha256: frame.actions_sha256,
                denials: frame.risk_denials.into_iter().map(|d| d.code).collect(),
            };
            // Bound the structured summary before the host adds its envelope.
            loop {
                let mut fields: BTreeMap<String, serde_json::Value> =
                    serde_json::from_value(serde_json::to_value(&summary)?)?;
                fields.insert("event".into(), "step_decision".into());
                if serde_json::to_vec(&fields)?.len() < 512 {
                    sink(LogLine {
                        level: LogLevel::Info,
                        hook: None,
                        msg: "step_decision".into(),
                        fields,
                    });
                    break;
                }
                if summary.denials.len() > 1 {
                    summary.denials.pop();
                } else if !summary.bbo.is_empty() {
                    summary.bbo.pop_last();
                } else if !summary.mark.is_empty() {
                    summary.mark.pop_last();
                } else {
                    summary.denials.clear();
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sampling_and_runtime_events_do_not_require_a_trace_file() {
        let rows = Arc::new(std::sync::Mutex::new(Vec::new()));
        let output = rows.clone();
        let mut trace = DecisionTrace {
            file: None,
            next: 0,
            frame: None,
            mode: DecisionLogMode::Actions,
            sample: 2,
            sink: Some(Arc::new(move |line| output.lock().unwrap().push(line))),
        };
        for i in 0..4 {
            trace.begin(i).unwrap();
            if i > 0 {
                trace.denial(
                    "Srun-1",
                    super::super::InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    "cold_indicator",
                );
            }
        }
        trace.finish().unwrap();
        trace.finish().unwrap();
        let rows = rows.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fields["frame_index"], 2);
        assert_eq!(rows[0].fields["denials"][0], "strategy_not_warmed");
        assert_eq!(
            rows[0].fields["actions_sha256"],
            velo_command::strategy_bundle::sha256(b"[]")
        );
    }
    #[test]
    fn only_generated_order_references_change() {
        for id in ["", "S-1", "Sa-", "Sa-1x", "Sx-y-1", "hello-1", "S#-1"] {
            assert_eq!(canonicalize_auto_cloid(id), id);
        }
        let action = StrategyTradeAction {
            cloid: "Srun_1-3".into(),
            trade: StrategyTrade::BatchCancel {
                instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
                order_ids: vec!["Sbt0-1".into(), "custom".into()],
            },
        };
        let normalized = action.canonicalized();
        assert_eq!(normalized.cloid, "S#-3");
        assert_eq!(action.cloid, "Srun_1-3");
        assert_eq!(
            serde_json::to_value(normalized).unwrap()["trade"]["order_ids"],
            serde_json::json!(["S#-1", "custom"])
        );
    }
}
