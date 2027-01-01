// SPDX-License-Identifier: LGPL-3.0-or-later
//! Optional per-frame diagnostics. Keep run-local IDs in the execution path.
use super::{StrategyExecutionEvent, StrategyTrade, StrategyTradeAction};
use serde::{Deserialize, Serialize};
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
    pub risk_denials: Vec<StepDenialRecord>,
}

pub struct DecisionTrace {
    file: File,
    next: u64,
    frame: Option<StepDecisionRecord>,
}

impl DecisionTrace {
    pub fn from_env() -> io::Result<Option<Self>> {
        let Some(path) = std::env::var_os("VELO_STEP_DECISION_TRACE").filter(|p| !p.is_empty())
        else {
            return Ok(None);
        };
        let file = velo_command::data_dir::open_private_append(&PathBuf::from(path))?;
        Ok(Some(Self {
            file,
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
            risk_denials: Vec::new(),
        });
        self.next += 1;
        Ok(())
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
        if let Some(frame) = self.frame.take() {
            let mut line = serde_json::to_vec(&frame)?;
            line.push(b'\n');
            self.file.write_all(&line)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
