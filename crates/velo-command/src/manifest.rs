// SPDX-License-Identifier: MIT OR Apache-2.0
//! File entry point shared by the optimizer and historical backtests.
use crate::binding::BindingSpec;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingMode {
    #[default]
    Required,
    Disabled,
}

impl std::str::FromStr for FundingMode {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, String> {
        match value {
            "required" => Ok(Self::Required),
            "disabled" => Ok(Self::Disabled),
            _ => Err("funding must be required or disabled".into()),
        }
    }
}

/// How to resolve each requested price and interval at the start of a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum BarSource {
    /// Prefer a matching external bar, otherwise aggregate matching ticks.
    #[default]
    Auto,
    /// Require an existing bar stream.
    External,
    /// Aggregate ticks even when a matching bar stream is available.
    Internal,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunFile {
    #[serde(default)]
    pub funding: FundingMode,
    pub version: u32,
    pub data_dir: PathBuf,
    /// Raw catalog streams to read, or all available streams when omitted.
    #[serde(default)]
    pub market_data: Vec<String>,
    /// Requested strategy bars, e.g. 1m, 5m:mid or 15m:last.
    #[serde(default)]
    pub bars: Vec<String>,
    #[serde(default)]
    pub bar_source: BarSource,
    pub strategy: PathBuf,
    pub symbols: Option<Vec<String>>,
    pub bind: Option<String>,
    pub from: Option<u64>,
    pub to: Option<u64>,
    #[serde(default)]
    pub warmup_ms: u64,
    #[serde(default)]
    pub latency_ms: u64,
    #[serde(default)]
    pub queue_position: bool,
    #[serde(default)]
    pub seed: u64,
    pub balance: Option<Decimal>,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub indicators: Option<PathBuf>,
    #[serde(default)]
    pub params: Vec<String>,
}

impl RunFile {
    pub fn load(path: &Path) -> Result<Self, String> {
        let mut file: Self =
            serde_json::from_reader(std::fs::File::open(path).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;
        if file.version != 1
            || [
                file.balance,
                file.max_order_notional,
                file.max_market_exposure,
            ]
            .into_iter()
            .flatten()
            .any(|v| v <= Decimal::ZERO)
        {
            return Err("expected run manifest v1 with positive balance and limits".into());
        }
        let base = path.parent().ok_or("manifest path")?;
        file.data_dir = base.join(file.data_dir);
        file.strategy = base.join(file.strategy);
        if file.indicators.is_some() {
            return Err(
                "move custom indicators into the strategy project indicators/ directory".into(),
            );
        }
        file.specs()?;
        let mut keys = BTreeSet::new();
        for entry in &file.params {
            let (key, _) = entry.split_once('=').ok_or("expected KEY=VALUE")?;
            if key.is_empty() || !keys.insert(key) {
                return Err("invalid or duplicate parameter".into());
            }
        }
        Ok(file)
    }

    pub fn specs(&self) -> Result<Vec<BindingSpec>, String> {
        match (&self.symbols, &self.bind) {
            (Some(symbols), None)
                if !symbols.is_empty()
                    && symbols.iter().all(|s| !s.is_empty() && !s.contains(',')) =>
            {
                Ok(symbols.iter().cloned().map(BindingSpec::Single).collect())
            }
            (None, Some(bind)) => Ok(vec![BindingSpec::parse(bind)?]),
            _ => Err("specify exactly one of --symbols or --bind".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v1_manifest_keeps_raw_inputs_and_requested_bars_separate() {
        let mut file = serde_json::json!({
            "version": 1, "data_dir": ".", "strategy": "alpha", "symbols": ["BTC"]
        });
        let defaults: RunFile = serde_json::from_value(file.clone()).unwrap();
        assert!(defaults.market_data.is_empty() && defaults.bars.is_empty());
        assert_eq!(defaults.bar_source, BarSource::Auto);

        file["market_data"] = serde_json::json!(["trades", "quotes"]);
        file["bars"] = serde_json::json!(["1m", "5m:mid"]);
        file["bar_source"] = serde_json::json!("internal");
        let run: RunFile = serde_json::from_value(file.clone()).unwrap();
        assert_eq!(run.market_data, ["trades", "quotes"]);
        assert_eq!(run.bars, ["1m", "5m:mid"]);
        assert_eq!(run.bar_source, BarSource::Internal);
        file["bar_source"] = serde_json::json!("unknown");
        assert!(serde_json::from_value::<RunFile>(file).is_err());
    }
}
