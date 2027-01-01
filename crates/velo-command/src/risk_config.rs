// SPDX-License-Identifier: MIT OR Apache-2.0
//! Shared account and per-strategy risk limits and validation.
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Per-strategy risk limit overrides persisted alongside account limits.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyRiskLimit {
    #[serde(default)]
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_notional: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_market_exposure: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_orders: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_daily_loss: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_consecutive_rejections: Option<u32>,
}

pub const PERSISTED_RISK_SCHEMA_VERSION: u32 = 1;

fn default_risk_schema_version() -> u32 {
    PERSISTED_RISK_SCHEMA_VERSION
}

/// Persisted account-level and per-strategy risk configuration.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedRiskConfig {
    #[serde(default = "default_risk_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub paused: bool,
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
    pub min_liquidation_buffer_bps: Option<u32>,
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub per_strategy: BTreeMap<String, StrategyRiskLimit>,
}

impl Default for PersistedRiskConfig {
    fn default() -> Self {
        Self {
            schema_version: PERSISTED_RISK_SCHEMA_VERSION,
            paused: false,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            min_liquidation_buffer_bps: None,
            max_daily_loss: None,
            max_drawdown_pct: None,
            max_open_orders: None,
            max_order_submit_rate: None,
            max_cancel_rate: None,
            per_strategy: BTreeMap::new(),
        }
    }
}

impl PersistedRiskConfig {
    /// Validates numeric limits fail-closed.
    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != PERSISTED_RISK_SCHEMA_VERSION {
            return Err(format!(
                "unsupported risk config schema_version {}",
                self.schema_version
            ));
        }
        for (name, val) in [
            ("max_order_notional", self.max_order_notional),
            ("max_market_exposure", self.max_market_exposure),
            ("max_account_exposure", self.max_account_exposure),
            ("max_daily_loss", self.max_daily_loss),
        ] {
            if let Some(v) = val
                && v <= Decimal::ZERO
            {
                return Err(format!("invalid {name} ({v}): must be strictly positive"));
            }
        }
        if let Some(pct) = self.max_drawdown_pct
            && (pct <= Decimal::ZERO || pct > Decimal::from(100))
        {
            return Err(format!(
                "invalid max_drawdown_pct ({pct}): must be within (0, 100]"
            ));
        }
        if let Some(bps) = self.max_adverse_price_bps
            && !(1..=crate::protocol::MAX_ADVERSE_PRICE_BPS_LIMIT).contains(&bps)
        {
            return Err(format!(
                "invalid max_adverse_price_bps ({bps}): must be in 1..={}",
                crate::protocol::MAX_ADVERSE_PRICE_BPS_LIMIT
            ));
        }
        if let Some(bps) = self.max_spread_bps
            && !(1..=crate::protocol::MAX_SPREAD_BPS_LIMIT).contains(&bps)
        {
            return Err(format!(
                "invalid max_spread_bps ({bps}): must be in 1..={}",
                crate::protocol::MAX_SPREAD_BPS_LIMIT
            ));
        }
        if self.max_open_orders == Some(0) {
            return Err("invalid max_open_orders (0): must be greater than zero".to_owned());
        }
        if let Some(bps) = self.min_liquidation_buffer_bps
            && !(1..=10_000).contains(&bps)
        {
            return Err(format!(
                "invalid min_liquidation_buffer_bps ({bps}): must be in 1..=10000"
            ));
        }
        if let Some(rate) = &self.max_order_submit_rate {
            crate::protocol::validate_order_rate_limit(rate)
                .map_err(|e| format!("invalid max_order_submit_rate: {e}"))?;
        }
        if let Some(rate) = &self.max_cancel_rate {
            crate::protocol::validate_order_rate_limit(rate)
                .map_err(|e| format!("invalid max_cancel_rate: {e}"))?;
        }
        for (sid, limit) in &self.per_strategy {
            if limit.max_consecutive_rejections == Some(0) {
                return Err(format!(
                    "invalid per_strategy[{sid}].max_consecutive_rejections: must be greater than zero"
                ));
            }
            if limit.max_daily_loss.is_some_and(|v| v <= Decimal::ZERO) {
                return Err(format!(
                    "invalid per_strategy[{sid}].max_daily_loss: must be strictly positive"
                ));
            }
            if limit.max_open_orders == Some(0) {
                return Err(format!(
                    "invalid per_strategy[{sid}].max_open_orders (0): must be greater than zero"
                ));
            }
            if let Some(v) = limit.max_order_notional
                && v <= Decimal::ZERO
            {
                return Err(format!(
                    "invalid per_strategy[{sid}].max_order_notional ({v}): must be strictly positive"
                ));
            }
            if let Some(v) = limit.max_market_exposure
                && v <= Decimal::ZERO
            {
                return Err(format!(
                    "invalid per_strategy[{sid}].max_market_exposure ({v}): must be strictly positive"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct StrategyRiskState {
    pub daily_pnl: Decimal,
    pub day_utc_index: Option<u64>,
    pub consecutive_rejections: u32,
    pub breach: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_risk_schema_and_thresholds() {
        let mut cfg = PersistedRiskConfig::default();
        assert!(cfg.validate().is_ok());
        cfg.schema_version += 1;
        assert!(cfg.validate().is_err());
        cfg.schema_version = PERSISTED_RISK_SCHEMA_VERSION;
        cfg.max_drawdown_pct = Some(Decimal::from(101));
        assert!(cfg.validate().is_err());
        cfg.max_drawdown_pct = Some(Decimal::from(100));
        cfg.min_liquidation_buffer_bps = Some(0);
        assert!(cfg.validate().is_err());
        cfg.min_liquidation_buffer_bps = Some(10_000);
        assert!(cfg.validate().is_ok());
        cfg.per_strategy
            .entry("S-1".into())
            .or_default()
            .max_open_orders = Some(0);
        assert!(cfg.validate().is_err());
    }
}
