//! Atomic JSON persistence for account and per-strategy risk configuration.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use velo_command::{ipc::namespace_hash, protocol::Environment};

use crate::config_file::{config_path, write_atomic};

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
            && !(1..=velo_command::protocol::MAX_ADVERSE_PRICE_BPS_LIMIT).contains(&bps)
        {
            return Err(format!(
                "invalid max_adverse_price_bps ({bps}): must be in 1..={}",
                velo_command::protocol::MAX_ADVERSE_PRICE_BPS_LIMIT
            ));
        }
        if let Some(bps) = self.max_spread_bps
            && !(1..=velo_command::protocol::MAX_SPREAD_BPS_LIMIT).contains(&bps)
        {
            return Err(format!(
                "invalid max_spread_bps ({bps}): must be in 1..={}",
                velo_command::protocol::MAX_SPREAD_BPS_LIMIT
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
            velo_command::protocol::validate_order_rate_limit(rate)
                .map_err(|e| format!("invalid max_order_submit_rate: {e}"))?;
        }
        if let Some(rate) = &self.max_cancel_rate {
            velo_command::protocol::validate_order_rate_limit(rate)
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

/// The three watermarks must be restored together. The current equity is
/// intentionally absent and must come from a fresh account snapshot.
#[derive(Debug, Serialize, Deserialize)]
pub struct RiskWatermarks {
    pub day_utc_index: u64,
    pub day_start_equity: Decimal,
    pub peak_equity: Decimal,
    pub account_sample_ms: u64,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct StrategyRiskState {
    pub daily_pnl: Decimal,
    pub day_utc_index: Option<u64>,
    pub consecutive_rejections: u32,
    pub breach: Option<String>,
}

/// Separate from the operator configuration so an asynchronous checkpoint
/// can never overwrite a simultaneous limit update.
#[derive(Debug, Serialize, Deserialize)]
pub struct RiskCheckpoint {
    pub version: u32,
    pub clean_shutdown: bool,
    pub watermarks: Option<RiskWatermarks>,
    pub breach: Option<String>,
    pub per_strategy: BTreeMap<String, StrategyRiskState>,
}

impl RiskCheckpoint {
    pub const VERSION: u32 = 1;

    fn validate(&self) -> Result<()> {
        anyhow::ensure!(
            self.version == Self::VERSION,
            "unsupported risk checkpoint version {}",
            self.version
        );
        if let Some(w) = &self.watermarks {
            anyhow::ensure!(
                w.peak_equity >= w.day_start_equity,
                "invalid risk checkpoint peak"
            );
            anyhow::ensure!(
                w.account_sample_ms / 86_400_000 <= w.day_utc_index,
                "invalid risk checkpoint account timestamp"
            );
        }
        for (sid, state) in &self.per_strategy {
            anyhow::ensure!(
                state.daily_pnl.is_zero() || state.day_utc_index.is_some(),
                "missing strategy PnL date for {sid}"
            );
        }
        Ok(())
    }
}

/// Atomic file-backed store for [`PersistedRiskConfig`].
#[derive(Clone, Debug)]
pub struct RiskConfigStore {
    path: PathBuf,
    account_scope: Option<String>,
}

impl RiskConfigStore {
    /// Creates a store targeting an explicit JSON file path.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            account_scope: None,
        }
    }

    /// Keep operator-configured limits shared by the environment as before,
    /// but never transfer a wallet's equity history to a different wallet.
    pub fn scope_checkpoint(&mut self, account: &str) -> Result<()> {
        self.account_scope = Some(namespace_hash(&account.trim().to_ascii_lowercase())?);
        Ok(())
    }

    /// Resolves `<velo_data_dir>/config/risk-<env>[.<ns_hash>].json`.
    pub fn for_environment(environment: Environment) -> Result<Self> {
        Ok(Self::new(config_path("risk", environment)?))
    }

    /// Computes the deterministic config file path under `data_dir`.
    pub fn path_in(
        data_dir: &Path,
        environment: Environment,
        namespace: Option<&str>,
    ) -> Result<PathBuf> {
        crate::config_file::config_path_in(data_dir, "risk", environment, namespace)
    }

    /// Returns the backing config file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Loads persisted risk configuration, returning [`PersistedRiskConfig::default`] when the file
    /// does not exist yet.
    pub fn load(&self) -> Result<PersistedRiskConfig> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Ok(PersistedRiskConfig::default());
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to read risk config {}", self.path.display())
                });
            }
        };
        let cfg: PersistedRiskConfig = serde_json::from_slice(&bytes)
            .with_context(|| format!("failed to parse risk config {}", self.path.display()))?;
        cfg.validate().map_err(anyhow::Error::msg)?;
        Ok(cfg)
    }

    /// Atomically persists `cfg` via `.tmp.<pid>.<seq>` + `sync_all()` + `rename()`.
    pub fn save(&self, cfg: &PersistedRiskConfig) -> Result<()> {
        cfg.validate().map_err(anyhow::Error::msg)?;
        write_atomic(&self.path, cfg)
    }

    #[must_use]
    pub fn checkpoint_path(&self) -> PathBuf {
        match &self.account_scope {
            Some(id) => self.path.with_extension(format!("{id}.state.json")),
            None => self.path.with_extension("state.json"),
        }
    }

    pub fn load_checkpoint(&self) -> Result<Option<RiskCheckpoint>> {
        let path = self.checkpoint_path();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(err).with_context(|| format!("failed to read {}", path.display()));
            }
        };
        let state: RiskCheckpoint = serde_json::from_slice(&bytes)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        state.validate()?;
        Ok(Some(state))
    }

    pub fn save_checkpoint(&self, state: &RiskCheckpoint) -> Result<()> {
        state.validate()?;
        write_atomic(&self.checkpoint_path(), state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risk_schema_migrates_legacy_and_rejects_unknown_versions() {
        let dir = tempfile::tempdir().unwrap();
        let store = RiskConfigStore::new(dir.path().join("risk.json"));
        assert_eq!(store.load().unwrap().schema_version, 1);
        fs::write(store.path(), br#"{"paused":true}"#).unwrap();
        let mut config = store.load().unwrap();
        assert!(config.paused);
        assert_eq!(config.schema_version, 1);
        store.save(&config).unwrap();
        let saved: serde_json::Value =
            serde_json::from_slice(&fs::read(store.path()).unwrap()).unwrap();
        assert_eq!(saved["schema_version"], 1);
        for version in [0, 2] {
            config.schema_version = version;
            let bytes = serde_json::to_vec(&config).unwrap();
            fs::write(store.path(), &bytes).unwrap();
            assert!(store.load().is_err());
            assert!(store.save(&config).is_err());
            assert_eq!(fs::read(store.path()).unwrap(), bytes);
        }
    }

    #[test]
    fn checkpoints_are_wallet_specific_and_case_insensitive() {
        let mut store = RiskConfigStore::new("risk-testnet.json");
        store.scope_checkpoint("0xABC").unwrap();
        let first = store.checkpoint_path();
        store.scope_checkpoint("0xabc").unwrap();
        assert_eq!(first, store.checkpoint_path());
        store.scope_checkpoint("0xdef").unwrap();
        assert_ne!(first, store.checkpoint_path());
        assert_eq!(store.path(), Path::new("risk-testnet.json"));
    }

    #[test]
    fn missing_file_loads_default_and_atomic_save_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let store = RiskConfigStore::new(dir.path().join("config").join("risk-testnet.json"));
        assert_eq!(store.load().unwrap(), PersistedRiskConfig::default());

        let mut cfg = PersistedRiskConfig {
            paused: true,
            max_order_notional: Some(Decimal::from(5_000)),
            max_daily_loss: Some(Decimal::from(1_000)),
            min_liquidation_buffer_bps: Some(500),
            max_drawdown_pct: Some(Decimal::from(10)),
            max_open_orders: Some(50),
            ..PersistedRiskConfig::default()
        };
        cfg.per_strategy.insert(
            "mm-btc".to_owned(),
            StrategyRiskLimit {
                paused: false,
                max_order_notional: Some(Decimal::from(500)),
                max_market_exposure: Some(Decimal::from(2_000)),
                max_open_orders: Some(20),
                max_daily_loss: Some(Decimal::from(80)),
                max_consecutive_rejections: Some(3),
            },
        );
        store.save(&cfg).unwrap();
        assert_eq!(store.load().unwrap(), cfg);

        // Overwrite atomically and verify no leftover temp files.
        cfg.paused = false;
        cfg.max_open_orders = Some(100);
        store.save(&cfg).unwrap();
        assert_eq!(store.load().unwrap(), cfg);

        let entries: Vec<_> = fs::read_dir(store.path().parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["risk-testnet.json".to_owned()]);
    }

    #[test]
    fn rejects_invalid_limits_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let store = RiskConfigStore::new(dir.path().join("risk.json"));
        let bad = PersistedRiskConfig {
            max_drawdown_pct: Some(Decimal::from(120)),
            ..PersistedRiskConfig::default()
        };
        assert!(store.save(&bad).is_err());
        for invalid in [0, 10_001] {
            assert!(
                store
                    .save(&PersistedRiskConfig {
                        min_liquidation_buffer_bps: Some(invalid),
                        ..Default::default()
                    })
                    .is_err()
            );
        }
        for limit in [
            StrategyRiskLimit {
                max_consecutive_rejections: Some(0),
                ..Default::default()
            },
            StrategyRiskLimit {
                max_daily_loss: Some(Decimal::ZERO),
                ..Default::default()
            },
        ] {
            assert!(
                store
                    .save(&PersistedRiskConfig {
                        per_strategy: BTreeMap::from([("STRAT-1".into(), limit)]),
                        ..Default::default()
                    })
                    .is_err()
            );
        }
    }
}
