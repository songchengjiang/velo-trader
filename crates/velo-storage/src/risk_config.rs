//! Atomic JSON persistence for account and per-strategy risk configuration.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use velo_command::{
    data_dir::{current_ipc_namespace, ensure_private_dir, velo_data_dir},
    ipc::namespace_hash,
    protocol::Environment,
};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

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
}

/// Persisted account-level and per-strategy risk configuration.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedRiskConfig {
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
    pub max_daily_loss: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_drawdown_pct: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_orders: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_submit_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cancel_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub day_start_equity: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub day_utc_index: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_equity: Option<Decimal>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub per_strategy: BTreeMap<String, StrategyRiskLimit>,
}

impl PersistedRiskConfig {
    /// Validates numeric limits fail-closed.
    pub fn validate(&self) -> Result<(), String> {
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
        if let Some(rate) = &self.max_order_submit_rate {
            velo_command::protocol::validate_order_rate_limit(rate)
                .map_err(|e| format!("invalid max_order_submit_rate: {e}"))?;
        }
        if let Some(rate) = &self.max_cancel_rate {
            velo_command::protocol::validate_order_rate_limit(rate)
                .map_err(|e| format!("invalid max_cancel_rate: {e}"))?;
        }
        for (sid, limit) in &self.per_strategy {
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

/// Atomic file-backed store for [`PersistedRiskConfig`].
#[derive(Clone, Debug)]
pub struct RiskConfigStore {
    path: PathBuf,
}

impl RiskConfigStore {
    /// Creates a store targeting an explicit JSON file path.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Resolves `<velo_data_dir>/config/risk-<env>[.<ns_hash>].json`.
    pub fn for_environment(environment: Environment) -> Result<Self> {
        let data_dir = velo_data_dir().context("failed to resolve Velo data directory")?;
        let ns = current_ipc_namespace().context("invalid VELO_IPC_NAMESPACE")?;
        Ok(Self::new(Self::path_in(
            &data_dir,
            environment,
            ns.as_deref(),
        )?))
    }

    /// Computes the deterministic config file path under `data_dir`.
    pub fn path_in(
        data_dir: &Path,
        environment: Environment,
        namespace: Option<&str>,
    ) -> Result<PathBuf> {
        let suffix = namespace
            .filter(|ns| !ns.is_empty())
            .map(|ns| namespace_hash(ns).map(|h| format!(".{h}")))
            .transpose()
            .context("invalid VELO_IPC_NAMESPACE")?
            .unwrap_or_default();
        Ok(data_dir
            .join("config")
            .join(format!("risk-{environment}{suffix}.json")))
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
        let parent = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        ensure_private_dir(parent)
            .with_context(|| format!("failed to create config directory {}", parent.display()))?;

        let file_name = self
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("risk.json");
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
        let bytes = serde_json::to_vec_pretty(cfg).context("failed to serialize risk config")?;

        {
            let mut file = File::create(&tmp_path).with_context(|| {
                format!(
                    "failed to create temporary risk config {}",
                    tmp_path.display()
                )
            })?;
            file.write_all(&bytes)
                .and_then(|()| file.sync_all())
                .with_context(|| format!("failed to write {}", tmp_path.display()))?;
        }

        if let Err(err) = fs::rename(&tmp_path, &self.path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(err).with_context(|| {
                format!(
                    "failed to atomically replace risk config {}",
                    self.path.display()
                )
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_file_loads_default_and_atomic_save_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let store = RiskConfigStore::new(dir.path().join("config").join("risk-testnet.json"));
        assert_eq!(store.load().unwrap(), PersistedRiskConfig::default());

        let mut cfg = PersistedRiskConfig {
            paused: true,
            max_order_notional: Some(Decimal::from(5_000)),
            max_daily_loss: Some(Decimal::from(1_000)),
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
    }
}
