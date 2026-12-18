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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_daily_loss: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_consecutive_rejections: Option<u32>,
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
        Self::write_atomic(&self.path, cfg)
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
        Self::write_atomic(&self.checkpoint_path(), state)
    }

    fn write_atomic(path: &Path, cfg: &impl Serialize) -> Result<()> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        ensure_private_dir(parent)
            .with_context(|| format!("failed to create config directory {}", parent.display()))?;

        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("risk.json");
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
        let bytes = serde_json::to_vec_pretty(cfg).context("failed to serialize risk config")?;

        let result = (|| -> Result<()> {
            let mut file = File::create(&tmp_path).with_context(|| {
                format!(
                    "failed to create temporary risk config {}",
                    tmp_path.display()
                )
            })?;
            file.write_all(&bytes)
                .and_then(|()| file.sync_all())
                .with_context(|| format!("failed to write {}", tmp_path.display()))?;
            drop(file);
            fs::rename(&tmp_path, path)
                .with_context(|| format!("failed to atomically replace {}", path.display()))?;
            #[cfg(unix)]
            File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
