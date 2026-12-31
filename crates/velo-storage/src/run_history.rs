//! Diagnostic records only. A new supervisor always starts with an empty run registry.
use crate::config_file::{config_path, write_atomic};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fs, io,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};
use velo_command::{
    ipc::namespace_hash,
    manifest::BarSource,
    protocol::Environment,
    strategy::{StrategyState, StrategyStatus},
};

pub const MAX_FINISHED_RUNS: usize = 32;

pub const RUN_HISTORY_SCHEMA_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
struct HistoryFile<T> {
    schema_version: u32,
    runs: T,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum HistoryInput {
    Versioned(HistoryFile<VecDeque<RunRecord>>),
    Legacy(VecDeque<RunRecord>),
}

// Explicit allowlist. Never serialize StrategyStatus, which also carries user
// parameters, logs, schemas, and exception text.
#[derive(Clone, Serialize, Deserialize)]
struct RunRecord {
    run_id: String,
    strategy_id: String,
    name: String,
    source_sha256: String,
    instrument_id: Option<String>,
    bindings: BTreeMap<String, String>,
    candle_interval: Option<String>,
    bar_source: BarSource,
    param_version: u64,
    state: StrategyState,
    started_ms: u64,
    updated_ms: u64,
    interrupted: bool,
}

impl RunRecord {
    fn unfinished(&self) -> bool {
        !self.interrupted && !matches!(self.state, StrategyState::Stopped | StrategyState::Faulted)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// One writer per daemon. Old entries are never fed to the strategy supervisor.
#[derive(Clone)]
pub struct RunHistory {
    path: PathBuf,
    runs: VecDeque<RunRecord>,
}

impl RunHistory {
    pub fn for_environment(environment: Environment, account: &str) -> Result<Self> {
        Self::open(config_path("strategy-runs", environment)?, account)
    }

    pub fn open(base: PathBuf, account: &str) -> Result<Self> {
        let scope = namespace_hash(&account.trim().to_ascii_lowercase())?;
        let path = base.with_extension(format!("{scope}.json"));
        let runs = match fs::read(&path) {
            Ok(bytes) => match serde_json::from_slice(&bytes)
                .with_context(|| format!("invalid strategy history {}", path.display()))?
            {
                HistoryInput::Legacy(runs) => runs,
                HistoryInput::Versioned(file) => {
                    anyhow::ensure!(
                        file.schema_version == RUN_HISTORY_SCHEMA_VERSION,
                        "unsupported strategy history schema_version {}",
                        file.schema_version
                    );
                    file.runs
                }
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => VecDeque::new(),
            Err(e) => return Err(e).with_context(|| format!("cannot read {}", path.display())),
        };
        let mut history = Self { path, runs };
        if history.interrupt_unfinished() {
            history.save()?;
        }
        Ok(history)
    }

    pub fn start(
        &mut self,
        status: &StrategyStatus,
        strategy_id: String,
        bindings: BTreeMap<String, String>,
        bar_source: BarSource,
    ) {
        let now = now_ms();
        self.runs.push_front(RunRecord {
            run_id: status.run_id.clone(),
            strategy_id,
            name: status.name.clone(),
            source_sha256: status.version.clone(),
            instrument_id: status.instrument_id.clone(),
            bindings,
            candle_interval: status.candle_interval.clone(),
            bar_source,
            param_version: status.param_version,
            state: status.state,
            started_ms: now,
            updated_ms: now,
            interrupted: false,
        });
    }

    pub fn update(&mut self, status: &StrategyStatus) {
        if let Some(i) = self
            .runs
            .iter()
            .position(|r| r.unfinished() && r.run_id == status.run_id)
        {
            let mut r = self.runs.remove(i).expect("matched run");
            r.param_version = status.param_version;
            r.state = status.state;
            r.candle_interval.clone_from(&status.candle_interval);
            r.updated_ms = now_ms();
            self.runs.push_front(r);
            self.prune();
        }
    }

    /// Preserve the last observed state and timestamp if terminal status was lost.
    pub fn interrupt_unfinished(&mut self) -> bool {
        if !self.runs.iter().any(RunRecord::unfinished) {
            return false;
        }
        // Interruption is a new event. Older completed entries should be
        // evicted first, even when a run started before every one of them.
        self.runs.make_contiguous().sort_by_key(|r| !r.unfinished());
        for r in &mut self.runs {
            if r.unfinished() {
                r.interrupted = true;
            }
        }
        self.prune();
        true
    }

    fn prune(&mut self) {
        let mut remaining = MAX_FINISHED_RUNS;
        self.runs.retain(|r| {
            if r.unfinished() {
                return true;
            }
            if remaining == 0 {
                return false;
            }
            remaining -= 1;
            true
        });
    }

    pub fn save(&self) -> Result<()> {
        write_atomic(
            &self.path,
            &HistoryFile {
                schema_version: RUN_HISTORY_SCHEMA_VERSION,
                runs: &self.runs,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_file::config_path_in;
    use serde_json::json;

    fn starting(id: &str) -> StrategyStatus {
        serde_json::from_value(json!({
            "run_id": id, "name":"test", "version":"hash", "state":"starting",
            "quotes_processed":0, "recent_logs":["SECRET_LOG"], "last_error":"SECRET_ERROR",
            "params":{"secret":"SECRET_PARAM"}, "param_version":1
        }))
        .unwrap()
    }

    #[test]
    fn migrate_legacy_records_without_copying_unknown_fields_or_overwriting_future_files() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("history.json");
        let open = || RunHistory::open(base.clone(), "test");
        let mut history = open().unwrap();
        history.start(
            &starting("old"),
            "strategy".into(),
            BTreeMap::new(),
            BarSource::Auto,
        );
        let mut records = serde_json::to_value(&history.runs).unwrap();
        records[0]["params"] = json!({"private": true});
        records[0]["extra"] = json!(42);
        for version in [0, 2] {
            let bytes =
                serde_json::to_vec(&json!({"schema_version": version, "runs":records})).unwrap();
            fs::write(&history.path, &bytes).unwrap();
            assert!(open().is_err());
            assert_eq!(fs::read(&history.path).unwrap(), bytes);
        }
        fs::write(&history.path, serde_json::to_vec(&records).unwrap()).unwrap();
        let migrated = open().unwrap();
        assert!(migrated.runs[0].interrupted);
        let saved: serde_json::Value =
            serde_json::from_slice(&fs::read(history.path).unwrap()).unwrap();
        assert_eq!(saved["schema_version"], 1);
        assert_eq!(saved["runs"][0]["run_id"], "old");
        assert!(saved["runs"][0].get("params").is_none());
        assert!(saved["runs"][0].get("extra").is_none());
    }

    #[test]
    fn restart_flags_only_unfinished_runs_and_never_persists_private_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runs.json");
        let mut history = RunHistory::open(path.clone(), "0xABC").unwrap();
        for (id, state) in [
            ("1", StrategyState::Paused),
            ("2", StrategyState::Stopped),
            ("3", StrategyState::Faulted),
        ] {
            let mut status = starting(id);
            history.start(
                &status,
                format!("VELO-STRAT-{id}"),
                BTreeMap::from([("maker".into(), "BTC-USD-PERP.HYPERLIQUID".into())]),
                BarSource::Auto,
            );
            status.param_version = 2;
            status.state = state;
            history.update(&status);
        }
        history.save().unwrap();
        let history = RunHistory::open(path, "0xabc").unwrap();
        let data = fs::read_to_string(&history.path).unwrap();
        assert!(!data.contains("SECRET"));
        assert!(!data.contains("0xabc"));
        assert_eq!(history.runs.len(), 3);
        assert!(
            history
                .runs
                .iter()
                .all(|r| r.interrupted == (r.run_id == "1"))
        );
        let r = &history.runs[0];
        assert_eq!(r.state, StrategyState::Paused);
        assert_eq!(r.param_version, 2);
        assert_eq!(r.bindings["maker"], "BTC-USD-PERP.HYPERLIQUID");
        assert!(data.contains("\"interrupted\": true"));
    }

    #[test]
    fn retention_does_not_drop_active_runs_or_mix_scope_or_replace_invalid_history() {
        let dir = tempfile::tempdir().unwrap();
        let base = |env, ns| config_path_in(dir.path(), "strategy-runs", env, Some(ns)).unwrap();
        let path = base(Environment::Mainnet, "one");
        let mut history = RunHistory::open(path.clone(), "A").unwrap();
        for i in 0..MAX_FINISHED_RUNS + 4 {
            let mut s = starting(&i.to_string());
            history.start(&s, format!("S-{i}"), BTreeMap::new(), BarSource::Auto);
            if i != 0 {
                s.state = StrategyState::Stopped;
                history.update(&s);
            }
        }
        assert_eq!(history.runs.len(), MAX_FINISHED_RUNS + 1);
        assert_eq!(history.runs.back().unwrap().run_id, "0");
        history.save().unwrap();
        let reopened = RunHistory::open(path.clone(), "A").unwrap();
        assert_eq!(reopened.runs.len(), MAX_FINISHED_RUNS);
        assert_eq!(reopened.runs[0].run_id, "0");
        assert!(reopened.runs[0].interrupted);
        for (env, ns, account) in [
            (Environment::Testnet, "one", "A"),
            (Environment::Mainnet, "two", "A"),
            (Environment::Mainnet, "one", "B"),
        ] {
            assert!(
                RunHistory::open(base(env, ns), account)
                    .unwrap()
                    .runs
                    .is_empty()
            );
        }
        fs::write(&history.path, b"invalid").unwrap();
        assert!(RunHistory::open(path, "A").is_err());
        assert_eq!(fs::read(history.path).unwrap(), b"invalid");
    }
}
