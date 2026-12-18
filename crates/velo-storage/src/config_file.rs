//! Common path handling and crash-safe replacement for JSON configuration files.
use anyhow::{Context, Result};
use serde::Serialize;
use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
use velo_command::{
    data_dir::{current_ipc_namespace, ensure_private_dir, velo_data_dir},
    ipc::namespace_hash,
    protocol::Environment,
};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

pub(crate) fn config_path(name: &str, environment: Environment) -> Result<PathBuf> {
    let data_dir = velo_data_dir().context("failed to resolve Velo data directory")?;
    let ns = current_ipc_namespace().context("invalid VELO_IPC_NAMESPACE")?;
    config_path_in(&data_dir, name, environment, ns.as_deref())
}

pub(crate) fn config_path_in(
    data_dir: &Path,
    name: &str,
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
        .join(format!("{name}-{environment}{suffix}.json")))
}

pub(crate) fn write_atomic(path: &Path, cfg: &impl Serialize) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    ensure_private_dir(parent)
        .with_context(|| format!("failed to create config directory {}", parent.display()))?;

    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.json");
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
    let bytes = serde_json::to_vec_pretty(cfg).context("failed to serialize config")?;

    let result = (|| -> Result<()> {
        let mut file = File::create(&tmp_path)
            .with_context(|| format!("failed to create temporary config {}", tmp_path.display()))?;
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
