//! Exclusive directory lock, startup integrity inspection, crash recovery, and disk free check.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    path::Path,
};

use anyhow::{Context, Result, bail, ensure};

use crate::index::{DailyIndex, Manifest, validate_relative_posix_path};

struct DirectoryLock(File);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // A concurrent spawn can still hold a duplicate between fork and exec.
        // Release the shared flock now, without waiting for the last close.
        if let Err(error) = self.0.unlock() {
            tracing::warn!(%error, "failed to unlock collector directory before close");
        }
    }
}

pub struct RecoveryState {
    /// Enforces a single writer until this recovery session ends.
    _lock: DirectoryLock,
    pub manifest: Manifest,
    pub daily_indexes: BTreeMap<(String, String), DailyIndex>,
    /// Last published `to` millisecond per `instrument_id` across market streams.
    pub last_market_to_by_instrument: BTreeMap<String, u64>,
    /// Orphan staging files or a previous dataset without a clean stop marker.
    pub had_unclean_exit: bool,
}

/// Acquires `<out_dir>/.collector.lock`, validates existing `manifest.json` and daily indexes,
/// cleans orphan temp/staging files, and returns the recovered state.
pub fn open_and_recover(out_dir: &Path) -> Result<RecoveryState> {
    recover(out_dir, true, false)
}

/// Maintenance takes the writer lock but never consumes the runtime crash marker.
/// On a virgin, read-only directory there is no lock file to acquire.
pub fn open_maintenance(out_dir: &Path, dry_run: bool) -> Result<RecoveryState> {
    recover(out_dir, false, dry_run)
}

fn recover(out_dir: &Path, runtime: bool, dry_run: bool) -> Result<RecoveryState> {
    if !dry_run {
        fs::create_dir_all(out_dir)
            .with_context(|| format!("failed to create output directory {}", out_dir.display()))?;
    }

    let lock_path = out_dir.join(".collector.lock");
    let lock_file = if dry_run && !lock_path.exists() {
        File::open(out_dir.join("manifest.json")).context("no collector directory to inspect")?
    } else {
        OpenOptions::new()
            .create(!dry_run)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("failed to open lock file {}", lock_path.display()))?
    };
    let lock = match lock_file.try_lock() {
        Ok(()) => DirectoryLock(lock_file),
        Err(fs::TryLockError::WouldBlock) => {
            bail!(
                "another velo-collector instance already holds {}",
                lock_path.display()
            );
        }
        Err(fs::TryLockError::Error(err)) => {
            return Err(err).with_context(|| format!("failed to lock {}", lock_path.display()));
        }
    };

    let marker = out_dir.join(".clean_shutdown");
    let clean = marker.try_exists()?;
    let mut had_orphan_staging = false;
    if runtime {
        if clean {
            fs::remove_file(marker)?;
        }
        // Remove stray temp files from interrupted atomic publishes.
        cleanup_tmp_files(out_dir)?;
        let index_root = out_dir.join("index");
        if index_root.is_dir() {
            cleanup_tmp_files_recursive(&index_root)?;
        }

        // Check and clean leftover `.staging/` files from a prior crash.
        let staging_dir = out_dir.join(".staging");
        had_orphan_staging = if staging_dir.exists() {
            let non_empty = dir_has_any_file(&staging_dir)?;
            fs::remove_dir_all(&staging_dir).with_context(|| {
                format!("failed to clean orphan staging {}", staging_dir.display())
            })?;
            non_empty
        } else {
            false
        };
    }
    let manifest_path = out_dir.join("manifest.json");
    let (manifest, daily_indexes, last_market_to_by_instrument) = if manifest_path.exists() {
        let bytes = fs::read(&manifest_path)
            .with_context(|| format!("failed to read {}", manifest_path.display()))?;
        let mut manifest: Manifest = serde_json::from_slice(&bytes)
            .with_context(|| format!("corrupted {}", manifest_path.display()))?;
        ensure!(
            manifest.version == 1,
            "unsupported manifest version {} (expected 1)",
            manifest.version
        );

        let mut daily_indexes = BTreeMap::new();
        let mut last_market_to_by_instrument = BTreeMap::new();
        let mut interrupted_publish = false;
        for inst in &mut manifest.instruments {
            let mut max_to = 0u64;
            for day in &mut inst.days {
                let idx_rel = format!("index/{}/{}.json", inst.instrument_id, day.day);
                validate_relative_posix_path(&idx_rel)?;
                let idx_path = out_dir.join(&idx_rel);
                let idx_bytes = fs::read(&idx_path).with_context(|| {
                    format!("manifest references missing index {}", idx_path.display())
                })?;
                let daily: DailyIndex = serde_json::from_slice(&idx_bytes)
                    .with_context(|| format!("corrupted daily index {}", idx_path.display()))?;
                ensure!(
                    daily.instrument_id == inst.instrument_id && daily.day == day.day,
                    "daily index identity mismatch in {}",
                    idx_path.display()
                );
                ensure!(
                    day.revision > 0 && daily.revision >= day.revision,
                    "invalid or rolled-back index revision: {idx_rel}"
                );
                let hash = crate::index::sha256_bytes_hex(&idx_bytes);
                if daily.revision > day.revision {
                    // A crash can occur after atomic index replacement but before manifest replacement.
                    day.revision = daily.revision;
                    day.sha256 = hash;
                    day.sealed = daily.sealed;
                    interrupted_publish = true;
                } else {
                    ensure!(
                        day.sha256.eq_ignore_ascii_case(&hash) && day.sealed == daily.sealed,
                        "index integrity mismatch: {idx_rel}"
                    );
                }
                for shard in &daily.shards {
                    validate_relative_posix_path(&shard.path)?;
                    let shard_path = out_dir.join(&shard.path);
                    ensure!(
                        shard_path.is_file(),
                        "daily index {} references missing shard {}",
                        idx_path.display(),
                        shard_path.display()
                    );
                    if matches!(
                        shard.source,
                        crate::index::ShardSource::L2Book | crate::index::ShardSource::Trades
                    ) {
                        max_to = max_to.max(shard.to);
                    }
                }
                daily_indexes.insert((inst.instrument_id.clone(), day.day.clone()), daily);
            }
            if max_to > crate::validate::now_utc_ms() + 60_000 {
                tracing::error!(instrument=%inst.instrument_id, prior_last_to_ms=max_to,"market waterline ahead of clock");
            }
            if max_to > 0 {
                last_market_to_by_instrument.insert(inst.instrument_id.clone(), max_to);
            }
        }
        if interrupted_publish && !dry_run {
            crate::index::write_bytes_atomic(
                &manifest_path,
                &serde_json::to_vec_pretty(&manifest)?,
            )?;
        }
        (manifest, daily_indexes, last_market_to_by_instrument)
    } else {
        (Manifest::default(), BTreeMap::new(), BTreeMap::new())
    };

    Ok(RecoveryState {
        _lock: lock,
        manifest,
        daily_indexes,
        last_market_to_by_instrument,
        had_unclean_exit: had_orphan_staging || (manifest_path.exists() && !clean),
    })
}

fn cleanup_tmp_files(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') && name.contains(".tmp.") && entry.file_type()?.is_file() {
            let _ = fs::remove_file(entry.path());
        }
    }
    Ok(())
}

fn cleanup_tmp_files_recursive(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let ft = entry.file_type()?;
        if ft.is_dir() {
            cleanup_tmp_files_recursive(&entry.path())?;
        } else if ft.is_file() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') && name.contains(".tmp.") {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    Ok(())
}

fn dir_has_any_file(dir: &Path) -> Result<bool> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let ft = entry.file_type()?;
        if ft.is_file() {
            return Ok(true);
        }
        if ft.is_dir() && dir_has_any_file(&entry.path())? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Returns free disk space in bytes available to the current user at `path`.
#[cfg(unix)]
pub fn available_disk_bytes(path: &Path) -> Result<u64> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let c_path = CString::new(path.as_os_str().as_bytes()).context("invalid path bytes")?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    ensure!(rc == 0, "statvfs failed for {}", path.display());
    #[allow(clippy::unnecessary_cast)]
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

/// Returns free disk space in bytes available to the current user at `path`.
#[cfg(windows)]
pub fn available_disk_bytes(path: &Path) -> Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    wide.push(0);
    let mut free_bytes_avail = 0u64;
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut free_bytes_avail,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    ensure!(ok != 0, "GetDiskFreeSpaceExW failed for {}", path.display());
    Ok(free_bytes_avail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn restart_does_not_wait_for_a_duplicate_handle_to_close() {
        let dir = tempdir().unwrap();
        let state = open_and_recover(dir.path()).unwrap();
        // Model a parallel spawn between fork and exec without forking the test runner.
        let inherited = state._lock.0.try_clone().unwrap();
        assert!(open_maintenance(dir.path(), false).is_err());
        drop(state);

        let maintenance = open_maintenance(dir.path(), false).unwrap();
        drop(inherited);
        assert!(open_and_recover(dir.path()).is_err());
        drop(maintenance);
        open_and_recover(dir.path()).unwrap();
    }

    #[test]
    fn exclusive_lock_blocks_second_writer_and_cleans_orphan_staging() {
        let dir = tempdir().unwrap();
        let staging = dir.path().join(".staging/run_1/BTC");
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("partial.parquet.part"), b"trunc").unwrap();
        fs::write(dir.path().join(".manifest.json.tmp.99.1"), b"junk").unwrap();

        let state = open_and_recover(dir.path()).unwrap();
        assert!(state.had_unclean_exit);
        assert!(!dir.path().join(".staging").exists());
        assert!(!dir.path().join(".manifest.json.tmp.99.1").exists());

        // Second opener must fail while `state` holds `.collector.lock`.
        assert!(open_and_recover(dir.path()).is_err());

        // Free space probe works on the test directory.
        assert!(available_disk_bytes(dir.path()).unwrap() > 0);
    }
}
