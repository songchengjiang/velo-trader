//! Strategy source and custom indicator staging helpers shared across `velod` and `velo-backtest`.
//!
//! Handles workspace directory validation, source size limits, SHA-256 version hashing, and
//! snapshotting of strategy scripts and custom `@velo/indicators/*` modules into temporary files.

use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};
use tempfile::{NamedTempFile, TempDir};
use velo_command::{
    indicator_registry,
    protocol::CommandError,
    strategy_workspace::{default_strategy_directory, resolve_workdir, workspace_subdirectory},
};

/// Maximum permitted size for a single strategy TypeScript source file (256 KiB).
pub const MAX_SOURCE_BYTES: u64 = 256 * 1024;

/// Staged snapshot of a strategy source file and optional custom indicator modules.
pub struct StagedStrategy {
    pub source: NamedTempFile,
    pub indicators: Option<TempDir>,
    pub sourcemap: Option<NamedTempFile>,
}

/// Snapshot the verified bytes themselves, never reopen the original after
/// checking the digest. The map is bounded, but parsed only on JS errors.
pub fn stage_bundle(
    path: &Path,
    expected_sha256: &str,
    sourcemap: Option<&Path>,
) -> io::Result<StagedStrategy> {
    use velo_strategy_bundler::{MAX_BUNDLE_BYTES, MAX_MAP_BYTES, verify_bundle};
    fn bytes(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
        let mut buf = Vec::new();
        File::open(path)?
            .take(limit as u64 + 1)
            .read_to_end(&mut buf)?;
        if buf.len() > limit {
            return Err(io::Error::other(format!(
                "{} exceeds {limit} bytes",
                path.display()
            )));
        }
        Ok(buf)
    }
    fn snapshot(bytes: &[u8], suffix: &str) -> io::Result<NamedTempFile> {
        let mut file = tempfile::Builder::new()
            .prefix("velo-strategy-")
            .suffix(suffix)
            .tempfile()?;
        file.write_all(bytes)?;
        file.flush()?;
        Ok(file)
    }
    let code = bytes(path, MAX_BUNDLE_BYTES)?;
    verify_bundle(
        &code,
        Some(expected_sha256),
        velo_command::sdk_assets::SDK_VERSION,
    )
    .map_err(io::Error::other)?;
    Ok(StagedStrategy {
        source: snapshot(&code, ".velo.mjs")?,
        indicators: None,
        sourcemap: sourcemap
            .map(|p| snapshot(&bytes(p, MAX_MAP_BYTES)?, ".map"))
            .transpose()?,
    })
}

/// Validates and canonicalizes an absolute workspace directory passed to `strat start`.
///
/// # Errors
///
/// Returns a [`CommandError`] if `workdir` is not absolute or cannot be resolved.
pub fn resolve_start_workdir(workdir: &Path) -> Result<PathBuf, CommandError> {
    if !workdir.is_absolute() {
        return Err(CommandError::new(
            "invalid_workdir",
            "Expected an absolute workspace path",
        ));
    }
    resolve_workdir(workdir).map_err(|failure| {
        CommandError::new(
            "invalid_workdir",
            format!("Could not open workspace {}: {failure}", workdir.display()),
        )
    })
}

/// Reads, validates, hashes (SHA-256), and stages `<name>.ts` and any registered custom
/// indicator modules from `workdir` (or the default strategy directory when `workdir` is `None`).
///
/// # Errors
///
/// Returns an [`io::Error`] if the strategy file is outside the strategy directory, unreadable,
/// exceeds [`MAX_SOURCE_BYTES`], or cannot be staged to temporary storage.
pub fn stage_source(name: &str, workdir: Option<&Path>) -> io::Result<(StagedStrategy, String)> {
    let directory = match workdir {
        Some(workdir) => workspace_subdirectory(workdir, "strategies")?,
        None => default_strategy_directory().canonicalize()?,
    };
    let path = directory.join(format!("{name}.ts")).canonicalize()?;
    if !path.starts_with(&directory) || !path.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Strategy source must be a local file inside the strategy directory",
        ));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_SOURCE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_SOURCE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Strategy source exceeds 256 KiB",
        ));
    }
    let mut source = tempfile::Builder::new()
        .prefix("velo-strategy-")
        .suffix(".ts")
        .tempfile()?;
    source.write_all(&bytes)?;
    source.flush()?;
    let modules = indicator_registry::available_modules(workdir)?;
    let indicators = if modules.is_empty() {
        None
    } else {
        let snapshot = tempfile::Builder::new()
            .prefix("velo-indicators-")
            .tempdir()?;
        for (name, path) in modules {
            let module = indicator_registry::read_module(&path)?;
            fs::write(snapshot.path().join(format!("{name}.ts")), module)?;
        }
        Some(snapshot)
    };
    let staged = StagedStrategy {
        source,
        indicators,
        sourcemap: None,
    };
    Ok((staged, format!("{:x}", Sha256::digest(bytes))))
}

/// Reads, validates (256 KiB cap), hashes (SHA-256), and stages a direct strategy `.ts` file
/// path and an optional custom indicators directory for headless `velo bt run`.
///
/// # Errors
///
/// Returns an [`io::Error`] if `source_path` is not a readable regular file, exceeds
/// [`MAX_SOURCE_BYTES`], or if `indicators_dir` is provided and cannot be read/validated.
pub fn stage_strategy_file(
    source_path: &Path,
    indicators_dir: Option<&Path>,
) -> io::Result<(StagedStrategy, String)> {
    let path = source_path.canonicalize()?;
    if !path.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Strategy source is not a regular file: {}", path.display()),
        ));
    }
    let mut bytes = Vec::new();
    File::open(&path)?
        .take(MAX_SOURCE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_SOURCE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Strategy source exceeds 256 KiB",
        ));
    }
    let mut source = tempfile::Builder::new()
        .prefix("velo-strategy-")
        .suffix(".ts")
        .tempfile()?;
    source.write_all(&bytes)?;
    source.flush()?;

    let indicators = if let Some(dir) = indicators_dir {
        let canonical = dir.canonicalize()?;
        if !canonical.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Indicators path is not a directory: {}",
                    canonical.display()
                ),
            ));
        }
        let modules = indicator_registry::modules_in_directory(&canonical)?;
        if modules.is_empty() {
            None
        } else {
            let snapshot = tempfile::Builder::new()
                .prefix("velo-indicators-")
                .tempdir()?;
            for (name, mod_path) in modules {
                let module = indicator_registry::read_module(&mod_path)?;
                fs::write(snapshot.path().join(format!("{name}.ts")), module)?;
            }
            Some(snapshot)
        }
    } else {
        None
    };

    let staged = StagedStrategy {
        source,
        indicators,
        sourcemap: None,
    };
    Ok((staged, format!("{:x}", Sha256::digest(bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_start_workdir_rejects_relative_path() {
        let err = resolve_start_workdir(Path::new("relative/workspace")).unwrap_err();
        assert_eq!(err.code, "invalid_workdir");
    }

    #[test]
    fn stage_source_hashes_and_snapshots_strategy_and_indicators() {
        let workspace = tempfile::tempdir().unwrap();
        let strategies_dir = workspace.path().join("strategies");
        let indicators_dir = workspace.path().join("indicators");
        fs::create_dir_all(&strategies_dir).unwrap();
        fs::create_dir_all(&indicators_dir).unwrap();

        let source_body = "export default { on_quote() {} };\n";
        let indicator_body = "export default {};\n";
        fs::write(strategies_dir.join("alpha.ts"), source_body).unwrap();
        fs::write(indicators_dir.join("signal.ts"), indicator_body).unwrap();

        let resolved = resolve_start_workdir(workspace.path()).unwrap();
        let (staged, hash) = stage_source("alpha", Some(&resolved)).unwrap();

        assert_eq!(
            hash,
            format!("{:x}", Sha256::digest(source_body.as_bytes()))
        );
        assert_eq!(
            fs::read_to_string(staged.source.path()).unwrap(),
            source_body
        );
        let staged_indicators = staged.indicators.expect("expected staged indicators dir");
        assert_eq!(
            fs::read_to_string(staged_indicators.path().join("signal.ts")).unwrap(),
            indicator_body
        );
    }

    #[test]
    fn stage_source_rejects_oversized_strategy() {
        let workspace = tempfile::tempdir().unwrap();
        let strategies_dir = workspace.path().join("strategies");
        fs::create_dir_all(&strategies_dir).unwrap();
        let oversized = vec![b'a'; (MAX_SOURCE_BYTES + 1) as usize];
        fs::write(strategies_dir.join("huge.ts"), oversized).unwrap();

        let resolved = resolve_start_workdir(workspace.path()).unwrap();
        let err = stage_source("huge", Some(&resolved))
            .err()
            .expect("expected oversized source rejection");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}

#[test]
fn snapshot_verifies_bundle_and_bounds_the_host_map() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("demo.velo.mjs");
    let map = dir.path().join("demo.velo.mjs.map");
    let bytes=br#"// @velo-bundle {"schema":1,"sdk_version":"0.1.0","tier":"standard","name":"demo","source_tree_sha256":"test","sourcemap":"demo.velo.mjs.map"}
export default {};"#;
    fs::write(&path, bytes).unwrap();
    fs::write(&map, "{}").unwrap();
    let digest = velo_strategy_bundler::sha256(bytes);
    let staged = stage_bundle(&path, &digest, Some(&map)).unwrap();
    fs::write(&path, "changed").unwrap();
    assert!(
        stage_bundle(&path, &digest, None)
            .err()
            .unwrap()
            .to_string()
            .contains("bundle_hash_mismatch")
    );
    assert_eq!(fs::read(staged.source.path()).unwrap(), bytes);
    fs::write(&path, bytes).unwrap();
    File::create(&map).unwrap().set_len((8 << 20) + 1).unwrap();
    assert!(stage_bundle(&path, &digest, Some(&map)).is_err());
    assert_eq!(fs::read(staged.sourcemap.unwrap().path()).unwrap(), b"{}");
}

#[test]
fn staging_rejects_unfolded_probes_even_with_a_matching_digest() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("demo.velo.mjs");
    let header = r#"// @velo-bundle {"schema":1,"sdk_version":"0.1.0","tier":"standard","name":"demo","source_tree_sha256":"test","sourcemap":null}"#;
    for (setup, name, code) in [
        ("", "Atomics", "NATIVE_OR_WASM"),
        ("", "queueMicrotask", "ASYNC_OR_IO"),
        ("globalThis['pro'+'cess']=1;", "process", "FORBIDDEN_GLOBAL"),
    ] {
        let source = format!(
            "{header}\n{setup} if (typeof {name} !== 'undefined') {{ Date.now(); }} export default {{}};"
        );
        fs::write(&path, &source).unwrap();
        let digest = velo_strategy_bundler::sha256(source.as_bytes());
        let err = stage_bundle(&path, &digest, None).err().unwrap();
        assert!(
            err.to_string().contains(&format!("ERR_SANDBOX_{code}")),
            "{err}"
        );
    }
}
