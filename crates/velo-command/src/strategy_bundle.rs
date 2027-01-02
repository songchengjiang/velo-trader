// SPDX-License-Identifier: MIT OR Apache-2.0
//! Client-side compilation and the immutable identity sent over IPC.
use crate::{
    manifest::RunFile,
    sdk_assets::SDK_VERSION,
    strategy_project::{ProjectContext, project_path},
};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use velo_strategy_bundler::{
    self as bundler, MAX_BUNDLE_BYTES, MAX_MAP_BYTES, Project, Tier, verify_hash,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleRef {
    pub root: PathBuf,
    pub path: PathBuf,
    pub expected_sha256: String,
    pub sourcemap: Option<PathBuf>,
    pub map_sha256: Option<String>,
    pub name: String,
    pub extended: bool,
}

pub fn bounded_read(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    let file = fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("expected regular file"));
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::other(format!(
            "{} exceeds {limit} bytes",
            path.display()
        )));
    }
    Ok(bytes)
}

impl ProjectContext {
    pub fn compiler(&self) -> Project<'_> {
        let m = &self.manifest;
        Project {
            root: &self.root,
            name: &m.name,
            version: &m.version,
            entry: &m.entry,
            indicators_dir: &m.indicators_dir,
            sdk_version: SDK_VERSION,
            tier: match m.bundle.tier {
                crate::strategy_project::Tier::Standard => Tier::Standard,
                crate::strategy_project::Tier::Extended => Tier::Extended,
            },
            sourcemap: m.bundle.sourcemap,
            test_mode: false,
        }
    }
    pub fn prepare(&self, prebuilt: bool) -> io::Result<BundleRef> {
        self.prepare_with_warnings(prebuilt, |warning| eprintln!("WARN: {warning}"))
    }

    pub fn prepare_with_warnings(
        &self,
        prebuilt: bool,
        mut warn: impl FnMut(String),
    ) -> io::Result<BundleRef> {
        let project = self.compiler();
        let name = project.name;
        if prebuilt {
            let base = format!("{}/{name}.velo", self.manifest.bundle.out_dir);
            let meta = project_path(&self.root, &format!("{base}.meta.json"))?;
            let bytes = bounded_read(&meta, MAX_MAP_BYTES).map_err(|e| {
                io::Error::other(format!("--prebuilt requires velo strat build: {e}"))
            })?;
            return self.verified(&base, &serde_json::from_slice(&bytes)?);
        }
        // Keep a stable lock file across runs. The OS releases the lock on exit,
        // even on a crash. Recheck inputs *after* waiting for a concurrent build.
        fs::create_dir_all(project_path(&self.root, ".velo/cache")?)?;
        let lock = fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(project_path(&self.root, ".velo/cache/build.lock")?)?;
        lock.lock()?;
        let index = project_path(&self.root, ".velo/cache/inputs.json")?;
        if let Ok(bytes) = bounded_read(&index, MAX_MAP_BYTES)
            && let Ok((inputs, meta)) =
                serde_json::from_slice::<(bundler::Inputs, serde_json::Value)>(&bytes)
            && meta["bundler_version"] == env!("CARGO_PKG_VERSION")
            && meta["sdk_version"] == SDK_VERSION
            && meta["version"] == project.version
            && inputs.matches(&project).unwrap_or(false)
            && let Some(fp) = meta["bundle_sha256"]
                .as_str()
                .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            && let Ok(hit) = self.verified(&format!(".velo/cache/{fp}.velo"), &meta)
        {
            return Ok(hit);
        }
        let artifact = bundler::build(&project).map_err(io::Error::other)?;
        for warning in artifact.warnings {
            warn(warning);
        }
        let fp = bundler::sha256(artifact.code.as_bytes());
        let base = format!(".velo/cache/{fp}.velo");
        let (path, map) = self.paths(&base)?;
        cache(&path, artifact.code.as_bytes())?;
        if let (Some(path), Some(map)) = (map, artifact.map) {
            cache(&path, map.as_bytes())?
        }
        let result = self.verified(&base, &artifact.meta)?;
        cache(
            &index,
            &serde_json::to_vec(&(artifact.inputs, artifact.meta))?,
        )?;
        Ok(result)
    }
    fn paths(&self, base: &str) -> io::Result<(PathBuf, Option<PathBuf>)> {
        let path = project_path(&self.root, &format!("{base}.mjs"))?;
        let sourcemap = self
            .manifest
            .bundle
            .sourcemap
            .then(|| project_path(&self.root, &format!("{base}.mjs.map")))
            .transpose()?;
        Ok((path, sourcemap))
    }
    fn verified(&self, base: &str, meta: &serde_json::Value) -> io::Result<BundleRef> {
        let project = self.compiler();
        let name = project.name;
        let (path, sourcemap) = self.paths(base)?;
        let expected = meta["bundle_sha256"]
            .as_str()
            .ok_or_else(|| io::Error::other("missing bundle_sha256"))?;
        let bytes = bounded_read(&path, MAX_BUNDLE_BYTES)?;
        let header = bundler::verify_bundle(&bytes, Some(expected), SDK_VERSION)
            .map_err(io::Error::other)?;
        if header.name != name
            || header.tier != project.tier
            || meta["schema_version"] != 1
            || meta["name"] != name
            || meta["bundle_file"] != format!("{name}.velo.mjs")
            || meta["tier"] != serde_json::json!(header.tier)
            || meta["sdk_version"] != header.sdk_version
            || meta["source_tree_sha256"] != header.source_tree_sha256
            || meta["bundle_bytes"] != bytes.len()
            || meta["sourcemap_file"] != serde_json::json!(header.sourcemap)
            || header.sourcemap != project.sourcemap.then(|| format!("{name}.velo.mjs.map"))
        {
            return Err(io::Error::other("bundle metadata does not match project"));
        }
        let map_sha256 = meta["sourcemap_sha256"].as_str().map(String::from);
        match (&sourcemap, &map_sha256) {
            (Some(path), Some(hash)) => {
                verify_hash(&bounded_read(path, MAX_MAP_BYTES)?, hash).map_err(io::Error::other)?
            }
            (None, None) => (),
            _ => return Err(io::Error::other("missing or unexpected sourcemap digest")),
        }
        Ok(BundleRef {
            root: self.root.clone(),
            path,
            expected_sha256: expected.into(),
            sourcemap,
            map_sha256,
            name: name.into(),
            extended: header.tier == Tier::Extended,
        })
    }
}

fn cache(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if bounded_read(path, bytes.len()).is_ok_and(|s| s == bytes) {
        return Ok(());
    }
    let dir = path.parent().unwrap();
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    // Windows readers outside the build lock can briefly deny a replacement.
    // Retry the same atomic rename, never unlink the destination or ignore errors.
    let mut delays = [5, 10, 20, 40, 80].into_iter();
    loop {
        match file.persist(path) {
            Ok(_) => return Ok(()),
            Err(err)
                if cfg!(windows)
                    && matches!(err.error.raw_os_error(), Some(5 | 32 | 33))
                    && let Some(ms) = delays.next() =>
            {
                file = err.file;
                std::thread::sleep(std::time::Duration::from_millis(ms));
            }
            Err(err) => return Err(err.error),
        }
    }
}

/// Bind every strategy argument, including a relative v1 manifest entry, before connecting.
pub fn prepare_job(args: &mut Vec<String>, cwd: &Path) -> io::Result<Vec<BundleRef>> {
    prepare_job_with_warnings(args, cwd, |warning| eprintln!("WARN: {warning}"))
}

pub fn prepare_job_with_warnings(
    args: &mut Vec<String>,
    cwd: &Path,
    mut warn: impl FnMut(String),
) -> io::Result<Vec<BundleRef>> {
    let mut end = args.iter().position(|s| s == "--").unwrap_or(args.len());
    if args[..end]
        .iter()
        .any(|s| matches!(s.as_str(), "-h" | "--help" | "-V" | "--version"))
    {
        return Ok(vec![]);
    }
    let invalid = |message| io::Error::new(io::ErrorKind::InvalidInput, message);
    let mut prebuilt = false;
    let mut roots = Vec::new();
    let mut it = args[..end].iter();
    while let Some(arg) = it.next() {
        let (flag, value) = arg
            .split_once('=')
            .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
        match flag {
            "--prebuilt" => {
                if value.is_some() || prebuilt {
                    return Err(invalid("invalid or repeated --prebuilt".to_owned()));
                }
                prebuilt = true;
            }
            "--manifest" | "--strategy" => {
                let value = value
                    .or_else(|| {
                        it.next()
                            .map(String::as_str)
                            .filter(|s| !s.starts_with('-'))
                    })
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| invalid(format!("missing {flag} value")))?;
                let mut root = cwd.join(value);
                if flag == "--manifest" {
                    root = RunFile::load(&root).map_err(invalid)?.strategy
                }
                roots.push(root);
            }
            "--indicators" => {
                return Err(invalid(
                    "move custom indicators into the strategy project indicators/ directory"
                        .to_owned(),
                ));
            }
            _ => (),
        }
    }
    if prebuilt {
        args.remove(args[..end].iter().position(|s| s == "--prebuilt").unwrap());
        end -= 1;
    }
    // Distinguish invalid job flags from strategy resolution and build errors.
    let project =
        |path: Option<&Path>| ProjectContext::resolve(cwd, path).map_err(io::Error::other);
    if roots.is_empty() {
        let root = project(None)?.root;
        args.splice(
            end..end,
            ["--strategy".into(), root.to_string_lossy().into_owned()],
        );
        roots.push(root)
    }
    roots
        .into_iter()
        .map(|root| {
            project(Some(&root))?
                .prepare_with_warnings(prebuilt, &mut warn)
                .map_err(io::Error::other)
        })
        .collect()
}

use crate::{
    protocol::{CommandError, ENGINE_PARITY_VERSION, IPC_SCHEMA_VERSION},
    sdk_assets::SDK_SHA256,
};
use std::collections::BTreeMap;
pub use velo_strategy_bundler::sha256;

pub const MAX_DEPLOY_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployStrategyPayload {
    pub ipc_schema_version: u32,
    pub engine_parity_version: u32,
    pub sdk_version: String,
    pub sdk_sha256: String,
    pub bundle_sha256: String,
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sourcemap: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sourcemap_sha256: Option<String>,
    pub manifest: crate::strategy_project::ProjectManifest,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params_snapshot: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployedArtifact {
    pub artifact_id: String,
    pub name: String,
    pub version: String,
    pub tier: crate::strategy_project::Tier,
    pub bundle_sha256: String,
    pub bundle_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sourcemap_sha256: Option<String>,
    pub engine_parity_version: u32,
    pub sdk_version: String,
    pub sdk_sha256: String,
    pub verified: bool,
}

pub fn parse_artifact_id(raw: &str) -> Result<(&str, &str), String> {
    if let Some((name, digest)) = raw.split_once('@')
        && crate::strategy_project::valid_strategy_name(name)
        && name.len() <= 64
        && digest.len() == 64
        && digest.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
    {
        return Ok((name, digest));
    }
    Err("expected NAME@SHA256 with a 1..64 character strategy name and lowercase digest".into())
}

pub fn check_parity(ipc: u32, engine: u32, sdk: &str, hash: &str) -> Result<(), CommandError> {
    if ipc != IPC_SCHEMA_VERSION {
        return Err(CommandError::new(
            "daemon_version_mismatch",
            format!(
                "ipc_schema_version {ipc}, expected {IPC_SCHEMA_VERSION}. Upgrade velo or restart the target daemon."
            ),
        ));
    }
    if engine != ENGINE_PARITY_VERSION || sdk != SDK_VERSION || hash != *SDK_SHA256 {
        return Err(CommandError::new(
            "parity_version_mismatch",
            format!(
                "engine_parity_version {engine} (expected {ENGINE_PARITY_VERSION}), sdk_version {sdk} (expected {SDK_VERSION}), sdk_sha256 {hash} (expected {}). Upgrade velo and velot, refresh .velo/sdk with 'velo strat build', rerun backtests and 'velo strat deploy'.",
                *SDK_SHA256
            ),
        ));
    }
    Ok(())
}

pub fn too_large(size: usize) -> CommandError {
    CommandError::new(
        "bundle_too_large",
        format!(
            "Deployment size {size} bytes exceeds the tier or 4 MiB frame limit. Set \"sourcemap\": false in velo.strategy.json or reduce modules."
        ),
    )
}

impl DeployStrategyPayload {
    pub fn from_project(
        ctx: &ProjectContext,
        reference: &BundleRef,
        params_snapshot: BTreeMap<String, serde_json::Value>,
    ) -> Result<Self, CommandError> {
        let load = |p: &Path| {
            let bytes = bounded_read(p, MAX_MAP_BYTES)
                .map_err(|e| CommandError::new("bundle_invalid", e.to_string()))?;
            String::from_utf8(bytes)
                .map_err(|_| CommandError::new("bundle_invalid", "Expected UTF-8 bundle"))
        };
        let payload = Self {
            ipc_schema_version: IPC_SCHEMA_VERSION,
            engine_parity_version: ENGINE_PARITY_VERSION,
            sdk_version: SDK_VERSION.into(),
            sdk_sha256: SDK_SHA256.clone(),
            bundle_sha256: reference.expected_sha256.clone(),
            code: load(&reference.path)?,
            sourcemap: reference.sourcemap.as_deref().map(load).transpose()?,
            sourcemap_sha256: reference.map_sha256.clone(),
            manifest: ctx.manifest.clone(),
            params_snapshot,
        };
        payload.verify_bytes()?;
        Ok(payload)
    }

    pub fn verify_bytes(&self) -> Result<(), CommandError> {
        check_parity(
            self.ipc_schema_version,
            self.engine_parity_version,
            &self.sdk_version,
            &self.sdk_sha256,
        )?;
        let size = self.code.len() + self.sourcemap.as_ref().map_or(0, String::len);
        if size > MAX_DEPLOY_PAYLOAD_BYTES
            || (self.manifest.bundle.tier == crate::strategy_project::Tier::Standard
                && self.code.len() > 1 << 20)
        {
            return Err(too_large(size));
        }
        if sha256(self.code.as_bytes()) != self.bundle_sha256
            || self.sourcemap.as_ref().map(|m| sha256(m.as_bytes())) != self.sourcemap_sha256
            || self.manifest.bundle.sourcemap != self.sourcemap.is_some()
        {
            return Err(CommandError::new(
                "bundle_hash_mismatch",
                "Bundle or sourcemap SHA-256 verification failed. Rebuild and deploy again.",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod deployment_tests {
    use super::*;

    #[test]
    fn artifact_ids_are_portable_path_components() {
        let sha = "ab".repeat(32);
        assert!(parse_artifact_id(&format!("demo_1-X@{sha}")).is_ok());
        for name in ["", "..", "a/b", r"a\b", "a@", ".", "策略", &"a".repeat(65)] {
            assert!(parse_artifact_id(&format!("{name}@{sha}")).is_err());
        }
        for digest in [
            "",
            &sha[..63],
            &sha.to_uppercase(),
            &"0".repeat(65),
            &"g".repeat(64),
        ] {
            assert!(parse_artifact_id(&format!("x@{digest}")).is_err());
        }
    }

    #[test]
    fn old_or_drifted_peers_cannot_pass_the_lock() {
        let sdk = &*SDK_SHA256;
        for (ipc, engine, version, hash, code) in [
            (
                0,
                ENGINE_PARITY_VERSION,
                SDK_VERSION,
                sdk.as_str(),
                "daemon_version_mismatch",
            ),
            (
                IPC_SCHEMA_VERSION,
                0,
                SDK_VERSION,
                sdk.as_str(),
                "parity_version_mismatch",
            ),
            (
                IPC_SCHEMA_VERSION,
                ENGINE_PARITY_VERSION,
                "0.0.0",
                sdk.as_str(),
                "parity_version_mismatch",
            ),
            (
                IPC_SCHEMA_VERSION,
                ENGINE_PARITY_VERSION,
                SDK_VERSION,
                "",
                "parity_version_mismatch",
            ),
        ] {
            let err = check_parity(ipc, engine, version, hash).unwrap_err();
            assert_eq!(err.code, code);
            assert!(!crate::json_envelope::classify_command_error(code).1);
        }
    }
}
