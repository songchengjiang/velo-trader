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
