// SPDX-License-Identifier: LGPL-3.0-or-later
//! Private snapshots of verified bundle bytes. No project resolution on the server.
#[cfg(test)]
use std::fs;
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};
use tempfile::NamedTempFile;
use velo_command::strategy_bundle::BundleRef;

pub fn stage(reference: &BundleRef) -> Result<StagedStrategy, String> {
    let staged = stage_bundle(
        &reference.path,
        &reference.expected_sha256,
        reference.sourcemap.as_deref(),
    )
    .map_err(|e| e.to_string())?;
    if staged.name != reference.name || staged.extended != reference.extended {
        return Err("bundle identity mismatch".into());
    }
    match (&staged.sourcemap, &reference.map_sha256) {
        (Some(file), Some(hash)) => velo_strategy_bundler::verify_hash(
            &std::fs::read(file.path()).map_err(|e| e.to_string())?,
            hash,
        )?,
        (None, None) => (),
        _ => return Err("bundle map mismatch".into()),
    }
    Ok(staged)
}

pub struct StagedStrategy {
    pub source: NamedTempFile,
    pub source_tree_sha256: String,
    pub name: String,
    pub extended: bool,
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
    let code = bytes(path, MAX_BUNDLE_BYTES)?;
    let header = verify_bundle(
        &code,
        Some(expected_sha256),
        velo_command::sdk_assets::SDK_VERSION,
    )
    .map_err(io::Error::other)?;
    Ok(StagedStrategy {
        source: snapshot(&code, ".velo.mjs")?,
        name: header.name,
        source_tree_sha256: header.source_tree_sha256,
        extended: header.tier == velo_strategy_bundler::Tier::Extended,
        sourcemap: sourcemap
            .map(|p| snapshot(&bytes(p, MAX_MAP_BYTES)?, ".map"))
            .transpose()?,
    })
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

use serde::{Deserialize, Serialize};
use velo_command::{
    data_dir::{ensure_private_dir, read_private_file},
    protocol::CommandError,
    strategy_bundle::{
        DeployStrategyPayload, DeployedArtifact, MAX_DEPLOY_PAYLOAD_BYTES, parse_artifact_id,
        sha256,
    },
    strategy_project::{ProjectManifest, Tier, unlinked_metadata},
};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DeployedArtifactMeta {
    pub deployed_at_ms: u64,
    pub ipc_schema_version: u32,
    #[serde(flatten)]
    pub artifact: DeployedArtifact,
    pub manifest: ProjectManifest,
    pub params_snapshot: std::collections::BTreeMap<String, serde_json::Value>,
}

fn storage(e: io::Error) -> CommandError {
    CommandError::new("strategy_storage_failed", e.to_string())
}
fn mismatch() -> CommandError {
    CommandError::new(
        "bundle_hash_mismatch",
        "Artifact SHA-256 or metadata verification failed. Rebuild and deploy again.",
    )
}

fn verify(payload: &DeployStrategyPayload) -> Result<velo_strategy_bundler::Header, CommandError> {
    payload.verify_bytes()?;
    let header = velo_strategy_bundler::verify_bundle(
        payload.code.as_bytes(),
        Some(&payload.bundle_sha256),
        &payload.sdk_version,
    )
    .map_err(|e| {
        if e.contains("incompatible bundle schema or SDK") {
            return CommandError::new(
                "parity_version_mismatch",
                format!("{e}. Upgrade and run 'velo strat build' and 'velo strat deploy'."),
            );
        }
        let code = e
            .split(':')
            .next()
            .filter(|s| s.starts_with("ERR_SANDBOX_"))
            .unwrap_or("bundle_invalid");
        CommandError::new(code, e.clone())
    })?;
    let manifest = &payload.manifest;
    if header.sdk_version != payload.sdk_version {
        velo_command::strategy_bundle::check_parity(
            payload.ipc_schema_version,
            payload.engine_parity_version,
            &header.sdk_version,
            &payload.sdk_sha256,
        )?;
    }
    if manifest.schema_version != 1
        || manifest.version.trim().is_empty()
        || header.name != manifest.name
        || (header.tier == velo_strategy_bundler::Tier::Extended)
            != (manifest.bundle.tier == Tier::Extended)
        || header.sourcemap
            != manifest
                .bundle
                .sourcemap
                .then(|| format!("{}.velo.mjs.map", manifest.name))
    {
        return Err(mismatch());
    }
    Ok(header)
}

fn read_bounded(path: &Path) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    read_private_file(path)?
        .take(MAX_DEPLOY_PAYLOAD_BYTES as u64 + 1)
        .read_to_end(&mut buf)?;
    if buf.len() > MAX_DEPLOY_PAYLOAD_BYTES {
        return Err(io::Error::other("oversized artifact"));
    }
    Ok(buf)
}

fn immutable(path: &Path, bytes: &[u8]) -> Result<(), CommandError> {
    if let Some(meta) = unlinked_metadata(path).map_err(storage)? {
        if sha256(&read_bounded(path).map_err(storage)?) != sha256(bytes)
            || !meta.permissions().readonly()
        {
            return Err(mismatch());
        }
        return Ok(());
    }
    let mut tmp = NamedTempFile::new_in(path.parent().unwrap()).map_err(storage)?;
    tmp.write_all(bytes).map_err(storage)?;
    tmp.as_file().sync_all().map_err(storage)?;
    let mut permissions = tmp.as_file().metadata().map_err(storage)?.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o400);
    }
    #[cfg(not(unix))]
    permissions.set_readonly(true);
    tmp.as_file()
        .set_permissions(permissions)
        .map_err(storage)?;
    // Windows tempfile persistence resets file attributes. Rename the sealed
    // file under the store lock to retain its read-only attribute.
    std::fs::rename(tmp.path(), path).map_err(storage)?;
    Ok(())
}

pub fn store_deployed_artifact(
    root: &Path,
    payload: &DeployStrategyPayload,
    deployed_at_ms: u64,
) -> Result<DeployedArtifact, CommandError> {
    verify(payload)?;
    let name = &payload.manifest.name;
    let digest = &payload.bundle_sha256;
    let artifact_id = format!("{name}@{digest}");
    parse_artifact_id(&artifact_id).map_err(|e| CommandError::new("invalid_strategy_name", e))?;
    let artifact = DeployedArtifact {
        artifact_id,
        name: name.clone(),
        version: payload.manifest.version.clone(),
        tier: payload.manifest.bundle.tier.clone(),
        bundle_sha256: digest.clone(),
        bundle_bytes: payload.code.len(),
        sourcemap_sha256: payload.sourcemap_sha256.clone(),
        engine_parity_version: payload.engine_parity_version,
        sdk_version: payload.sdk_version.clone(),
        sdk_sha256: payload.sdk_sha256.clone(),
        verified: true,
    };
    let meta = DeployedArtifactMeta {
        deployed_at_ms,
        ipc_schema_version: payload.ipc_schema_version,
        artifact: artifact.clone(),
        manifest: payload.manifest.clone(),
        params_snapshot: payload.params_snapshot.clone(),
    };
    let json = serde_json::to_vec(&meta).map_err(|_| mismatch())?;
    if json.len() > MAX_DEPLOY_PAYLOAD_BYTES {
        return Err(velo_command::strategy_bundle::too_large(json.len()));
    }
    ensure_private_dir(root).map_err(storage)?;
    let dir = root.join(name);
    ensure_private_dir(&dir).map_err(storage)?;
    let lock = velo_command::data_dir::open_private_read_write(&dir.join(".deploy.lock"))
        .map_err(storage)?;
    lock.lock().map_err(storage)?;
    immutable(&dir.join(format!("{digest}.mjs")), payload.code.as_bytes())?;
    if let Some(map) = &payload.sourcemap {
        immutable(&dir.join(format!("{digest}.mjs.map")), map.as_bytes())?;
    }
    // Publishing metadata last commits the complete, immutable pair.
    let path = dir.join(format!("{digest}.meta.json"));
    unlinked_metadata(&path).map_err(storage)?;
    let mut tmp = NamedTempFile::new_in(&dir).map_err(storage)?;
    tmp.write_all(&json).map_err(storage)?;
    tmp.as_file().sync_all().map_err(storage)?;
    tmp.persist(path).map_err(|e| storage(e.error))?;
    Ok(artifact)
}

pub fn stage_deployed_artifact(
    root: &Path,
    id: &str,
) -> Result<(StagedStrategy, DeployedArtifactMeta), CommandError> {
    let (name, digest) =
        parse_artifact_id(id).map_err(|e| CommandError::new("invalid_input", e))?;
    let dir = root.join(name);
    let missing = || {
        CommandError::new(
            "artifact_not_deployed",
            format!(
                "Artifact {id} is not deployed on target velod. Run 'velo strat deploy' first."
            ),
        )
    };
    for p in [root, dir.as_path()] {
        if !unlinked_metadata(p)
            .map_err(storage)?
            .is_some_and(|m| m.is_dir())
        {
            return Err(missing());
        }
    }
    let json = read_bounded(&dir.join(format!("{digest}.meta.json"))).map_err(|e| {
        if e.kind() == io::ErrorKind::NotFound {
            missing()
        } else {
            storage(e)
        }
    })?;
    let meta: DeployedArtifactMeta = serde_json::from_slice(&json).map_err(|_| mismatch())?;
    let artifact = &meta.artifact;
    let load = |suffix: &str| {
        let path = dir.join(format!("{digest}.{suffix}"));
        let bytes = read_bounded(&path).map_err(|_| mismatch())?;
        if !std::fs::symlink_metadata(path)
            .map_err(storage)?
            .permissions()
            .readonly()
        {
            return Err(mismatch());
        }
        String::from_utf8(bytes).map_err(|_| mismatch())
    };
    let payload = DeployStrategyPayload {
        ipc_schema_version: meta.ipc_schema_version,
        engine_parity_version: artifact.engine_parity_version,
        sdk_version: artifact.sdk_version.clone(),
        sdk_sha256: artifact.sdk_sha256.clone(),
        bundle_sha256: digest.into(),
        code: load("mjs")?,
        sourcemap: artifact
            .sourcemap_sha256
            .as_ref()
            .map(|_| load("mjs.map"))
            .transpose()?,
        sourcemap_sha256: artifact.sourcemap_sha256.clone(),
        manifest: meta.manifest.clone(),
        params_snapshot: meta.params_snapshot.clone(),
    };
    if !artifact.verified
        || artifact.name != name
        || artifact.artifact_id != id
        || artifact.bundle_sha256 != digest
        || artifact.bundle_bytes != payload.code.len()
        || meta.manifest.name != name
        || meta.manifest.version != artifact.version
        || meta.manifest.bundle.tier != artifact.tier
    {
        return Err(mismatch());
    }
    let header = verify(&payload)?;
    Ok((
        StagedStrategy {
            source: snapshot(payload.code.as_bytes(), ".velo.mjs").map_err(storage)?,
            source_tree_sha256: header.source_tree_sha256,
            name: header.name,
            extended: artifact.tier == Tier::Extended,
            sourcemap: payload
                .sourcemap
                .map(|m| snapshot(m.as_bytes(), ".map"))
                .transpose()
                .map_err(storage)?,
        },
        meta,
    ))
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
