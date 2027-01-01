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
