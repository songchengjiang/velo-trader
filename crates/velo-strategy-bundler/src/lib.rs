// SPDX-License-Identifier: MIT OR Apache-2.0
//! Pure Rust compiler and byte-level verification shared by the CLI and isolate host.
pub mod aliases;
mod audit;
mod graph;
mod link;

pub use graph::{Inputs, build};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

const SDK_IMPORT: &str = "@velo/strategy-sdk";
const TESTING: &str = "@velo/strategy-sdk/testing";
pub const HEADER: &str = "// @velo-bundle ";
pub const MAX_MAP_BYTES: usize = 8 << 20;
pub const MAX_BUNDLE_BYTES: usize = 4 << 20;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    Standard,
    Extended,
}
impl Tier {
    fn check(self, len: usize) -> Result<(), String> {
        let limit = if self == Self::Standard {
            1 << 20
        } else {
            MAX_BUNDLE_BYTES
        };
        if len > limit {
            return Err(format!(
                "ERR_BUNDLE_TOO_LARGE: {len} bytes exceeds {self:?} limit {limit}"
            ));
        }
        Ok(())
    }
}

/// Project values already validated by velo-command. Keep the protocol (and
/// its Nautilus model types) out of the compiler's production dependencies.
pub struct Project<'a> {
    pub root: &'a Path,
    pub name: &'a str,
    pub version: &'a str,
    pub entry: &'a str,
    pub indicators_dir: &'a str,
    pub sdk_version: &'a str,
    pub tier: Tier,
    pub sourcemap: bool,
    pub test_mode: bool,
}

#[derive(Debug)]
pub struct Artifact {
    pub inputs: Inputs,
    pub code: String,
    pub map: Option<String>,
    pub meta: serde_json::Value,
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Header {
    pub schema: u32,
    pub name: String,
    pub sdk_version: String,
    pub tier: Tier,
    pub source_tree_sha256: String,
    pub sourcemap: Option<String>,
}

pub fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn verify_hash(bytes: &[u8], expected: &str) -> Result<(), String> {
    if sha256(bytes) != expected {
        return Err("bundle_hash_mismatch: expected SHA-256 differs from artifact".into());
    }
    Ok(())
}

/// Recheck untrusted JavaScript independently of build metadata and the filesystem.
pub fn audit_bundle(bytes: &[u8]) -> Result<Vec<String>, String> {
    Tier::Extended.check(bytes.len())?;
    let source = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
    audit::bundle(source, false)
}

pub fn verify_test_bundle(
    bytes: &[u8],
    expected: &str,
    sdk_version: &str,
) -> Result<Header, String> {
    verify(bytes, Some(expected), sdk_version, true)
}

pub fn verify_bundle(
    bytes: &[u8],
    expected_sha256: Option<&str>,
    sdk_version: &str,
) -> Result<Header, String> {
    verify(bytes, expected_sha256, sdk_version, false)
}

fn verify(
    bytes: &[u8],
    expected_sha256: Option<&str>,
    sdk_version: &str,
    test: bool,
) -> Result<Header, String> {
    if let Some(expected) = expected_sha256 {
        verify_hash(bytes, expected)?
    }
    Tier::Extended.check(bytes.len())?;
    audit::bundle(std::str::from_utf8(bytes).map_err(|e| e.to_string())?, test)?;
    let line = bytes.split(|b| *b == b'\n').next().unwrap_or_default();
    let header: Header = serde_json::from_slice(
        line.strip_prefix(HEADER.as_bytes())
            .ok_or("missing @velo-bundle header")?,
    )
    .map_err(|e| format!("invalid bundle header: {e}"))?;
    header.tier.check(bytes.len())?;
    let major_minor = |s: &str| {
        let mut parts = s.split('.');
        Some((
            parts.next()?.parse::<u64>().ok()?,
            parts.next()?.parse::<u64>().ok()?,
        ))
    };
    if header.schema != 1
        || major_minor(&header.sdk_version).is_none()
        || major_minor(&header.sdk_version) != major_minor(sdk_version)
    {
        return Err(format!(
            "incompatible bundle schema or SDK version (host {sdk_version}, bundle {})",
            header.sdk_version
        ));
    }
    Ok(header)
}
