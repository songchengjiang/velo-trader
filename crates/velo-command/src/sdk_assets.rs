// SPDX-License-Identifier: MIT OR Apache-2.0
//! Authoritative SDK shared by the offline CLI mirror and the runtime module loader.
use sha2::{Digest, Sha256};
use std::sync::LazyLock;

pub const SDK_SOURCE: &str = include_str!("../../../packages/strategy-sdk/index.ts");
pub const SDK_TESTING: &str = include_str!("../../../packages/strategy-sdk/testing.ts");
pub const SDK_PACKAGE: &str = include_str!("../../../packages/strategy-sdk/package.json");
pub const SDK_VERSION: &str = env!("CARGO_PKG_VERSION");
/// Fingerprint of the exact bytes loaded by the runtime, excluding test-only assets.
pub static SDK_SHA256: LazyLock<String> =
    LazyLock::new(|| format!("{:x}", Sha256::digest(SDK_SOURCE)));

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::Path};

    #[test]
    fn embedded_sdk_matches_package_on_disk() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packages/strategy-sdk");
        for (name, source) in [
            ("index.ts", SDK_SOURCE),
            ("testing.ts", SDK_TESTING),
            ("package.json", SDK_PACKAGE),
        ] {
            assert_eq!(source, fs::read_to_string(dir.join(name)).unwrap());
        }
        let package: serde_json::Value = serde_json::from_str(SDK_PACKAGE).unwrap();
        assert_eq!(package["name"], "@velo/strategy-sdk");
        assert_eq!(package["version"], SDK_VERSION);
        assert_eq!(package["exports"]["."], "./index.ts");
        assert_eq!(package["exports"]["./testing"], "./testing.ts");
    }
}
