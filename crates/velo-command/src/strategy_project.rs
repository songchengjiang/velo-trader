// SPDX-License-Identifier: MIT OR Apache-2.0
//! The portable, single-entry strategy project contract. No daemon or runtime dependencies.
pub fn valid_strategy_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
}

use serde::{Deserialize, Serialize};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub const MANIFEST: &str = "velo.strategy.json";
const DISCOVERY_LIMIT: usize = 32;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProjectManifest {
    pub schema_version: u32,
    pub name: String,
    pub version: String,
    pub entry: String,
    #[serde(default = "indicators_dir")]
    pub indicators_dir: String,
    #[serde(default, deserialize_with = "object")]
    pub bundle: Bundle,
    #[serde(default, deserialize_with = "object")]
    pub sandbox: Sandbox,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Bundle {
    pub out_dir: String,
    #[serde(deserialize_with = "string_enum")]
    pub tier: Tier,
    pub sourcemap: bool,
}

impl Default for Bundle {
    fn default() -> Self {
        Self {
            out_dir: "dist".into(),
            tier: Tier::Standard,
            sourcemap: true,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    Standard,
    Extended,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Sandbox {
    #[serde(deserialize_with = "string_enum")]
    pub deterministic_clock: ClockPolicy,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ClockPolicy {
    #[default]
    Deny,
}

fn indicators_dir() -> String {
    "indicators".into()
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

// Serde also accepts positional arrays for structs and {"variant":null} for
// unit enums. The manifest only permits JSON objects and string enum values.
fn object<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(de: D) -> Result<T, D::Error> {
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    de.deserialize_map(Object(std::marker::PhantomData))
}

fn string_enum<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    de: D,
) -> Result<T, D::Error> {
    use serde::de::IntoDeserializer;
    T::deserialize(String::deserialize(de)?.into_deserializer())
}

fn check_name(name: &str) -> io::Result<()> {
    if !valid_strategy_name(name) || name.len() > 64 {
        return Err(invalid(
            "strategy name must match [A-Za-z0-9_-]{1,64} (use --name)",
        ));
    }
    Ok(())
}

impl ProjectManifest {
    pub fn new(name: String) -> io::Result<Self> {
        check_name(&name)?;
        Ok(Self {
            schema_version: 1,
            name,
            version: "0.1.0".into(),
            entry: "src/index.ts".into(),
            indicators_dir: indicators_dir(),
            bundle: Bundle::default(),
            sandbox: Sandbox::default(),
        })
    }

    fn parse(bytes: &[u8]) -> io::Result<Self> {
        let mut de = serde_json::Deserializer::from_slice(bytes);
        let manifest: Self = object(&mut de)?;
        de.end()?;
        if manifest.schema_version != 1 || manifest.version.trim().is_empty() {
            return Err(invalid("expected schema_version 1 and a non-empty version"));
        }
        check_name(&manifest.name)?;
        Ok(manifest)
    }
}

/// Reject links even if their target is currently missing. Windows directory junctions
/// are reparse points too, but are not necessarily reported as symbolic links.
pub fn unlinked_metadata(path: &Path) -> io::Result<Option<fs::Metadata>> {
    let meta = match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    reject_link(path, &meta)?;
    Ok(Some(meta))
}

fn reject_link(path: &Path, meta: &fs::Metadata) -> io::Result<()> {
    #[cfg(windows)]
    let linked = {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    };
    #[cfg(not(windows))]
    let linked = meta.is_symlink();
    if linked {
        return Err(invalid(format!(
            "refusing symlink or junction: {}",
            path.display()
        )));
    }
    Ok(())
}

/// Check every existing component, including parents of not-yet-created outputs.
pub fn project_path(root: &Path, relative: &str) -> io::Result<PathBuf> {
    let mut path = root.to_path_buf();
    for part in relative.strip_prefix("./").unwrap_or(relative).split('/') {
        // Also excludes "." and ".." and components trimmed by Win32.
        if part.is_empty() || part.contains(['\\', ':', '\0']) || part.ends_with(['.', ' ']) {
            return Err(invalid(format!(
                "expected a relative POSIX project path: {relative:?}"
            )));
        }
        path.push(part);
        unlinked_metadata(&path)?;
    }
    Ok(path)
}

fn has_manifest(dir: &Path) -> io::Result<bool> {
    Ok(unlinked_metadata(&dir.join(MANIFEST))?.is_some_and(|m| m.is_file()))
}

/// Discovery stops at the first regular manifest, even if its contents are invalid.
pub fn discover_project_root(cwd: &Path) -> io::Result<Option<PathBuf>> {
    let cwd = cwd.canonicalize()?;
    for dir in cwd.ancestors().take(DISCOVERY_LIMIT) {
        match has_manifest(dir) {
            Ok(true) => return Ok(Some(dir.to_owned())),
            Ok(false) => {}
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => break,
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}

fn ensure_not_project(dir: &Path) -> io::Result<()> {
    if has_manifest(dir)? {
        return Err(invalid(format!(
            "ERR_ALREADY_IN_PROJECT: {}",
            dir.display()
        )));
    }
    Ok(())
}

/// Creation must not nest a project even below the implicit discovery limit.
pub fn ensure_outside_project(dir: &Path) -> io::Result<()> {
    for ancestor in dir.canonicalize()?.ancestors() {
        ensure_not_project(ancestor)?;
    }
    Ok(())
}

/// Only scan the existing init target, never the caller's cwd or a missing
/// target's parent. Keep one directory open at a time, with no discovery cutoff.
pub fn ensure_no_subprojects(root: &Path) -> io::Result<()> {
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        let entries = fs::read_dir(&dir).map_err(|e| {
            io::Error::new(e.kind(), format!("cannot inspect {}: {e}", dir.display()))
        })?;
        for entry in entries {
            let entry = entry?;
            let meta = entry.metadata()?; // Does not follow symlinks.
            let path = entry.path();
            reject_link(&path, &meta)?;
            if meta.is_dir() {
                ensure_not_project(&path)?;
                pending.push(path);
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
pub struct ProjectContext {
    pub root: PathBuf,
    pub manifest: ProjectManifest,
}

impl ProjectContext {
    /// Explicit roots never fall back to searching ancestors or the caller's cwd.
    pub fn resolve(cwd: &Path, explicit: Option<&Path>) -> io::Result<Self> {
        let root = if let Some(dir) = explicit {
            let dir = cwd.join(dir);
            if [".velo.mjs", ".velo.meta.json", ".velo.mjs.map"]
                .iter()
                .any(|suffix| dir.to_string_lossy().ends_with(suffix))
                && !dir.is_dir()
            {
                return Err(invalid(
                    "ERR_BUNDLE_FILE_NOT_ACCEPTED: pass the strategy project root (use --prebuilt to lock dist)",
                ));
            }
            if !unlinked_metadata(&dir)?.is_some_and(|m| m.is_dir()) || !has_manifest(&dir)? {
                return Err(invalid(format!(
                    "ERR_EXPECTED_PROJECT_ROOT: pass a directory containing {MANIFEST}"
                )));
            }
            dir.canonicalize()?
        } else {
            discover_project_root(cwd)?.ok_or_else(|| {
                invalid("ERR_NOT_IN_STRATEGY_PROJECT: pass the strategy project root")
            })?
        };
        let manifest = Self::read_manifest(&root)
            .map_err(|e| invalid(format!("{}: {e}", root.join(MANIFEST).display())))?;
        Ok(Self { root, manifest })
    }

    fn read_manifest(root: &Path) -> io::Result<ProjectManifest> {
        let manifest = ProjectManifest::parse(&fs::read(root.join(MANIFEST))?)?;
        if !project_path(root, &manifest.entry)?.is_file() {
            return Err(invalid(format!(
                "expected a regular entry file: {}",
                manifest.entry
            )));
        }
        for dir in [&manifest.indicators_dir, &manifest.bundle.out_dir] {
            let path = project_path(root, dir)?;
            if path.try_exists()? && !path.is_dir() {
                return Err(invalid(format!("expected a directory: {dir}")));
            }
        }
        Ok(manifest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn v1_defaults_and_explicit_options() {
        let mut input =
            json!({"schema_version":1, "name":"A-b_1", "version":"0.1.0", "entry":"src/index.ts"});
        let parse = |input: &serde_json::Value| {
            ProjectManifest::parse(input.to_string().as_bytes()).unwrap()
        };
        let manifest = parse(&input);
        assert_eq!(manifest.indicators_dir, "indicators");
        assert_eq!(manifest.bundle.out_dir, "dist");
        assert_eq!(manifest.bundle.tier, Tier::Standard);
        assert!(manifest.bundle.sourcemap);
        assert!(matches!(
            manifest.sandbox.deterministic_clock,
            ClockPolicy::Deny
        ));
        input["bundle"] = json!({"tier":"extended","sourcemap":false});
        let bundle = parse(&input).bundle;
        assert_eq!(bundle.tier, Tier::Extended);
        assert!(!bundle.sourcemap);
    }

    #[test]
    fn v1_rejects_unknown_fields_non_objects_and_multiple_entries() {
        let valid = ProjectManifest::new("a".repeat(64)).unwrap();
        let input = serde_json::to_value(valid).unwrap();
        for (field, value) in [
            ("schema_version", json!(2)),
            ("name", json!("a".repeat(65))),
            ("name", json!("a.b")),
            ("name", json!("")),
            ("version", json!(" ")),
            ("entry", json!(["a.ts", "b.ts"])),
            ("entry", json!({"a":"x.ts"})),
            ("strategies", json!([])),
            ("bundle", json!({"tier":"huge"})),
            ("bundle", json!({"extra":true})),
            ("bundle", json!([])),
            ("bundle", json!({"tier":{"standard":null}})),
            ("sandbox", json!({"deterministic_clock":"allow"})),
            ("sandbox", json!({"allow":true})),
            ("sandbox", json!([])),
        ] {
            let mut candidate = input.clone();
            candidate[field] = value;
            assert!(
                ProjectManifest::parse(candidate.to_string().as_bytes()).is_err(),
                "{candidate}"
            );
        }
        for bad in [
            r#"[1,"a","1","a.ts"]"#,
            r#"{"schema_version":1,"name":"a","version":"1","entry":"a.ts","entry":"b.ts"}"#,
            r#"{"schema_version":1,"name":"a","version":"1"}"#,
        ] {
            assert!(ProjectManifest::parse(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn rejects_non_portable_and_escaping_paths_on_every_platform() {
        for bad in [
            "", ".", "..", "../a", "a/../b", "/a", "C:/a", "C:a", "a//b", "a\\b", "a/.. /b", "a\0b",
        ] {
            assert!(project_path(Path::new("."), bad).is_err(), "{bad:?}");
        }
    }
}
