use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

use crate::strategy_workspace::{typescript_files, workspace_subdirectory};

pub const MAX_MODULE_BYTES: u64 = 256 * 1024;

fn configured_directory() -> Option<PathBuf> {
    env::var_os("VELO_INDICATOR_DIR")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

const LOCAL_REGISTRY: &str = ".velo/indicators";

pub fn registry_directory() -> PathBuf {
    configured_directory().unwrap_or_else(|| PathBuf::from(LOCAL_REGISTRY))
}

pub fn valid_name(name: &str) -> bool {
    name.len() <= 64
        && name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && name
            .bytes()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, b'-' | b'_'))
}

pub fn modules_in_directory(directory: &Path) -> io::Result<Vec<(String, PathBuf)>> {
    typescript_files(directory, valid_name)
}

pub fn available_modules(workdir: Option<&Path>) -> io::Result<Vec<(String, PathBuf)>> {
    if let Some(root) = workdir {
        return typescript_files(&workspace_subdirectory(root, "indicators")?, valid_name);
    }
    if let Some(configured) = configured_directory() {
        return typescript_files(&configured, valid_name);
    }
    let mut modules: BTreeMap<_, _> =
        typescript_files(Path::new("examples/indicators"), valid_name)?
            .into_iter()
            .collect();
    for (name, path) in typescript_files(Path::new(LOCAL_REGISTRY), valid_name)? {
        if modules.insert(name.clone(), path).is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Duplicate indicator module {name}"),
            ));
        }
    }
    Ok(modules.into_iter().collect())
}

pub fn read_module(path: &Path) -> io::Result<String> {
    let file = fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected a TypeScript file",
        ));
    }
    let mut source = String::new();
    file.take(MAX_MODULE_BYTES + 1)
        .read_to_string(&mut source)?;
    if source.len() as u64 > MAX_MODULE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Indicator module {} exceeds 256 KiB", path.display()),
        ));
    }
    Ok(source)
}
