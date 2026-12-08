use std::{
    env, fs, io,
    path::{Path, PathBuf},
};

pub fn resolve_workdir(path: &Path) -> io::Result<PathBuf> {
    let directory = path.canonicalize()?;
    if !directory.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected a workspace directory",
        ));
    }
    Ok(directory)
}

pub fn default_strategy_directory() -> PathBuf {
    env::var_os("VELO_STRATEGY_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("examples/strategies"))
}

/// Resolves an existing workspace subdirectory and permits an absent one for an empty catalog.
pub fn workspace_subdirectory(root: &Path, name: &str) -> io::Result<PathBuf> {
    let path = root.join(name);
    let directory = match path.canonicalize() {
        Ok(directory) => directory,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(path),
        Err(error) => return Err(error),
    };
    if !directory.starts_with(root) || !directory.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{} must be a directory inside the workspace",
                path.display()
            ),
        ));
    }
    Ok(directory)
}

pub fn valid_strategy_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
}

pub fn strategy_names(workdir: Option<&Path>) -> io::Result<Vec<(String, PathBuf)>> {
    let directory = match workdir {
        Some(root) => workspace_subdirectory(root, "strategies")?,
        None => default_strategy_directory(),
    };
    typescript_files(&directory, valid_strategy_name)
}

pub(crate) fn typescript_files(
    directory: &Path,
    valid_name: impl Fn(&str) -> bool,
) -> io::Result<Vec<(String, PathBuf)>> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut files = Vec::new();
    for entry in entries {
        let entry = entry?;
        let file = entry.file_name();
        let Some(name) = file.to_str().and_then(|file| file.strip_suffix(".ts")) else {
            continue;
        };
        if valid_name(name) && entry.file_type()?.is_file() {
            files.push((name.to_owned(), entry.path()));
        }
    }
    files.sort_unstable();
    Ok(files)
}
