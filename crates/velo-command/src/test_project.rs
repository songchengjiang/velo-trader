//! Shared fixture writer for CLI, daemon and backtest integration tests.
use crate::{
    command::{Command, StratCmd},
    strategy_bundle::BundleRef,
    strategy_project::{MANIFEST, ProjectContext, ProjectManifest},
};
use std::{fs, io, path::Path};

pub fn write_test_strategy_project(
    root: impl AsRef<Path>,
    source: impl AsRef<[u8]>,
) -> io::Result<()> {
    let root = root.as_ref();
    let name = root.file_name().unwrap().to_str().unwrap();
    let manifest = ProjectManifest::new(name.to_string())?;
    fs::create_dir_all(root.join("src"))?;
    fs::write(root.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
    fs::write(root.join(manifest.entry), source)
}

pub fn bundle(root: impl AsRef<Path>) -> BundleRef {
    ProjectContext::resolve(Path::new("."), Some(root.as_ref()))
        .unwrap()
        .prepare(false)
        .unwrap()
}
pub fn bind_start(command: &mut Command, parent: &Path) {
    if let Command::Strat {
        cmd: StratCmd::Start {
            name, bundle: slot, ..
        },
    } = command
    {
        *slot = Some(Box::new(bundle(parent.join(name))));
    }
}
