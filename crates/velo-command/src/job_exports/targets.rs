// SPDX-License-Identifier: MIT OR Apache-2.0
//! Validate the complete set of client-side destinations before publishing.
use super::{JobOutput, StreamKind, invalid, target};
use same_file::Handle;
use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    fs, io,
    path::{Path, PathBuf},
};
use tempfile::{NamedTempFile, TempDir};

#[cfg(test)]
mod tests;

fn conflict() -> io::Error {
    io::Error::other("use separate paths for export files and the report directory")
}

fn metadata(path: &Path) -> io::Result<Option<fs::Metadata>> {
    match path.symlink_metadata() {
        Ok(m) => Ok(Some(m)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

// Use one private namespace per physical parent. Exclusive creation asks the
// filesystem to compare the actual names, including Unicode and normalization,
// without ever placing a placeholder at a user's destination.
#[derive(Default)]
struct Names(HashMap<Handle, TempDir>);

impl Names {
    fn probe(&mut self, path: &Path) -> io::Result<PathBuf> {
        let parent = path.parent().ok_or_else(invalid)?;
        let dir = match self.0.entry(Handle::from_path(parent)?) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(tempfile::tempdir_in(parent)?),
        };
        Ok(dir.path().join(path.file_name().ok_or_else(invalid)?))
    }

    fn reserve(&mut self, path: &Path) -> io::Result<()> {
        match fs::File::create_new(self.probe(path)?) {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Err(conflict()),
            Err(e) => Err(e),
        }
    }
}

pub(super) struct ReportDir {
    pub(super) stage: TempDir,
    dest: PathBuf,
    original: Option<Handle>,
}

impl ReportDir {
    fn inspect(dest: &Path) -> io::Result<Option<Handle>> {
        let Some(m) = metadata(dest)? else {
            return Ok(None);
        };
        if !m.is_dir() || dest.read_dir()?.next().is_some() {
            return Err(io::Error::other(
                "--report-dir requires a new or empty directory",
            ));
        }
        Handle::from_path(dest).map(Some)
    }

    pub(super) fn new(path: &Path) -> io::Result<Self> {
        let dest = target(path)?;
        let original = Self::inspect(&dest)?;
        let stage = tempfile::tempdir_in(dest.parent().ok_or_else(invalid)?)?;
        Ok(Self {
            stage,
            dest,
            original,
        })
    }

    pub(super) fn log_path(&self, path: &Path) -> io::Result<PathBuf> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let inside = if let Some(original) = &self.original {
            Handle::from_path(parent)? == *original
        } else if metadata(parent)?.is_none() {
            // A new report has no handle yet. Resolve its parent's identity
            // and compare the two spellings in the same private namespace.
            let mut names = Names::default();
            names.reserve(&self.dest)?;
            names.probe(&target(parent)?)?.try_exists()?
        } else {
            false
        };
        if inside {
            Ok(self
                .stage
                .path()
                .join(path.file_name().ok_or_else(invalid)?))
        } else {
            Ok(path.to_owned())
        }
    }

    fn publish(self) -> io::Result<()> {
        if Self::inspect(&self.dest)? != self.original {
            return Err(conflict());
        }
        // Windows cannot rename over an existing empty directory.
        #[cfg(windows)]
        let replace = self.original.is_some();
        drop(self.original);
        #[cfg(windows)]
        if replace {
            fs::remove_dir(&self.dest)?;
        }
        let result = fs::rename(self.stage.path(), &self.dest);
        #[cfg(windows)]
        if replace && result.is_err() {
            let _ = fs::create_dir(&self.dest);
        }
        result?;
        let _ = self.stage.keep();
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Targets {
    external: BTreeMap<StreamKind, Option<Handle>>,
}

impl Targets {
    pub(super) fn check(output: &JobOutput) -> io::Result<Self> {
        let mut targets = Self::default();
        let mut names = Names::default();
        let stage = if let Some(dir) = &output.directory {
            if ReportDir::inspect(&dir.dest)? != dir.original {
                return Err(conflict());
            }
            names.reserve(&dir.dest)?;
            Some(Handle::from_path(dir.stage.path())?)
        } else {
            None
        };
        for (&kind, (_, path)) in &output.streams {
            let Some(path) = path else { continue };
            names.reserve(path)?;
            let parent = Handle::from_path(path.parent().ok_or_else(invalid)?)?;
            if stage.as_ref() == Some(&parent) {
                continue;
            }
            let existing = if let Some(m) = metadata(path)? {
                if !m.is_file() {
                    return Err(io::Error::other(
                        "export destination must be a regular file",
                    ));
                }
                let id = Handle::from_path(path)?;
                if targets
                    .external
                    .values()
                    .flatten()
                    .any(|other| *other == id)
                {
                    return Err(conflict());
                }
                Some(id)
            } else {
                None
            };
            targets.external.insert(kind, existing);
        }
        Ok(targets)
    }

    pub(super) fn publish(self, output: JobOutput) -> io::Result<()> {
        // Populate the private report first. A failed stream never exposes a
        // report member (including a log addressed through a directory alias).
        let mut files = Vec::new();
        let multiple = self.external.len() > 1 || output.directory.is_some();
        for (kind, (sink, path)) in output.streams {
            let Some(path) = path else { continue };
            if let Some(old) = self.external.get(&kind) {
                let change = Change::prepare(&sink.file, path, old.as_ref(), multiple)?;
                files.push((sink.file, change, old.is_some()));
            } else {
                sink.file.persist_noclobber(path).map_err(|e| e.error)?;
            }
        }
        // Windows can deny replacement while our validation handles to the
        // old destinations are still open. All backups are now in place.
        drop(self.external);
        let mut written = Vec::new();
        let result: io::Result<()> = (|| {
            for (file, change, replace) in files {
                if replace {
                    file.persist(&change.path).map_err(|e| e.error)?;
                } else {
                    file.persist_noclobber(&change.path).map_err(|e| e.error)?;
                }
                written.push(change);
            }
            if let Some(dir) = output.directory {
                dir.publish()?;
            }
            Ok(())
        })();
        if let Err(mut error) = result {
            for change in written.into_iter().rev() {
                if let Err(rollback) = change.rollback() {
                    error = io::Error::other(format!("{error}; rollback failed: {rollback}"));
                }
            }
            return Err(error);
        }
        Ok(())
    }
}

// Separate paths have no shared atomic rename. Keep the previous inode until
// every rename succeeds and never remove a replacement made by another writer.
struct Change {
    path: PathBuf,
    new: Handle,
    backup: Option<TempDir>,
}

impl Change {
    fn prepare(
        file: &NamedTempFile,
        path: PathBuf,
        old: Option<&Handle>,
        multiple: bool,
    ) -> io::Result<Self> {
        let new = Handle::from_file(file.as_file().try_clone()?)?;
        let mut backup = None;
        if multiple && let Some(id) = old {
            let dir = tempfile::tempdir_in(path.parent().ok_or_else(invalid)?)?;
            let previous = dir.path().join("previous");
            fs::hard_link(&path, &previous)?;
            if Handle::from_path(&previous)? != *id {
                return Err(conflict());
            }
            backup = Some(dir);
        }
        Ok(Self { path, new, backup })
    }

    fn rollback(self) -> io::Result<()> {
        if Handle::from_path(&self.path)? != self.new {
            return Err(conflict());
        }
        drop(self.new);
        if let Some(dir) = self.backup {
            fs::rename(dir.path().join("previous"), &self.path).map_err(|e| {
                io::Error::other(format!("{e}, original saved in {}", dir.keep().display()))
            })
        } else {
            fs::remove_file(self.path)
        }
    }
}
