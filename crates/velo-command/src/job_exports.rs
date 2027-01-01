// SPDX-License-Identifier: MIT OR Apache-2.0
//! Stage reports and exports for local and IPC jobs. Publish only on success.
mod targets;
use crate::jobs::{CHUNK_BYTES, REPORT_FILES, StreamKind};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{self, Seek, Write},
    path::{Path, PathBuf},
};
use targets::{ReportDir, Targets};
use tempfile::NamedTempFile;

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Invalid backtest service response or incomplete output",
    )
}
#[derive(Debug)]
pub enum Terminal {
    Canceled(Option<serde_json::Value>),
    Failed {
        code: u8,
        message: String,
        accepted: bool,
    },
    Report {
        file: NamedTempFile,
        bytes: u64,
        code: u8,
        error: Option<String>,
    },
}

pub struct JobOutput {
    streams: BTreeMap<StreamKind, (Sink, Option<PathBuf>)>,
    directory: Option<ReportDir>,
    is_run: bool,
    json: bool,
    requires_v2: bool,
}

fn target(path: &Path) -> io::Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("expected an export file name"))?;
    #[cfg(windows)]
    if name.to_string_lossy().contains(':') || name.to_string_lossy().ends_with([' ', '.']) {
        return Err(io::Error::other("invalid export file name"));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent.canonicalize()?.join(name))
}

impl JobOutput {
    fn new(mode: Option<&str>) -> io::Result<Self> {
        let mut output = Self {
            streams: BTreeMap::new(),
            directory: None,
            is_run: mode == Some("run"),
            json: false,
            requires_v2: false,
        };
        output.add(StreamKind::Report, None)?;
        output.add(StreamKind::Trades, None)?;
        Ok(output)
    }
    fn add(&mut self, kind: StreamKind, path: Option<PathBuf>) -> io::Result<()> {
        let path = path.as_deref().map(target).transpose()?;
        self.streams
            .insert(kind, (Sink::new(path.as_deref())?, path));
        Ok(())
    }
    pub fn parse(args: &[String]) -> io::Result<Self> {
        let args = &args[..args.iter().position(|s| s == "--").unwrap_or(args.len())];
        let mut out = Self::new(args.first().map(String::as_str))?;
        out.json = args.iter().any(|s| s == "--json");
        if args
            .iter()
            .any(|s| matches!(s.as_str(), "-h" | "--help" | "--version"))
        {
            return Ok(out);
        }
        let arg = |flag: &str| -> io::Result<Option<PathBuf>> {
            let mut found = None;
            for (i, a) in args.iter().enumerate() {
                let value = if a == flag {
                    Some(
                        args.get(i + 1)
                            .filter(|s| !s.starts_with('-'))
                            .ok_or_else(|| io::Error::other(format!("missing {flag} value")))?
                            .as_str(),
                    )
                } else {
                    a.strip_prefix(flag).and_then(|s| s.strip_prefix('='))
                };
                if let Some(s) = value {
                    if s.is_empty() || found.is_some() {
                        return Err(io::Error::other(format!("invalid or repeated {flag}")));
                    }
                    found = Some(PathBuf::from(s))
                }
            }
            Ok(found)
        };
        let dir = arg("--report-dir")?;
        out.requires_v2 = dir.is_some()
            || args.iter().any(|s| {
                matches!(
                    s.split('=').next(),
                    Some(
                        "--export-equity"
                            | "--export-positions"
                            | "--export-json"
                            | "--export-html"
                            | "--equity-sample-ms"
                    )
                )
            });
        out.directory = dir.as_deref().map(ReportDir::new).transpose()?;
        for (kind, flag, name) in REPORT_FILES {
            // An optimization has one ranked summary, not a single fill ledger.
            if !out.is_run && kind != StreamKind::AnalyticsJson {
                continue;
            }
            let path = arg(flag)?;
            if let Some(dir) = &out.directory {
                if path.is_some() {
                    return Err(io::Error::other(format!(
                        "{flag} conflicts with --report-dir"
                    )));
                }
                out.add(kind, Some(dir.stage.path().join(name)))?
            } else if path.is_some() {
                out.add(kind, path)?
            }
        }
        if out.is_run
            && let Some(mut path) = arg("--export-logs")?
        {
            if let Some(dir) = &out.directory {
                path = dir.log_path(&path)?;
            }
            out.add(StreamKind::Logs, Some(path))?
        }
        Targets::check(&out)?;
        Ok(out)
    }
    pub fn check_capabilities(&self, v2: bool) -> io::Result<()> {
        if self.requires_v2 && !v2 {
            return Err(io::Error::other(
                "upgrade velot: analytics exports require backtest_jobs_v2",
            ));
        }
        Ok(())
    }
    pub fn is_run(&self) -> bool {
        self.is_run
    }

    pub fn expects_json(&self) -> bool {
        self.json
    }

    pub fn append(&mut self, kind: StreamKind, seq: u64, data: &[u8]) -> io::Result<()> {
        if self.json && kind == StreamKind::Report {
            self.sink(kind)?.append_json(seq, data)
        } else {
            self.sink(kind)?.append(seq, data)
        }
    }

    pub fn verify(
        &mut self,
        kind: StreamKind,
        seq: u64,
        bytes: u64,
        digest: &str,
    ) -> io::Result<()> {
        self.sink(kind)?.verify(seq, bytes, digest)
    }

    /// Local execution writes directly into the same private staging files
    /// as the IPC receiver. Close all writers before finishing the job.
    pub fn local_writer(&mut self, kind: StreamKind) -> io::Result<std::fs::File> {
        self.sink(kind)?.file.as_file().try_clone()
    }

    /// Local writes have no wire checksums. Complete only the streams that
    /// the engine produced, then apply the same validation and publication.
    pub fn finish_local(
        mut self,
        code: u8,
        error: Option<String>,
        exports: Vec<(StreamKind, std::fs::File)>,
    ) -> io::Result<Terminal> {
        for (kind, mut file) in exports {
            let sink = self.sink(kind)?;
            if sink.complete || matches!(kind, StreamKind::Report | StreamKind::Trades) {
                return Err(invalid());
            }
            sink.bytes = io::copy(&mut file, &mut sink.file)?;
            sink.complete = true;
        }
        for kind in [StreamKind::Report, StreamKind::Trades] {
            let sink = self.sink(kind)?;
            sink.bytes = sink.file.as_file().metadata()?.len();
            sink.complete = true;
        }
        self.finish(code, error)
    }

    fn sink(&mut self, kind: StreamKind) -> io::Result<&mut Sink> {
        Ok(&mut self.streams.get_mut(&kind).ok_or_else(invalid)?.0)
    }
    pub fn complete(&self, kind: StreamKind) -> bool {
        self.streams.get(&kind).is_some_and(|(s, _)| s.complete)
    }
    fn publish(self) -> io::Result<()> {
        for (sink, path) in self.streams.values() {
            if path.is_some() {
                sink.file.as_file().sync_all()?;
            }
        }
        Targets::check(&self)?.publish(self)
    }

    pub fn finish(mut self, code: u8, error: Option<String>) -> io::Result<Terminal> {
        if !self.complete(StreamKind::Report) || !self.complete(StreamKind::Trades) {
            return Err(invalid());
        }
        let (mut report, _) = self.streams.remove(&StreamKind::Report).unwrap();
        // The daemon ends both streams even when parsing/initialization failed.
        if code != 0 && report.bytes == 0 {
            return Ok(Terminal::Failed {
                code,
                message: error.ok_or_else(invalid)?,
                accepted: true,
            });
        }
        let bytes = if self.json {
            report.json_len()?
        } else {
            report.bytes
        };
        report.file.rewind()?;
        if code == 0 {
            if error.is_some() {
                return Err(invalid());
            }
            for (kind, (sink, path)) in &self.streams {
                if !sink.complete
                    || (path.is_some() && *kind != StreamKind::Logs && sink.bytes == 0)
                {
                    return Err(invalid());
                }
            }
            if let Err(err) = self.publish() {
                return Ok(Terminal::Failed {
                    code: 1,
                    message: err.to_string(),
                    accepted: true,
                });
            }
        }
        Ok(Terminal::Report {
            file: report.file,
            bytes,
            code,
            error,
        })
    }
}

struct Sink {
    file: NamedTempFile,
    seq: u64,
    bytes: u64,
    hash: Sha256,
    complete: bool,
    newline: bool,
    utf8_tail: [u8; 3],
    utf8_len: usize,
}
impl Sink {
    fn new(target: Option<&Path>) -> io::Result<Self> {
        let file = if let Some(path) = target {
            let dir = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            NamedTempFile::new_in(dir)?
        } else {
            NamedTempFile::new()?
        };
        Ok(Self {
            file,
            seq: 0,
            bytes: 0,
            hash: Sha256::new(),
            complete: false,
            newline: false,
            utf8_tail: [0; 3],
            utf8_len: 0,
        })
    }
    fn append_json(&mut self, seq: u64, data: &[u8]) -> io::Result<()> {
        // The newline participates in the digest but not the enclosing JSON.
        let body = data.strip_suffix(b"\n").unwrap_or(data);
        if self.newline
            || (seq == 0 && !body.starts_with(b"{"))
            || body.contains(&b'\n')
            || body.contains(&b'\r')
        {
            return Err(invalid());
        }
        self.validate_utf8(data)?;
        self.append(seq, data)?;
        self.newline = body.len() < data.len();
        Ok(())
    }
    // IgnoredAny skips string contents, so validate their encoding as the
    // bytes arrive. Only the unfinished code point can span two chunks.
    fn validate_utf8(&mut self, mut data: &[u8]) -> io::Result<()> {
        if self.utf8_len != 0 {
            let n = self.utf8_len;
            let take = data.len().min(4 - n);
            let mut prefix = [0; 4];
            prefix[..n].copy_from_slice(&self.utf8_tail[..n]);
            prefix[n..n + take].copy_from_slice(&data[..take]);
            let prefix = &prefix[..n + take];
            let consumed = match std::str::from_utf8(prefix) {
                Ok(_) => take,
                // The buffer may contain the start of the next character.
                Err(e) if e.valid_up_to() > 0 => e.valid_up_to() - n,
                Err(e) if e.error_len().is_some() => return Err(invalid()),
                Err(_) => {
                    self.utf8_tail[..prefix.len()].copy_from_slice(prefix);
                    self.utf8_len = prefix.len();
                    return Ok(());
                }
            };
            self.utf8_len = 0;
            data = &data[consumed..];
        }
        if let Err(e) = std::str::from_utf8(data) {
            if e.error_len().is_some() {
                return Err(invalid());
            }
            let tail = &data[e.valid_up_to()..];
            self.utf8_tail[..tail.len()].copy_from_slice(tail);
            self.utf8_len = tail.len();
        }
        Ok(())
    }

    fn json_len(&mut self) -> io::Result<u64> {
        // A valid checksum alone does not imply valid JSON. Discard the tokens
        // without allocating a report DOM, before publishing files or stdout.
        self.file.rewind()?;
        serde_json::from_reader::<_, serde::de::IgnoredAny>(io::BufReader::new(&mut self.file))
            .map_err(|_| invalid())?;
        Ok(self.bytes - u64::from(self.newline))
    }
    fn append(&mut self, seq: u64, data: &[u8]) -> io::Result<()> {
        if self.complete || seq != self.seq || data.is_empty() || data.len() > CHUNK_BYTES {
            return Err(invalid());
        }
        self.file.write_all(data)?;
        self.hash.update(data);
        self.bytes += data.len() as u64;
        self.seq += 1;
        Ok(())
    }
    fn verify(&mut self, seq: u64, bytes: u64, digest: &str) -> io::Result<()> {
        if self.complete
            || self.utf8_len != 0
            || seq != self.seq
            || bytes != self.bytes
            || format!("{:x}", self.hash.clone().finalize()) != digest
        {
            return Err(invalid());
        }
        self.file.flush()?;
        self.complete = true;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_a_second_line_and_invalid_json_before_publication() {
        let mut report = Sink::new(None).unwrap();
        assert!(report.append_json(0, b"{}\n{}").is_err());
        report.append_json(0, b"{").unwrap();
        report.append_json(1, b"\n").unwrap();
        assert!(report.append_json(2, b"}").is_err());
        assert!(report.json_len().is_err());
    }

    #[test]
    fn truncated_utf8_is_rejected_at_end() {
        // A truncated character must fail at End, independently of JSON syntax.
        let mut sink = Sink::new(None).unwrap();
        let data = b"{\"\xf0\x9f\x98";
        sink.append_json(0, data).unwrap();
        assert!(
            sink.verify(1, data.len() as u64, &format!("{:x}", Sha256::digest(data)))
                .is_err()
        );
    }
    #[test]
    fn truncated_or_reordered_exports_do_not_replace_the_destination() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trades.csv");
        std::fs::write(&path, "previous").unwrap();
        let mut sink = Sink::new(Some(&path)).unwrap();
        assert!(sink.append(1, b"new").is_err());
        sink.append(0, b"new").unwrap();
        assert!(sink.append(0, b"new").is_err());
        assert!(sink.verify(1, 3, "wrong").is_err());
        drop(sink);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "previous");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
