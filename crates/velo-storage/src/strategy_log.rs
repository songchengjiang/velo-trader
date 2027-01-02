//! Private per-run JSONL, written off the strategy thread. Each producer owns
//! one sender. Closing it drains the queue before retention is applied.
use crate::run_history::MAX_FINISHED_RUNS;
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    io::{self, BufRead, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, SyncSender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use velo_command::{
    command::StratCmd,
    data_dir::{
        DEFAULT_LOG_ROTATE_BYTES, current_ipc_namespace, ensure_private_dir, is_link,
        open_private_append, read_private_file, rotate_log_if_needed, rotated_log_path,
        velo_data_dir,
    },
    ipc::namespace_hash,
    protocol::Environment,
    strategy::StrategyState,
    strategy_log::{LogSource, StrategyLogEntry as Entry, StrategyLogPage},
};

type Row = Arc<Entry>;
static ACTIVE: LazyLock<Mutex<HashSet<PathBuf>>> = LazyLock::new(Default::default);

pub fn directory(env: Environment) -> io::Result<PathBuf> {
    let suffix = current_ipc_namespace()?
        .filter(|v| !v.is_empty())
        .map(|s| namespace_hash(&s).map(|h| format!(".{h}")))
        .transpose()?
        .unwrap_or_default();
    Ok(std::path::absolute(velo_data_dir()?)?
        .join("logs/strategies")
        .join(format!("{env}{suffix}")))
}

fn check_dir(dir: &Path, create: bool) -> io::Result<()> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
    let strategies = dir.parent().ok_or_else(invalid)?;
    let logs = strategies.parent().ok_or_else(invalid)?;
    let root = logs.parent().ok_or_else(invalid)?;
    if strategies.file_name() != Some("strategies".as_ref())
        || logs.file_name() != Some("logs".as_ref())
    {
        return Err(invalid());
    }
    for p in [root, logs, strategies, dir] {
        if create && (p != root || !p.try_exists()?) {
            ensure_private_dir(p)?;
        }
        let m = fs::symlink_metadata(p)?;
        if is_link(&m) || !m.is_dir() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    Ok(())
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 80
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

// Retention may unlink an entry between enumeration, validation and open.
// On Windows a pending deletion can briefly deny access. On Unix opening
// just before unlink can also trip read_private_file's link-count check.
fn if_present<T>(path: &Path, result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            // While deletion is pending, Windows can still return metadata
            // for a name it refuses to open or delete. Only NotFound confirms
            // removal. Never repeat a delete or suppress persistent denial.
            for delay in [0, 1, 2, 4, 8, 16] {
                if delay > 0 {
                    thread::sleep(Duration::from_millis(delay));
                }
                if matches!(fs::symlink_metadata(path), Err(m) if m.kind() == io::ErrorKind::NotFound)
                {
                    return Ok(None);
                }
                if !cfg!(windows) || e.raw_os_error() != Some(5) {
                    break;
                }
            }
            Err(e)
        }
        Err(e) => Err(e),
    }
}

fn open_log(path: &Path) -> io::Result<Option<File>> {
    if_present(path, read_private_file(path))
}

fn files(dir: &Path) -> io::Result<Vec<PathBuf>> {
    check_dir(dir, false)?;
    let mut files = Vec::new();
    for item in fs::read_dir(dir)? {
        let path = match item {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            other => other?.path(),
        };
        if path.extension().is_some_and(|e| e == "jsonl")
            && path
                .file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(valid_id)
        {
            let Some(m) = if_present(&path, fs::symlink_metadata(&path))? else {
                continue;
            };
            if is_link(&m) || !m.is_file() {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            files.push((m.modified()?, path));
        }
    }
    files.sort_unstable_by(|a, b| b.cmp(a));
    Ok(files.into_iter().map(|(_, p)| p).collect())
}

fn prune(dir: &Path, active: &HashSet<PathBuf>) -> io::Result<()> {
    for p in files(dir)?
        .into_iter()
        .filter(|p| !active.contains(p))
        .skip(MAX_FINISHED_RUNS)
    {
        let backup = rotated_log_path(&p);
        if open_log(&backup)?.is_some() {
            if_present(&backup, fs::remove_file(&backup))?;
        }
        if_present(&p, fs::remove_file(&p))?;
    }
    Ok(())
}

struct Output {
    file: BufWriter<File>,
    len: u64,
}
impl Output {
    fn open(path: &Path) -> io::Result<Self> {
        let file = open_private_append(path)?;
        Ok(Self {
            len: file.metadata()?.len(),
            file: BufWriter::with_capacity(65536, file),
        })
    }
    fn append(&mut self, path: &Path, entry: &Entry) -> io::Result<()> {
        let mut bytes = serde_json::to_vec(entry)?;
        bytes.push(b'\n');
        let n = bytes.len() as u64;
        if self.len + n > DEFAULT_LOG_ROTATE_BYTES {
            self.file.flush()?;
            check_dir(path.parent().unwrap(), false)?;
            rotate_log_if_needed(path, DEFAULT_LOG_ROTATE_BYTES - n)?;
            *self = Self::open(path)?;
        }
        self.file.write_all(&bytes)?;
        self.len += n;
        Ok(())
    }
}

pub struct LogWriter {
    tx: SyncSender<Row>,
    pub dropped_count: Arc<AtomicU64>,
}

impl LogWriter {
    pub fn start(dir: PathBuf, id: &str) -> io::Result<(Self, JoinHandle<()>)> {
        if !valid_id(id) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let path = dir.join(format!("{id}.jsonl"));
        let (tx, rx) = mpsc::sync_channel::<Row>(4096);
        let dropped_count = Arc::new(AtomicU64::default());
        let dropped = dropped_count.clone();
        let handle = thread::Builder::new()
            .name("strategy-log".into())
            .spawn(move || {
                ACTIVE.lock().unwrap().insert(path.clone());
                let write = || -> io::Result<()> {
                    check_dir(&dir, true)?;
                    let mut output = Output::open(&path)?;
                    let mut flush = Instant::now();
                    loop {
                        match rx.recv_timeout(Duration::from_millis(100)) {
                            Ok(row) => {
                                output.append(&path, &row)?;
                                if flush.elapsed() < Duration::from_millis(100) {
                                    continue;
                                }
                            }
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            Err(mpsc::RecvTimeoutError::Timeout) => {}
                        }
                        output.file.flush()?;
                        flush = Instant::now();
                    }
                    output.file.flush()
                };
                if let Err(e) = write() {
                    eprintln!("velod [strategy_log_write_failed]: {e}");
                    dropped.fetch_add(1, Ordering::Relaxed);
                    for _ in rx {
                        dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
                let mut active = ACTIVE.lock().unwrap();
                active.remove(&path);
                if let Err(e) = prune(&dir, &active) {
                    eprintln!("velod [strategy_log_prune_failed]: {e}");
                }
            })?;
        Ok((Self { tx, dropped_count }, handle))
    }
    pub fn record(&self, entry: Row) {
        if self.tx.try_send(entry).is_err() {
            self.dropped_count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A ring snapshot is immutable and contains no writer or registry locks.
#[derive(Default)]
pub struct Snapshot {
    pub path: Option<PathBuf>,
    pub run_id: String,
    pub state: Option<StrategyState>,
    pub dropped: u64,
    pub evicted: u64,
    pub rows: Vec<Row>,
}

fn scan(path: &Path, required: bool, mut visit: impl FnMut(Entry)) -> io::Result<()> {
    check_dir(path.parent().unwrap(), false)?;
    // Open current first: if rotation races us we can deduplicate the overlap.
    let current = open_log(path)?;
    let previous = open_log(&rotated_log_path(path))?;
    if required && current.is_none() && previous.is_none() {
        return Err(io::ErrorKind::NotFound.into());
    }
    for f in [previous, current].into_iter().flatten() {
        if f.metadata()?.len() > DEFAULT_LOG_ROTATE_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut reader = BufReader::new(f);
        let mut buf = Vec::with_capacity(1025);
        loop {
            buf.clear();
            if std::io::Read::take(&mut reader, 1026).read_until(b'\n', &mut buf)? == 0 {
                break;
            }
            if buf.len() > 1025 && !buf.ends_with(b"\n") {
                reader.skip_until(b'\n')?;
                continue;
            }
            if buf.len() <= 1025
                && buf.ends_with(b"\n")
                && let Ok(row) = serde_json::from_slice::<Entry>(&buf)
                && row.v == 1
                && path.file_stem() == Some(row.run_id.as_ref())
            {
                visit(row);
            }
        }
    }
    Ok(())
}

// Only inspect the last complete record for instance selection. A writer
// may be flushing the next line. A valid row plus LF is at most 1025 bytes.
fn latest(mut file: File, run_id: &str) -> io::Result<Option<Entry>> {
    use std::io::{Read, Seek, SeekFrom};
    let offset = file.metadata()?.len().saturating_sub(2050);
    file.seek(SeekFrom::Start(offset))?;
    let mut tail = Vec::with_capacity(2050);
    file.take(2050).read_to_end(&mut tail)?;
    Ok(tail.rsplit(|b| *b == b'\n').skip(1).find_map(|buf| {
        serde_json::from_slice::<Entry>(buf)
            .ok()
            .filter(|r| r.v == 1 && r.run_id == run_id)
    }))
}

fn stored_run(path: PathBuf, name: Option<&str>) -> io::Result<Option<Snapshot>> {
    let run_id = path.file_stem().unwrap().to_string_lossy().into_owned();
    let mut state = None;
    if name != Some("*") {
        let file = match open_log(&path)? {
            Some(file) => Some(file),
            // A direct lookup can land between rotation and reopening.
            None if name.is_none() => open_log(&rotated_log_path(&path))?,
            None => None,
        };
        let Some(file) = file else { return Ok(None) };
        let last = latest(file, &run_id)?;
        if let Some(name) = name
            && last.as_ref().is_none_or(|e| e.strategy != name)
        {
            return Ok(None);
        }
        if let Some(row) = last
            && row.source == LogSource::Runtime
        {
            state = match row.line.msg.as_str() {
                "stopped" => Some(StrategyState::Stopped),
                "faulted" => Some(StrategyState::Faulted),
                _ => None,
            };
        }
    }
    Ok(Some(Snapshot {
        path: Some(path),
        run_id,
        state,
        evicted: u64::MAX,
        ..Default::default()
    }))
}

pub fn offline(dir: &Path, cmd: &StratCmd, scoped: bool) -> io::Result<StrategyLogPage> {
    with_history(dir, cmd, scoped, Vec::new())
}

pub fn with_history(
    dir: &Path,
    cmd: &StratCmd,
    scoped: bool,
    mut runs: Vec<Snapshot>,
) -> io::Result<StrategyLogPage> {
    let StratCmd::Logs { target, .. } = cmd else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    let directory_error = |e: io::Error| {
        io::Error::new(
            e.kind(),
            format!("cannot read stored strategy logs in {}: {e}", dir.display()),
        )
    };
    if !scoped && valid_id(target) {
        check_dir(dir, false).map_err(directory_error)?;
        if let Some(run) = stored_run(dir.join(format!("{target}.jsonl")), None)? {
            return page(cmd, vec![run]);
        }
    }
    if !dir.try_exists()? && target == "*" {
        return page(cmd, runs);
    }
    let memory: std::collections::BTreeSet<_> = runs.iter().map(|r| r.run_id.clone()).collect();
    for path in files(dir).map_err(directory_error)? {
        if path
            .file_stem()
            .and_then(|s| s.to_str())
            .is_some_and(|id| memory.contains(id))
        {
            continue;
        }
        if let Some(run) = stored_run(path, Some(target))? {
            runs.push(run);
        }
    }
    if target != "*" {
        if runs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no stored strategy logs for {target}"),
            ));
        }
        if runs.iter().any(|s| s.state.is_none()) {
            runs.retain(|s| s.state.is_none());
        } else {
            runs.truncate(1);
        }
        if runs.len() > 1 {
            return Err(io::Error::other(format!(
                "ambiguous_strategy_target: specify a run_id: {}",
                runs.iter()
                    .map(|s| s.run_id.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
    }
    page(cmd, runs)
}

/// Bound the merge by tail or page size, including for wildcard history.
/// next_seq acknowledges inspected (also filtered) rows, never unseen matches.
pub fn page(cmd: &StratCmd, runs: Vec<Snapshot>) -> io::Result<StrategyLogPage> {
    let StratCmd::Logs {
        target,
        after_seq,
        tail,
        limit,
        min_level,
        source,
        since_ms,
        grep,
        ..
    } = cmd
    else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    let limit = (*limit).clamp(1, 256) as usize;
    let tail = (*tail).min(10_000) as usize;
    let after = after_seq.unwrap_or_default();
    let first = after_seq.is_none();
    let mut high = after;
    let mut rows = BTreeMap::new();
    let single = runs.first().filter(|_| target != "*");
    let mut result = StrategyLogPage {
        entries: vec![],
        next_seq: after,
        dropped_total: 0,
        has_more: false,
        run_id: single.map(|s| s.run_id.clone()),
        run_state: single.and_then(|s| s.state),
        log_path: single
            .and_then(|s| s.path.as_ref())
            .map(|p| p.display().to_string()),
    };
    let matches = |r: &Entry| {
        r.seq > after
            && r.line.level >= *min_level
            && (*source == LogSource::All || r.source == *source)
            && since_ms.is_none_or(|ms| r.ts_ms >= ms)
            && grep.as_ref().is_none_or(|s| {
                r.line.msg.contains(s)
                    || (!r.line.fields.is_empty()
                        && serde_json::to_string(&r.line.fields).unwrap().contains(s))
            })
    };
    let mut add = |r: Row| {
        high = high.max(r.seq);
        if matches(&r) {
            rows.insert((r.ts_ms, r.seq, r.run_id.clone()), r);
            if first && rows.len() > tail {
                rows.pop_first();
            }
            if !first && rows.len() > limit + 1 {
                rows.pop_last();
            }
        }
    };
    for run in runs {
        result.dropped_total += run.dropped;
        if run.evicted > after
            && let Some(path) = run.path
            && (!first
                || run.evicted == u64::MAX
                || run.rows.iter().filter(|r| matches(r)).take(tail).count() < tail)
        {
            let required = target != "*" && run.evicted == u64::MAX;
            scan(&path, required, |r| {
                if r.seq <= run.evicted {
                    add(Arc::new(r))
                }
            })?;
        }
        for r in run.rows {
            add(r)
        }
    }
    result.has_more = rows.len() > limit;
    result.entries = rows
        .into_values()
        .take(limit)
        .map(Arc::unwrap_or_clone)
        .collect();
    result.next_seq = if result.has_more {
        result.entries.last().unwrap().seq
    } else {
        high
    };
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use velo_command::{
        command::Command,
        strategy_log::{LogLevel, LogLine},
    };
    fn row(n: u64) -> Entry {
        Entry {
            v: 1,
            seq: n,
            ts_ms: 1000 + n,
            run_id: "1-1".into(),
            strategy: "demo".into(),
            source: LogSource::Strategy,
            line: LogLine {
                level: LogLevel::Warn,
                hook: Some("on_quote".into()),
                msg: format!("event{n}"),
                fields: Default::default(),
            },
        }
    }
    fn query(s: &str) -> StratCmd {
        let Command::Strat { cmd } = Command::parse_repl(s).unwrap() else {
            panic!()
        };
        cmd
    }

    fn write_row(path: &Path, entry: &Entry) {
        let mut bytes = serde_json::to_vec(entry).unwrap();
        bytes.push(b'\n');
        fs::write(path, bytes).unwrap();
    }

    #[test]
    fn exact_lookup_checks_only_its_own_files_and_directory() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("logs/strategies/paper");
        check_dir(&dir, true).unwrap();
        let path = dir.join("1-1.jsonl");
        let backup = rotated_log_path(&path);
        let cmd = query("strat logs 1-1 --offline");
        // This entry would fail any directory scan, even a race-free one.
        fs::create_dir(dir.join("bad.jsonl")).unwrap();
        write_row(&backup, &row(1));
        assert_eq!(offline(&dir, &cmd, false).unwrap().entries[0].seq, 1);
        write_row(&path, &row(2));
        let page = offline(&dir, &cmd, false).unwrap();
        assert_eq!(
            page.entries.iter().map(|r| r.seq).collect::<Vec<_>>(),
            [1, 2]
        );
        for target in ["bad", "demo", "*"] {
            assert!(offline(&dir, &query(&format!("strat logs {target}")), false).is_err());
        }
        assert!(offline(&dir, &cmd, true).is_err());
        write_row(&temp.path().join("1-1.jsonl"), &row(3));
        assert!(offline(temp.path(), &cmd, false).is_err());
        fs::remove_file(&backup).unwrap();
        fs::create_dir(&backup).unwrap();
        assert!(offline(&dir, &cmd, false).is_err());
    }

    #[test]
    fn offline_reports_unreadable_logs() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("logs/strategies/paper");
        check_dir(&dir, true).unwrap();
        let path = dir.join("1-1.jsonl");
        write_row(&path, &row(1));
        #[cfg(windows)]
        let _lock = {
            use std::os::windows::fs::OpenOptionsExt;
            File::options()
                .read(true)
                .share_mode(0)
                .open(&path)
                .unwrap()
        };
        #[cfg(unix)]
        fs::hard_link(&path, dir.join("linked")).unwrap();
        for target in ["1-1", "demo", "*"] {
            let cmd = query(&format!("strat logs {target} --offline"));
            let err = offline(&dir, &cmd, false).unwrap_err();
            assert_ne!(err.kind(), io::ErrorKind::NotFound);
        }
    }

    #[test]
    fn concurrent_pruning_preserves_id_name_and_wildcard_reads() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("logs/strategies/paper");
        check_dir(&dir, true).unwrap();
        let path = dir.join("1-1.jsonl");
        write_row(&path, &row(10_000));
        let active = HashSet::from([path]);
        let finish = |n: usize| {
            let id = format!("other-{n}");
            let path = dir.join(format!("{id}.jsonl"));
            let entry = Entry {
                run_id: id,
                strategy: "other".into(),
                ..row(n as u64)
            };
            write_row(&rotated_log_path(&path), &entry);
            write_row(&path, &entry);
        };
        for n in 0..MAX_FINISHED_RUNS {
            finish(n);
        }
        let start = std::sync::Barrier::new(5);
        thread::scope(|s| {
            for target in ["1-1", "demo", "*"] {
                let (dir, start) = (&dir, &start);
                s.spawn(move || {
                    let cmd = query(&format!("strat logs {target} --offline --tail 1"));
                    start.wait();
                    for _ in 0..32 {
                        let page = offline(dir, &cmd, false).unwrap();
                        assert_eq!(page.entries.len(), 1);
                        assert_eq!(page.entries[0].run_id, "1-1");
                    }
                });
            }
            // Two independent pruners can enumerate the same expired files.
            s.spawn(|| {
                start.wait();
                for _ in 0..64 {
                    prune(&dir, &active).unwrap();
                }
            });
            start.wait();
            for n in MAX_FINISHED_RUNS..MAX_FINISHED_RUNS + 64 {
                finish(n);
                prune(&dir, &active).unwrap();
            }
        });
        assert_eq!(files(&dir).unwrap().len(), MAX_FINISHED_RUNS + 1);
    }

    #[test]
    fn rotation_bounds_tail_and_retention_preserves_active() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("logs/strategies/paper");
        check_dir(&dir, true).unwrap();
        let path = dir.join("1-1.jsonl");
        let first = serde_json::to_vec(&row(1)).unwrap();
        // Windows append-only handles cannot resize a file. Prepare the
        // sparse fixture before opening the production writer.
        File::create(&path)
            .unwrap()
            .set_len(DEFAULT_LOG_ROTATE_BYTES - 2 - first.len() as u64)
            .unwrap();
        let mut out = Output::open(&path).unwrap();
        out.file.write_all(b"\n").unwrap();
        out.len += 1;
        out.append(&path, &row(1)).unwrap();
        out.append(&path, &row(2)).unwrap();
        drop(out);
        assert_eq!(
            fs::metadata(rotated_log_path(&path)).unwrap().len(),
            DEFAULT_LOG_ROTATE_BYTES
        );
        assert!(fs::metadata(&path).unwrap().len() <= 1025);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let page = offline(
            &dir,
            &query("strat logs * --level warn --source strategy --grep event --since 1001"),
            false,
        )
        .unwrap();
        assert_eq!(
            page.entries.iter().map(|r| r.seq).collect::<Vec<_>>(),
            [1, 2]
        );
        for n in 2..40 {
            fs::write(dir.join(format!("1-{n}.jsonl")), []).unwrap();
        }
        prune(&dir, &HashSet::from([path.clone()])).unwrap();
        assert!(path.exists());
        assert_eq!(files(&dir).unwrap().len(), MAX_FINISHED_RUNS + 1);
        prune(&dir, &HashSet::new()).unwrap();
        assert_eq!(files(&dir).unwrap().len(), MAX_FINISHED_RUNS);
        assert_eq!(rotated_log_path(&path).exists(), path.exists());
    }
    #[test]
    fn writer_drains_and_full_queue_is_counted() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("logs/strategies/paper");
        assert!(LogWriter::start(dir.clone(), "../no").is_err());
        let (writer, worker) = LogWriter::start(dir.clone(), "1-1").unwrap();
        for i in 1..=600 {
            writer.record(Arc::new(row(i)))
        }
        drop(writer);
        worker.join().unwrap();
        let mut cmd = query("strat logs 1-1 --tail 550");
        let mut ids = Vec::new();
        loop {
            let p = offline(&dir, &cmd, false).unwrap();
            ids.extend(p.entries.iter().map(|r| r.seq));
            if !p.has_more {
                break;
            }
            if let StratCmd::Logs { after_seq, .. } = &mut cmd {
                *after_seq = Some(p.next_seq);
            }
        }
        assert_eq!(ids, (51..=600).collect::<Vec<_>>());
        let (tx, _rx) = mpsc::sync_channel(1);
        let w = LogWriter {
            tx,
            dropped_count: Arc::default(),
        };
        w.record(Arc::new(row(1)));
        w.record(Arc::new(row(2)));
        assert_eq!(w.dropped_count.load(Ordering::Relaxed), 1);
    }
    #[cfg(unix)]
    #[test]
    fn offline_refuses_linked_files_and_directories() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("logs/strategies/paper");
        check_dir(&dir, true).unwrap();
        symlink(root.path(), dir.join("1-1.jsonl")).unwrap();
        assert!(files(&dir).is_err());
        let alias = dir.with_file_name("redirected");
        symlink(&dir, &alias).unwrap();
        assert!(check_dir(&alias, true).is_err());
    }
}
