// SPDX-License-Identifier: LGPL-3.0-or-later
use std::io;
use tokio::runtime::Builder;

// Keep one Tokio runtime for this command. Each request creates and drops its
// own guarded V8 isolate before replying, including after a timeout or OOM.
pub fn run(stream: bool) -> io::Result<()> {
    use std::io::{BufRead, Read, Write};
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let mut stdin = io::stdin().lock();
    let mut stdout = io::stdout().lock();
    if !stream {
        let mut bytes = Vec::new();
        stdin.take((32 << 20) + 1).read_to_end(&mut bytes)?;
        if bytes.len() > 32 << 20 {
            return Err(io::Error::other("oversized strategy test input"));
        }
        let input = serde_json::from_slice(&bytes)?;
        let results = runtime
            .block_on(velo_ts_runtime::runtime::testing::run(input))
            .map_err(io::Error::other)?;
        return writeln!(stdout, "{}", serde_json::json!(results));
    }
    loop {
        let mut line = Vec::new();
        if stdin.by_ref().take(32 << 20).read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        if line.last() != Some(&b'\n') {
            return Err(io::Error::other(
                "oversized or truncated strategy test input",
            ));
        }
        let input = serde_json::from_slice(&line)?;
        let result = runtime.block_on(velo_ts_runtime::runtime::testing::run(input));
        serde_json::to_writer(&mut stdout, &result)?;
        writeln!(stdout)?;
        stdout.flush()?;
    }
}
