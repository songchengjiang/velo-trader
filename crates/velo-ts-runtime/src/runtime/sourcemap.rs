// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host-only source maps. Successful module evaluation and callbacks never
//! read or decode the map. Invalid debugging information cannot hide the error.
use oxc_sourcemap::SourceMap;
use std::{fs::File, io::Read, path::PathBuf, sync::OnceLock};
use velo_strategy_bundler::MAX_MAP_BYTES;

pub(super) struct LazyMap {
    path: PathBuf,
    parsed: OnceLock<Option<SourceMap>>,
}

impl LazyMap {
    pub(super) fn inline(source: &str) -> Result<Self, String> {
        let map = SourceMap::from_json_string(source).map_err(|e| e.to_string())?;
        Ok(Self {
            path: PathBuf::new(),
            parsed: OnceLock::from(Some(map)),
        })
    }

    pub fn new(path: PathBuf) -> Result<Self, String> {
        if path.metadata().map_err(|e| e.to_string())?.len() > MAX_MAP_BYTES as u64 {
            return Err("SourceMap exceeds 8 MiB".into());
        }
        Ok(Self {
            path,
            parsed: OnceLock::new(),
        })
    }

    fn load(&self) -> Option<SourceMap> {
        let mut text = String::new();
        File::open(&self.path)
            .ok()?
            .take(MAX_MAP_BYTES as u64 + 1)
            .read_to_string(&mut text)
            .ok()?;
        if text.len() > MAX_MAP_BYTES {
            return None;
        }
        SourceMap::from_json_string(&text).ok()
    }

    pub fn format(&self, error: String) -> String {
        const PREFIX: &str = "velo:strategy.ts:";
        if !error.contains(PREFIX) {
            return error;
        }
        let Some(map) = self.parsed.get_or_init(|| self.load()) else {
            return error;
        };
        let table = map.generate_lookup_table();
        let mut result = String::new();
        let mut first = None;
        let mut rest = error.as_str();
        while let Some((head, tail)) = rest.split_once(PREFIX) {
            result.push_str(head);
            let mapped = (|| {
                let (line, tail) = tail.split_once(':')?;
                let n = tail.bytes().take_while(u8::is_ascii_digit).count();
                let l = line.parse::<u32>().ok()?.checked_sub(1)?;
                let c = tail[..n].parse::<u32>().ok()?.checked_sub(1)?;
                let token = map.lookup_source_view_token(&table, l, c)?;
                let pos = format!(
                    "{}:{}:{}",
                    token.get_source()?,
                    token.get_src_line().checked_add(1)?,
                    token.get_src_col().checked_add(1)?
                );
                Some((pos, &tail[n..]))
            })();
            if let Some((pos, next)) = mapped {
                result.push_str(&pos);
                first.get_or_insert(pos);
                rest = next;
            } else {
                result.push_str(PREFIX);
                rest = tail;
            }
        }
        result.push_str(rest);
        if let Some(pos) = first {
            format!("{pos}: {result}")
        } else {
            error
        }
    }

    #[cfg(test)]
    pub fn parsed(&self) -> bool {
        self.parsed.get().is_some()
    }
}
