//! Demand-driven, read-only account projection per strategy run. Never substitute
//! a newer projection for an older frame. Keep two revisions and bound memory.
use super::registry::SupervisorBackend;
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, atomic::AtomicU64},
};
use velo_command::strategy::StrategyQuery;

const MAX_ENTRIES: usize = 16;
const MAX_BYTES: usize = 256 * 1024;

#[derive(Clone)]
pub(super) struct Source {
    revision: Arc<AtomicU64>,
    generation: Option<u64>,
}
impl PartialEq for Source {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.revision, &other.revision) && self.generation == other.generation
    }
}
impl Source {
    pub(super) fn current(backend: &SupervisorBackend) -> Option<Self> {
        let SupervisorBackend::Live { state, .. } = backend else {
            return None;
        };
        let slot = state.borrow();
        let ctx = &slot.ctx;
        ctx.require_current_account().ok()?;
        Some(Self {
            revision: ctx.state_version(),
            generation: ctx
                .venue
                .connection_gate
                .as_ref()
                .map(|g| g.state().generation),
        })
    }
}

struct Entry {
    version: u64,
    query: StrategyQuery,
    data: Value,
    size: usize,
}

#[derive(Default)]
pub(super) struct AccountSnapshots {
    source: Option<Source>,
    entries: VecDeque<Entry>,
    bytes: usize,
    // Warm at most one previously missed projection on the next current frame.
    pub(super) retry: Option<StrategyQuery>,
}

impl AccountSnapshots {
    pub(super) fn supports(query: &StrategyQuery) -> bool {
        matches!(
            query,
            StrategyQuery::Balance { .. }
                | StrategyQuery::Positions { .. }
                | StrategyQuery::Orders { .. }
                | StrategyQuery::Order { .. }
                | StrategyQuery::Risk
        )
    }

    pub(super) fn get(
        &self,
        source: &Source,
        version: u64,
        query: &StrategyQuery,
    ) -> Option<Value> {
        if self.source.as_ref() != Some(source) {
            return None;
        }
        self.entries
            .iter()
            .rev()
            .find(|e| e.version == version && &e.query == query)
            .map(|e| e.data.clone())
    }

    pub(super) fn insert(
        &mut self,
        source: Source,
        version: u64,
        query: StrategyQuery,
        data: &Value,
    ) {
        if self.source.as_ref() != Some(&source) {
            self.entries.clear();
            self.bytes = 0;
            self.source = Some(source);
        }
        // Do not retain oversized histories or allocate a second JSON buffer.
        let mut budget = ByteBudget(MAX_BYTES);
        if serde_json::to_writer(&mut budget, &(&query, data)).is_err() {
            return;
        }
        let size = MAX_BYTES - budget.0;
        while self.entries.len() >= MAX_ENTRIES
            || self.bytes + size > MAX_BYTES
            || self
                .entries
                .front()
                .is_some_and(|e| e.version.saturating_add(1) < version)
        {
            self.bytes -= self.entries.pop_front().unwrap().size;
        }
        self.bytes += size;
        self.entries.push_back(Entry {
            version,
            query,
            data: data.clone(),
            size,
        });
    }
}

struct ByteBudget(usize);
impl std::io::Write for ByteBudget {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or(std::io::ErrorKind::WriteZero)?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_exact_account_version_scope_and_connection_can_read_a_snapshot() {
        let mut cache = AccountSnapshots::default();
        let src = Source {
            revision: Arc::default(),
            generation: Some(2),
        };
        let q = StrategyQuery::Positions { instrument: None };
        cache.insert(src.clone(), 7, q.clone(), &json!([7]));
        cache.insert(src.clone(), 8, q.clone(), &json!([8]));
        assert_eq!(cache.get(&src, 7, &q), Some(json!([7])));
        assert_eq!(cache.get(&src, 9, &q), None);
        assert_eq!(
            cache.get(
                &src,
                7,
                &StrategyQuery::Positions {
                    instrument: Some("BTC".into())
                }
            ),
            None
        );
        let other = Source {
            generation: Some(3),
            ..src.clone()
        };
        assert_eq!(cache.get(&other, 7, &q), None);
        let other = Source {
            revision: Arc::default(),
            ..src.clone()
        };
        assert_eq!(cache.get(&other, 7, &q), None);
        cache.insert(src.clone(), 9, q.clone(), &json!([9]));
        assert_eq!(cache.get(&src, 7, &q), None);
        cache.insert(src.clone(), 10, q.clone(), &json!("x".repeat(MAX_BYTES)));
        assert_eq!(cache.get(&src, 10, &q), None);
        assert!(cache.bytes <= MAX_BYTES);
    }
}
