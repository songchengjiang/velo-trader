// Copyright (C) 2026 Velo contributors.
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Audit index intervals without loading Parquet or changing published metadata.

use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct UnreportedGap<S> {
    pub source: S,
    pub from: u64,
    pub to: u64,
}

/// Find holes strictly between shards of the same stream. Only an open gap
/// explains absent data. A healed interval must have actual shard coverage.
pub fn unreported_gaps<S: Copy + Ord>(
    market_shards: impl Iterator<Item = (S, u64, u64)>,
    open_gaps: impl Iterator<Item = (u64, u64)> + Clone,
) -> Vec<UnreportedGap<S>> {
    let mut streams = BTreeMap::<S, Vec<(u64, u64)>>::new();
    for (source, from, to) in market_shards {
        if from < to {
            streams.entry(source).or_default().push((from, to));
        }
    }
    let mut holes = Vec::new();
    for (source, mut intervals) in streams {
        // Don't infer leading/trailing gaps from funding or retention bounds.
        let mut cursor = intervals.iter().map(|r| r.0).min().unwrap();
        let end = intervals.iter().map(|r| r.1).max().unwrap();
        intervals.extend(
            open_gaps
                .clone()
                .filter(|&(from, to)| from < to && from < end && to > cursor),
        );
        intervals.sort_unstable();
        for (from, to) in intervals {
            if cursor < from {
                holes.push(UnreportedGap {
                    source,
                    from: cursor,
                    to: from,
                });
            }
            cursor = cursor.max(to);
        }
    }
    holes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subtracts_unsorted_overlapping_and_split_gaps_per_stream() {
        let shards = [
            ('L', 50, 60),
            ('T', 10, 20),
            ('L', 0, 10),
            ('T', 40, 50),
            ('L', 10, 15),
        ];
        let gaps = [(35, 40), (20, 25), (25, 30), (24, 28), (60, 90), (0, 1)];
        let holes = unreported_gaps(shards.into_iter(), gaps.into_iter());
        let triples: Vec<_> = holes.iter().map(|h| (h.source, h.from, h.to)).collect();
        assert_eq!(
            triples,
            [('L', 15, 20), ('L', 30, 35), ('L', 40, 50), ('T', 30, 35)]
        );
    }
}
