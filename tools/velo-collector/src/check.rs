//! `velo-collector check <DIR>` — integrity, Nautilus Parquet schema, continuous segments & gaps.

use std::{
    fs::{self, File},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use serde::Serialize;

use crate::{
    index::{
        ContinuousSegment, DailyIndex, GapEntry, Manifest, ShardSource, derive_continuous_segments,
        sha256_bytes_hex, sha256_file_hex, validate_relative_posix_path,
    },
    schema::{KEY_INSTRUMENT_ID, KEY_TYPE_NAME},
};

#[derive(Debug, Serialize)]
pub struct CheckReport {
    pub valid: bool,
    pub verify_hash: bool,
    pub instruments: Vec<InstrumentCheckReport>,
}

#[derive(Debug, Serialize)]
pub struct InstrumentCheckReport {
    pub instrument_id: String,
    pub sz_decimals: u8,
    pub from: u64,
    pub to: u64,
    pub days: usize,
    pub shards: usize,
    pub continuous_segments: Vec<ContinuousSegment>,
    pub gaps: Vec<GapEntry>,
}

pub fn check_dataset(dir: &Path, verify_hash: bool) -> Result<CheckReport> {
    let manifest_path = dir.join("manifest.json");
    let manifest_bytes = fs::read(&manifest_path)
        .with_context(|| format!("failed to read {}", manifest_path.display()))?;
    let manifest: Manifest = serde_json::from_slice(&manifest_bytes)
        .with_context(|| format!("invalid {}", manifest_path.display()))?;
    ensure!(manifest.version == 1, "expected manifest version 1");

    let mut instruments = Vec::with_capacity(manifest.instruments.len());
    for inst in &manifest.instruments {
        let mut all_shards = Vec::new();
        let mut all_gaps = Vec::new();

        for day in &inst.days {
            let idx_rel = format!("index/{}/{}.json", inst.instrument_id, day.day);
            validate_relative_posix_path(&idx_rel)?;
            let idx_path = dir.join(&idx_rel);
            let idx_bytes = fs::read(&idx_path)
                .with_context(|| format!("missing index {}", idx_path.display()))?;
            if verify_hash {
                let actual = sha256_bytes_hex(&idx_bytes);
                ensure!(
                    actual.eq_ignore_ascii_case(&day.sha256),
                    "index hash mismatch for {idx_rel}: expected {}, got {actual}",
                    day.sha256
                );
            }
            let daily: DailyIndex = serde_json::from_slice(&idx_bytes)
                .with_context(|| format!("invalid index {}", idx_path.display()))?;
            ensure!(
                daily.instrument_id == inst.instrument_id && daily.day == day.day,
                "index header mismatch in {idx_rel}"
            );

            for shard in &daily.shards {
                validate_relative_posix_path(&shard.path)?;
                let shard_path = dir.join(&shard.path);
                ensure!(
                    shard_path.is_file(),
                    "missing shard {}",
                    shard_path.display()
                );
                if verify_hash {
                    let actual = sha256_file_hex(&shard_path)?;
                    ensure!(
                        actual.eq_ignore_ascii_case(&shard.sha256),
                        "shard hash mismatch for {}: expected {}, got {actual}",
                        shard.path,
                        shard.sha256
                    );
                }
                match shard.source {
                    ShardSource::L2Book | ShardSource::Trades => {
                        let f = File::open(&shard_path)?;
                        let meta = ArrowReaderMetadata::load(&f, Default::default())
                            .with_context(|| format!("invalid parquet {}", shard.path))?;
                        let expected_type = match shard.source {
                            ShardSource::L2Book => "OrderBookDepth",
                            ShardSource::Trades => "TradeTick",
                            ShardSource::Funding => unreachable!(),
                        };
                        let sm = meta.schema().metadata();
                        ensure!(
                            sm.get(KEY_TYPE_NAME).map(String::as_str) == Some(expected_type),
                            "unexpected parquet type_name in {} (expected {expected_type})",
                            shard.path
                        );
                        ensure!(
                            sm.get(KEY_INSTRUMENT_ID).map(String::as_str)
                                == Some(inst.instrument_id.as_str()),
                            "unexpected parquet instrument_id in {}",
                            shard.path
                        );
                        if shard.source == ShardSource::L2Book {
                            let total_rows: i64 = meta
                                .metadata()
                                .row_groups()
                                .iter()
                                .map(|rg| rg.num_rows())
                                .sum();
                            ensure!(total_rows > 0, "empty L2 parquet shard {}", shard.path);
                        }
                    }
                    ShardSource::Funding => {
                        let raw = fs::read(&shard_path)?;
                        let coin = crate::validate::coin_from_instrument_id(&inst.instrument_id)?;
                        ensure!(
                            crate::validate::validate_funding_history_bytes(
                                &raw, coin, shard.from
                            )?,
                            "empty funding shard {}",
                            shard.path
                        );
                    }
                }
            }
            all_shards.extend(daily.shards);
            all_gaps.extend(daily.gaps);
        }

        let segments = derive_continuous_segments(&all_shards);
        instruments.push(InstrumentCheckReport {
            instrument_id: inst.instrument_id.clone(),
            sz_decimals: inst.sz_decimals,
            from: inst.from,
            to: inst.to,
            days: inst.days.len(),
            shards: all_shards.len(),
            continuous_segments: segments,
            gaps: all_gaps,
        });
    }

    Ok(CheckReport {
        valid: true,
        verify_hash,
        instruments,
    })
}
