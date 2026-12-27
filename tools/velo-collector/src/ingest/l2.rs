//! Hyperliquid compact `l2` (~2 Hz / 500 ms) order book reconstruction.
//!
//! Mirrors Hyperliquid's web `l2` protocol: an initial full snapshot (`s`) followed by
//! base64+raw-deflate compressed (`c`) or plain JSON (`u`) indexed level updates.

use std::io::Read;

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::read::DeflateDecoder;
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::validate::{RawBook, RawLevel, parse_plain_decimal};

const MAX_DECODED_BYTES: usize = 1_048_576;

#[derive(Clone, Debug)]
struct CompactLevel {
    px: Decimal,
    px_raw: String,
    sz_raw: String,
}

#[derive(Clone, Debug)]
pub struct CompactBook {
    coin: String,
    time: i64,
    levels: [Vec<CompactLevel>; 2], // [bids descending, asks ascending]
}

#[derive(Clone, Debug, Deserialize)]
pub struct CompactLevelUpdate {
    #[serde(rename = "p")]
    pub px: String,
    #[serde(rename = "s")]
    pub sz: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CompactBookUpdate {
    #[serde(rename = "c")]
    pub coin: String,
    #[serde(rename = "t")]
    pub time: i64,
    #[serde(rename = "l")]
    pub levels: [Vec<CompactLevelUpdate>; 2],
    #[serde(rename = "r")]
    pub removed: [Vec<usize>; 2],
}

#[derive(Debug)]
pub enum CompactBookFrame {
    Snapshot(RawBook),
    Update(CompactBookUpdate),
}

pub fn decode_compact_frame(data: &serde_json::Value) -> Result<CompactBookFrame> {
    if let Some(s) = data.get("s") {
        let raw: RawBook =
            serde_json::from_value(s.clone()).context("invalid compact l2 snapshot")?;
        return Ok(CompactBookFrame::Snapshot(raw));
    }
    if let Some(c) = data.get("c").and_then(|v| v.as_str()) {
        return Ok(CompactBookFrame::Update(decode_compressed_update(c)?));
    }
    if let Some(u) = data.get("u") {
        let upd: CompactBookUpdate =
            serde_json::from_value(u.clone()).context("invalid compact l2 update")?;
        return Ok(CompactBookFrame::Update(upd));
    }
    bail!("expected compact l2 snapshot (`s`) or update (`c`/`u`)");
}

pub fn decode_compressed_update(encoded: &str) -> Result<CompactBookUpdate> {
    ensure!(
        encoded.len() <= MAX_DECODED_BYTES,
        "compact l2 payload exceeds size limit"
    );
    let compressed = STANDARD
        .decode(encoded)
        .context("invalid base64 in compact l2 update")?;
    let mut decoder =
        DeflateDecoder::new(compressed.as_slice()).take((MAX_DECODED_BYTES + 1) as u64);
    let mut decoded = Vec::new();
    decoder
        .read_to_end(&mut decoded)
        .context("failed to inflate compact l2 update")?;
    ensure!(
        decoded.len() <= MAX_DECODED_BYTES,
        "inflated compact l2 update exceeds size limit"
    );
    serde_json::from_slice(&decoded).context("invalid JSON inside inflated compact l2 update")
}

impl CompactBook {
    pub fn from_snapshot(raw: RawBook) -> Result<Self> {
        ensure!(
            raw.levels.len() == 2,
            "compact l2 snapshot must have 2 sides"
        );
        let mut sides: [Vec<CompactLevel>; 2] = [Vec::new(), Vec::new()];
        for (side_idx, src) in raw.levels.into_iter().enumerate() {
            let mut out = Vec::with_capacity(src.len());
            for lvl in src {
                let px = parse_plain_decimal(&lvl.px)?;
                // Validate size text is a plain decimal early so malformed snapshots fail fast.
                let _ = parse_plain_decimal(&lvl.sz)?;
                out.push(CompactLevel {
                    px,
                    px_raw: lvl.px,
                    sz_raw: lvl.sz,
                });
            }
            out.sort_unstable_by(|a, b| {
                if side_idx == 0 {
                    b.px.cmp(&a.px)
                } else {
                    a.px.cmp(&b.px)
                }
            });
            sides[side_idx] = out;
        }
        Ok(Self {
            coin: raw.coin,
            time: raw.time,
            levels: sides,
        })
    }

    pub fn apply(&mut self, update: CompactBookUpdate) -> Result<()> {
        ensure!(
            update.coin == self.coin,
            "compact l2 coin mismatch (`{}` != `{}`)",
            update.coin,
            self.coin
        );
        ensure!(
            update.time >= self.time,
            "compact l2 timestamp regressed ({} < {})",
            update.time,
            self.time
        );

        // Validate all removal indices and upsert decimals BEFORE mutating either side.
        for (levels, indices) in self.levels.iter().zip(&update.removed) {
            ensure!(
                indices.iter().all(|&idx| idx < levels.len()),
                "compact l2 removal index exceeds preceding side length"
            );
        }
        let mut parsed_upserts: [Vec<CompactLevel>; 2] = [Vec::new(), Vec::new()];
        for (side_idx, side_upserts) in update.levels.into_iter().enumerate() {
            let mut out = Vec::with_capacity(side_upserts.len());
            for lvl in side_upserts {
                let px = parse_plain_decimal(&lvl.px)?;
                let _ = parse_plain_decimal(&lvl.sz)?;
                out.push(CompactLevel {
                    px,
                    px_raw: lvl.px,
                    sz_raw: lvl.sz,
                });
            }
            parsed_upserts[side_idx] = out;
        }

        for (side_idx, ((levels, mut indices), upserts)) in self
            .levels
            .iter_mut()
            .zip(update.removed)
            .zip(parsed_upserts)
            .enumerate()
        {
            if !indices.is_empty() {
                indices.sort_unstable();
                indices.dedup();
                let mut removals = indices.into_iter().peekable();
                let mut index = 0usize;
                levels.retain(|_| {
                    let keep = removals.next_if_eq(&index).is_none();
                    index += 1;
                    keep
                });
            }

            for next in upserts {
                let pos = levels.binary_search_by(|entry| {
                    if side_idx == 0 {
                        next.px.cmp(&entry.px)
                    } else {
                        entry.px.cmp(&next.px)
                    }
                });
                match pos {
                    Ok(i) => levels[i] = next,
                    Err(i) => levels.insert(i, next),
                }
            }
        }

        self.time = update.time;
        Ok(())
    }

    /// Materializes a full `RawBook` (with `n = 0`, as compact updates omit order counts).
    pub fn to_raw_book(&self) -> RawBook {
        let to_side = |src: &[CompactLevel]| -> Vec<RawLevel> {
            src.iter()
                .map(|l| RawLevel {
                    px: l.px_raw.clone(),
                    sz: l.sz_raw.clone(),
                    n: 0,
                })
                .collect()
        };
        RawBook {
            coin: self.coin.clone(),
            time: self.time,
            levels: vec![to_side(&self.levels[0]), to_side(&self.levels[1])],
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::{Compression, write::DeflateEncoder};

    use super::*;

    fn sample_snapshot() -> RawBook {
        serde_json::from_str(
            r#"{
                "coin": "BTC",
                "time": 1704083260000,
                "levels": [
                    [{"px":"100","sz":"1","n":5},{"px":"99","sz":"2","n":4},{"px":"98","sz":"3","n":3}],
                    [{"px":"101","sz":"1","n":5},{"px":"102","sz":"2","n":4},{"px":"103","sz":"3","n":3}]
                ]
            }"#,
        )
        .unwrap()
    }

    #[test]
    fn applies_removals_and_upserts_matching_hyperliquid_web_reducer() {
        let mut book = CompactBook::from_snapshot(sample_snapshot()).unwrap();
        let upd: CompactBookUpdate = serde_json::from_str(
            r#"{
                "c":"BTC","t":1704083260500,
                "r":[[1],[0,1]],
                "l":[[{"p":"101","s":"4"},{"p":"100","s":"7"}],[{"p":"102","s":"8"}]]
            }"#,
        )
        .unwrap();
        book.apply(upd).unwrap();
        let raw = book.to_raw_book();
        assert_eq!(raw.time, 1_704_083_260_500);
        let bids: Vec<(&str, &str)> = raw.levels[0]
            .iter()
            .map(|l| (l.px.as_str(), l.sz.as_str()))
            .collect();
        let asks: Vec<(&str, &str)> = raw.levels[1]
            .iter()
            .map(|l| (l.px.as_str(), l.sz.as_str()))
            .collect();
        assert_eq!(bids, [("101", "4"), ("100", "7"), ("98", "3")]);
        assert_eq!(asks, [("102", "8"), ("103", "3")]);
        assert!(raw.levels.iter().flatten().all(|l| l.n == 0));
    }

    #[test]
    fn bad_removal_index_leaves_book_untouched() {
        let mut book = CompactBook::from_snapshot(sample_snapshot()).unwrap();
        let before = book.to_raw_book();
        let bad: CompactBookUpdate =
            serde_json::from_str(r#"{"c":"BTC","t":1704083260500,"r":[[0],[3]],"l":[[],[]]}"#)
                .unwrap();
        assert!(book.apply(bad).is_err());
        assert_eq!(book.to_raw_book().levels[0].len(), before.levels[0].len());
        assert_eq!(book.to_raw_book().levels[1].len(), before.levels[1].len());
    }

    #[test]
    fn decodes_base64_deflate_and_rejects_oversized_bomb() {
        let payload = br#"{"c":"BTC","t":1704083260500,"r":[[0],[]],"l":[[],[]]}"#;
        let mut enc = DeflateEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(payload).unwrap();
        let b64 = STANDARD.encode(enc.finish().unwrap());
        let upd = decode_compressed_update(&b64).unwrap();
        assert_eq!(upd.coin, "BTC");
        assert_eq!(upd.time, 1_704_083_260_500);

        let mut bomb = DeflateEncoder::new(Vec::new(), Compression::fast());
        bomb.write_all(&vec![b' '; MAX_DECODED_BYTES + 1]).unwrap();
        let bomb_b64 = STANDARD.encode(bomb.finish().unwrap());
        assert!(decode_compressed_update(&bomb_b64).is_err());
    }
}
