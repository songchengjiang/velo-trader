//! Pure integer-step order slicing and deterministic regular/irregular schedule planning.

use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::prng::SplitMix64;

/// Validation error returned by pure slicing and smart-order state-machine constructors.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum SmartOrderError {
    #[error("total quantity must be positive, got {0}")]
    NonPositiveQuantity(Decimal),
    #[error("size increment must be positive, got {0}")]
    NonPositiveSizeIncrement(Decimal),
    #[error("price increment must be positive, got {0}")]
    NonPositivePriceIncrement(Decimal),
    #[error("price bound must be positive, got {0}")]
    NonPositivePriceBound(Decimal),
    #[error("slice count must be at least 1")]
    ZeroSlices,
    #[error("quantity {qty} is not an exact integer multiple of size increment {size_increment}")]
    QuantityNotMultipleOfStep {
        qty: Decimal,
        size_increment: Decimal,
    },
    #[error(
        "quantity has only {total_steps} step(s), which cannot be split into {slices} non-zero slices"
    )]
    InsufficientStepsForSlices { total_steps: u64, slices: u32 },
    #[error("duration must be positive for LocalTwap")]
    NonPositiveDuration,
    #[error("numeric overflow while computing smart-order schedule")]
    Overflow,
}

/// Planned slice quantity paired with its deterministic scheduled timestamp offset (ms from start).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedSlice {
    pub slice_index: u32,
    pub qty: Decimal,
    pub offset_ms: u64,
}

/// Converts `qty` into exact integer lot steps of `size_increment`.
///
/// Fails closed if `qty <= 0`, `size_increment <= 0`, `qty` is not an exact multiple of
/// `size_increment`, or the integer step count overflows `u64`.
pub fn exact_integer_steps(qty: Decimal, size_increment: Decimal) -> Result<u64, SmartOrderError> {
    if qty <= Decimal::ZERO {
        return Err(SmartOrderError::NonPositiveQuantity(qty));
    }
    if size_increment <= Decimal::ZERO {
        return Err(SmartOrderError::NonPositiveSizeIncrement(size_increment));
    }
    let ratio = qty
        .checked_div(size_increment)
        .ok_or(SmartOrderError::Overflow)?;
    let steps_dec = ratio.trunc();
    let reconstructed = steps_dec
        .checked_mul(size_increment)
        .ok_or(SmartOrderError::Overflow)?;
    if reconstructed != qty {
        return Err(SmartOrderError::QuantityNotMultipleOfStep {
            qty,
            size_increment,
        });
    }
    steps_dec
        .to_u64()
        .filter(|&s| s > 0)
        .ok_or(SmartOrderError::Overflow)
}

/// Front-loaded integer-step slicer.
///
/// Distributes exact lot steps across `slices` with any remainder front-loaded onto the earliest
/// slices. Fails closed if `slices == 0`, `total_qty <= 0`, `size_increment <= 0`, `total_qty`
/// is not an exact multiple of `size_increment`, or `total_steps < slices` (guaranteeing zero-qty
/// slices are never emitted).
///
/// Example: `0.010 / 3` at `size_increment = 0.001` -> `[0.004, 0.003, 0.003]`, exact sum `0.010`.
pub fn plan_integer_step_slices(
    total_qty: Decimal,
    size_increment: Decimal,
    slices: u32,
) -> Result<Vec<Decimal>, SmartOrderError> {
    if slices == 0 {
        return Err(SmartOrderError::ZeroSlices);
    }
    let total_steps = exact_integer_steps(total_qty, size_increment)?;
    let slices_u64 = u64::from(slices);
    if total_steps < slices_u64 {
        return Err(SmartOrderError::InsufficientStepsForSlices {
            total_steps,
            slices,
        });
    }
    let base = total_steps / slices_u64;
    let rem = total_steps % slices_u64;
    let mut out = Vec::with_capacity(slices as usize);
    for idx in 0..slices_u64 {
        let steps = base + u64::from(idx < rem);
        let qty = Decimal::from(steps)
            .checked_mul(size_increment)
            .ok_or(SmartOrderError::Overflow)?;
        out.push(qty);
    }
    Ok(out)
}

/// Plans `Swarm` slices (either regular front-loaded + uniform spacing, or irregular deterministic
/// SplitMix64 perturbed sizes and schedule intervals).
///
/// Guarantees:
/// - Every slice quantity is `>= size_increment` and an exact multiple of `size_increment`.
/// - Exact sum of slice quantities equals `total_qty`.
/// - Schedule offsets are monotonically non-decreasing, starting at `0` and bounded by `duration_ms`.
/// - Output is 100% deterministic for a fixed `seed`.
pub fn plan_swarm_slices(
    total_qty: Decimal,
    size_increment: Decimal,
    slices: u32,
    duration_ms: u64,
    irregular: bool,
    seed: u64,
) -> Result<Vec<PlannedSlice>, SmartOrderError> {
    if !irregular {
        let qtys = plan_integer_step_slices(total_qty, size_increment, slices)?;
        let denom = u64::from(slices.saturating_sub(1));
        return Ok(qtys
            .into_iter()
            .enumerate()
            .map(|(idx, qty)| {
                let offset_ms = if denom == 0 || duration_ms == 0 {
                    0
                } else {
                    duration_ms.saturating_mul(idx as u64) / denom
                };
                PlannedSlice {
                    slice_index: idx as u32,
                    qty,
                    offset_ms,
                }
            })
            .collect());
    }

    if slices == 0 {
        return Err(SmartOrderError::ZeroSlices);
    }
    let total_steps = exact_integer_steps(total_qty, size_increment)?;
    let slices_u64 = u64::from(slices);
    if total_steps < slices_u64 {
        return Err(SmartOrderError::InsufficientStepsForSlices {
            total_steps,
            slices,
        });
    }

    let mut rng = SplitMix64::new(seed);
    let n = slices as usize;

    // 1. Allocate at least 1 integer step per slice, then distribute `pool` via PRNG weights.
    let pool = total_steps - slices_u64;
    let mut step_counts = vec![1u64; n];
    if pool > 0 {
        let weights: Vec<u64> = (0..n).map(|_| rng.next_inclusive(50, 250)).collect();
        let weight_sum: u128 = weights.iter().map(|&w| u128::from(w)).sum();
        let mut assigned: u64 = 0;
        for (idx, &w) in weights.iter().enumerate() {
            let share = ((u128::from(pool) * u128::from(w)) / weight_sum) as u64;
            step_counts[idx] += share;
            assigned += share;
        }
        let mut leftover = pool - assigned;
        // Distribute any integer rounding remainder deterministically via shuffled slice indices.
        let mut order: Vec<usize> = (0..n).collect();
        for i in (1..n).rev() {
            let j = rng.next_bounded((i + 1) as u64) as usize;
            order.swap(i, j);
        }
        for idx in order {
            if leftover == 0 {
                break;
            }
            step_counts[idx] += 1;
            leftover -= 1;
        }
    }

    // 2. Deterministic irregular schedule offsets in 0..=duration_ms.
    let mut offsets = vec![0u64; n];
    if n > 1 && duration_ms > 0 {
        let gap_count = n - 1;
        let gap_weights: Vec<u64> = (0..gap_count)
            .map(|_| rng.next_inclusive(40, 260))
            .collect();
        let gap_weight_sum: u128 = gap_weights.iter().map(|&w| u128::from(w)).sum();
        let mut gaps = vec![0u64; gap_count];
        let mut allocated_ms: u64 = 0;
        for (i, &w) in gap_weights.iter().enumerate() {
            let share = ((u128::from(duration_ms) * u128::from(w)) / gap_weight_sum) as u64;
            gaps[i] = share;
            allocated_ms += share;
        }
        let mut rem_ms = duration_ms.saturating_sub(allocated_ms);
        for gap in &mut gaps {
            if rem_ms == 0 {
                break;
            }
            *gap += 1;
            rem_ms -= 1;
        }
        let mut acc = 0u64;
        for (i, gap) in gaps.into_iter().enumerate() {
            acc = acc.saturating_add(gap).min(duration_ms);
            offsets[i + 1] = acc;
        }
    }

    let mut out = Vec::with_capacity(n);
    for (idx, steps) in step_counts.into_iter().enumerate() {
        let qty = Decimal::from(steps)
            .checked_mul(size_increment)
            .ok_or(SmartOrderError::Overflow)?;
        out.push(PlannedSlice {
            slice_index: idx as u32,
            qty,
            offset_ms: offsets[idx],
        });
    }
    Ok(out)
}

/// Floors `price` down to an exact multiple of `price_increment`.
#[must_use]
pub fn floor_to_tick(price: Decimal, price_increment: Decimal) -> Decimal {
    if price_increment <= Decimal::ZERO {
        return price;
    }
    match price.checked_div(price_increment) {
        Some(ratio) => ratio.floor() * price_increment,
        None => price,
    }
}

/// Ceils `price` up to an exact multiple of `price_increment`.
#[must_use]
pub fn ceil_to_tick(price: Decimal, price_increment: Decimal) -> Decimal {
    if price_increment <= Decimal::ZERO {
        return price;
    }
    match price.checked_div(price_increment) {
        Some(ratio) => ratio.ceil() * price_increment,
        None => price,
    }
}
