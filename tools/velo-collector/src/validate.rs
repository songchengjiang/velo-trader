//! Pure validation rules aligned with Hyperliquid perpetuals and Nautilus 0.69.0.

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Datelike, Timelike, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;

pub const HOUR_MS: u64 = 3_600_000;
pub const DAY_MS: u64 = 86_400_000;
pub const FIXED_DECIMAL_SCALE: u32 = 16;
pub const MAX_ARROW_TIMESTAMP_MS: u64 = (i64::MAX as u64) / 1_000_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedLevel {
    pub price_i128: i128,
    pub size_i128: i128,
    pub count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedBook {
    pub time_ms: u64,
    pub sequence: u64,
    pub bids: Vec<ValidatedLevel>,
    pub asks: Vec<ValidatedLevel>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradeSide {
    Buy,
    Sell,
}

impl TradeSide {
    pub const fn as_nautilus_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedTrade {
    pub time_ms: u64,
    pub price_i128: i128,
    pub size_i128: i128,
    pub side: TradeSide,
    pub trade_id: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RawLevel {
    pub px: String,
    pub sz: String,
    pub n: i64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RawBook {
    pub coin: String,
    pub time: i64,
    pub levels: Vec<Vec<RawLevel>>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RawTrade {
    pub coin: String,
    pub side: String,
    pub px: String,
    pub sz: String,
    pub time: i64,
    pub tid: serde_json::Value,
}

/// Validates a mainnet Hyperliquid perpetual coin symbol (excludes HIP-3 `:` names).
pub fn is_valid_mainnet_perp_coin(coin: &str) -> bool {
    !coin.is_empty()
        && !coin.contains(':')
        && coin.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub fn canonical_instrument_id(coin: &str) -> Result<String> {
    ensure!(
        is_valid_mainnet_perp_coin(coin),
        "invalid mainnet perpetual coin `{coin}`"
    );
    Ok(format!("{coin}-USD-PERP.HYPERLIQUID"))
}

pub fn coin_from_instrument_id(instrument_id: &str) -> Result<&str> {
    let coin = instrument_id
        .strip_suffix("-USD-PERP.HYPERLIQUID")
        .with_context(|| format!("noncanonical instrument id `{instrument_id}`"))?;
    ensure!(
        is_valid_mainnet_perp_coin(coin),
        "noncanonical instrument id `{instrument_id}`"
    );
    Ok(coin)
}

/// Exact match to `velo_venues_core::valid_perp_price`.
pub fn valid_perp_price(px: Decimal, sz_decimals: u8) -> bool {
    let px = px.normalize();
    sz_decimals <= 6
        && px > Decimal::ZERO
        && (px.scale() == 0
            || (px.scale() <= u32::from(6 - sz_decimals) && px.mantissa() < 100_000))
}

/// Exact match to `velo_venues_core::valid_perp_size`.
pub fn valid_perp_size(sz: Decimal, sz_decimals: u8) -> bool {
    sz_decimals <= 6 && sz > Decimal::ZERO && sz.normalize().scale() <= u32::from(sz_decimals)
}

/// Parses an unsigned ASCII decimal string (`[0-9]+(\.[0-9]+)?`), rejecting signs, spaces,
/// underscores, and scientific notation.
pub fn parse_plain_decimal(raw: &str) -> Result<Decimal> {
    let valid_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if let Some((whole, frac)) = raw.split_once('.') {
        ensure!(
            valid_digits(whole) && valid_digits(frac),
            "invalid decimal string `{raw}`"
        );
    } else {
        ensure!(valid_digits(raw), "invalid decimal string `{raw}`");
    }
    Decimal::from_str_exact(raw).with_context(|| format!("invalid decimal `{raw}`"))
}

/// Encodes a `Decimal` into Nautilus `Decimal128(38, 16)` raw `i128` (`value * 10^16`).
pub fn decimal_to_arrow_i128(value: Decimal) -> Result<i128> {
    let value = value.normalize();
    let scale = value.scale();
    ensure!(
        scale <= FIXED_DECIMAL_SCALE,
        "decimal scale {scale} exceeds {FIXED_DECIMAL_SCALE}"
    );
    let factor = 10_i128
        .checked_pow(FIXED_DECIMAL_SCALE - scale)
        .context("scale power overflow")?;
    let rescaled = value
        .mantissa()
        .checked_mul(factor)
        .context("decimal overflows Decimal128(38, 16)")?;
    let max = Decimal::MAX.mantissa();
    ensure!(
        rescaled >= -max && rescaled <= max,
        "rescaled decimal exceeds rust_decimal 96-bit range"
    );
    Ok(rescaled)
}

pub fn validate_timestamp_ms(ms: i64) -> Result<u64> {
    ensure!(ms >= 0, "negative timestamp {ms}");
    let ms = ms as u64;
    ensure!(
        ms < MAX_ARROW_TIMESTAMP_MS,
        "timestamp {ms} exceeds Arrow nanosecond range"
    );
    Ok(ms)
}

pub fn validate_book(
    raw: &RawBook,
    expected_coin: &str,
    sz_decimals: u8,
    sequence: u64,
) -> Result<ValidatedBook> {
    ensure!(
        raw.coin == expected_coin,
        "unexpected coin `{}` (expected `{expected_coin}`)",
        raw.coin
    );
    ensure!(sz_decimals <= 6, "invalid szDecimals {sz_decimals}");
    let time_ms = validate_timestamp_ms(raw.time)?;
    ensure!(
        raw.levels.len() == 2 && !raw.levels[0].is_empty() && !raw.levels[1].is_empty(),
        "expected nonempty bids and asks"
    );
    let bids = validate_side(&raw.levels[0], sz_decimals, true)?;
    let asks = validate_side(&raw.levels[1], sz_decimals, false)?;
    ensure!(
        bids[0].price_i128 < asks[0].price_i128,
        "crossed or locked order book"
    );
    Ok(ValidatedBook {
        time_ms,
        sequence,
        bids,
        asks,
    })
}

fn validate_side(
    levels: &[RawLevel],
    sz_decimals: u8,
    descending: bool,
) -> Result<Vec<ValidatedLevel>> {
    let mut out = Vec::with_capacity(levels.len());
    let mut prev_px: Option<i128> = None;
    for row in levels {
        let px = parse_plain_decimal(&row.px)?;
        let sz = parse_plain_decimal(&row.sz)?;
        ensure!(
            valid_perp_price(px, sz_decimals),
            "off-grid price `{}` for szDecimals={sz_decimals}",
            row.px
        );
        ensure!(
            valid_perp_size(sz, sz_decimals),
            "off-grid size `{}` for szDecimals={sz_decimals}",
            row.sz
        );
        ensure!(
            row.n >= 0 && row.n < i64::from(i32::MAX),
            "invalid L2 order count {}",
            row.n
        );
        let px_i128 = decimal_to_arrow_i128(px)?;
        let sz_i128 = decimal_to_arrow_i128(sz)?;
        if let Some(prev) = prev_px {
            let ordered = if descending {
                px_i128 < prev
            } else {
                px_i128 > prev
            };
            ensure!(ordered, "levels must be strictly best-price first");
        }
        prev_px = Some(px_i128);
        out.push(ValidatedLevel {
            price_i128: px_i128,
            size_i128: sz_i128,
            count: row.n as u32,
        });
    }
    Ok(out)
}

pub fn validate_trade(
    raw: &RawTrade,
    expected_coin: &str,
    sz_decimals: u8,
) -> Result<ValidatedTrade> {
    ensure!(
        raw.coin == expected_coin,
        "unexpected trade coin `{}` (expected `{expected_coin}`)",
        raw.coin
    );
    ensure!(sz_decimals <= 6, "invalid szDecimals {sz_decimals}");
    let time_ms = validate_timestamp_ms(raw.time)?;
    let px = parse_plain_decimal(&raw.px)?;
    let sz = parse_plain_decimal(&raw.sz)?;
    ensure!(
        valid_perp_price(px, sz_decimals),
        "off-grid trade price `{}`",
        raw.px
    );
    ensure!(
        valid_perp_size(sz, sz_decimals),
        "off-grid trade size `{}`",
        raw.sz
    );
    let side = match raw.side.as_str() {
        "B" => TradeSide::Buy,
        "A" => TradeSide::Sell,
        other => bail!("invalid trade side `{other}`"),
    };
    let trade_id = match &raw.tid {
        serde_json::Value::Number(n) => {
            let v = n.as_u64().context("trade id must be an unsigned integer")?;
            v.to_string()
        }
        serde_json::Value::String(s) => s.clone(),
        _ => bail!("trade id must be an integer or numeric string"),
    };
    ensure!(
        !trade_id.is_empty()
            && trade_id.len() <= 20
            && trade_id.bytes().all(|b| b.is_ascii_digit()),
        "invalid trade id `{trade_id}`"
    );
    Ok(ValidatedTrade {
        time_ms,
        price_i128: decimal_to_arrow_i128(px)?,
        size_i128: decimal_to_arrow_i128(sz)?,
        side,
        trade_id,
    })
}

/// Validates an official `POST /info {"type":"fundingHistory"}` raw JSON byte payload.
/// Returns `Ok(true)` if at least one matching settlement entry exists for the hour,
/// `Ok(false)` if the array is empty (not yet indexed by Hyperliquid), or `Err` if malformed.
pub fn validate_funding_history_bytes(
    raw_bytes: &[u8],
    expected_coin: &str,
    period_ms: u64,
) -> Result<bool> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "camelCase")]
    struct FundingRow {
        coin: String,
        time: u64,
        funding_rate: String,
        #[allow(dead_code)]
        premium: Option<String>,
    }

    let rows: Vec<FundingRow> =
        serde_json::from_slice(raw_bytes).context("invalid fundingHistory JSON array")?;
    if rows.is_empty() {
        return Ok(false);
    }
    let end = period_ms.checked_add(HOUR_MS).context("period overflow")?;
    for row in &rows {
        ensure!(
            row.coin == expected_coin,
            "fundingHistory coin `{}` != `{expected_coin}`",
            row.coin
        );
        ensure!(
            row.time >= period_ms && row.time < end,
            "fundingHistory timestamp {} outside [{period_ms}, {end})",
            row.time
        );
        Decimal::from_str_exact(&row.funding_rate)
            .with_context(|| format!("invalid fundingRate `{}`", row.funding_rate))?;
    }
    Ok(true)
}

/// Formats a UTC millisecond timestamp as `YYYY-MM-DD`.
pub fn utc_day_string(ms: u64) -> Result<String> {
    let dt = utc_datetime_from_ms(ms)?;
    Ok(format!(
        "{:04}-{:02}-{:02}",
        dt.year(),
        dt.month(),
        dt.day()
    ))
}

/// Formats two UTC millisecond timestamps into Nautilus 0.69.0's exact Parquet catalog filename:
/// `YYYY-MM-DDTHH-MM-SS-nnnnnnnnnZ_YYYY-MM-DDTHH-MM-SS-nnnnnnnnnZ.parquet`.
pub fn timestamps_to_filename(start_ms: u64, end_ms: u64) -> Result<String> {
    ensure!(
        start_ms <= end_ms,
        "start_ms ({start_ms}) > end_ms ({end_ms})"
    );
    Ok(format!(
        "{}_{}.parquet",
        ms_to_nautilus_file_ts(start_ms)?,
        ms_to_nautilus_file_ts(end_ms)?
    ))
}

pub fn ms_to_nautilus_file_ts(ms: u64) -> Result<String> {
    let dt = utc_datetime_from_ms(ms)?;
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}-{:02}-{:02}-{:09}Z",
        dt.year(),
        dt.month(),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
        dt.timestamp_subsec_nanos()
    ))
}

fn utc_datetime_from_ms(ms: u64) -> Result<DateTime<Utc>> {
    let secs = i64::try_from(ms / 1000).context("timestamp seconds overflow")?;
    let nanos = u32::try_from((ms % 1000) * 1_000_000).context("timestamp nanos overflow")?;
    DateTime::<Utc>::from_timestamp(secs, nanos)
        .with_context(|| format!("invalid UTC timestamp {ms} ms"))
}

pub fn now_utc_ms() -> u64 {
    let dur = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    dur.as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_perpetual_grid_matches_velo_venues_core() {
        let d = |s: &str| Decimal::from_str_exact(s).unwrap();
        assert!(valid_perp_price(d("9999.90"), 5));
        assert!(!valid_perp_price(d("10000.1"), 5));
        assert!(valid_perp_price(d("1000000.00"), 5));
        assert!(valid_perp_price(d("0.000001"), 0));
        assert!(!valid_perp_price(d("0.001"), 4));
        assert!(!valid_perp_price(d("0.1"), 6));

        assert!(valid_perp_size(d("0.000010"), 5));
        assert!(!valid_perp_size(d("0.000001"), 5));
        assert!(!valid_perp_size(d("1"), 7));
    }

    #[test]
    fn arrow_decimal128_rescaling_is_exact() {
        let px = parse_plain_decimal("50000.5").unwrap();
        assert_eq!(
            decimal_to_arrow_i128(px).unwrap(),
            500_005_000_000_000_000_000
        );
        let sz = parse_plain_decimal("0.00001").unwrap();
        assert_eq!(decimal_to_arrow_i128(sz).unwrap(), 100_000_000_000);
    }

    #[test]
    fn filename_matches_nautilus_persistence_convention() {
        let name = timestamps_to_filename(1_704_083_260_000, 1_704_083_260_200).unwrap();
        assert_eq!(
            name,
            "2024-01-01T04-27-40-000000000Z_2024-01-01T04-27-40-200000000Z.parquet"
        );
        assert!(!name.contains([':', '\\']));
        assert_eq!(utc_day_string(1_704_083_260_000).unwrap(), "2024-01-01");
    }

    #[test]
    fn coin_validation_rejects_hip3_and_invalid_names() {
        assert!(is_valid_mainnet_perp_coin("BTC"));
        assert!(is_valid_mainnet_perp_coin("kPEPE"));
        assert!(!is_valid_mainnet_perp_coin("xyz:TSLA"));
        assert!(!is_valid_mainnet_perp_coin(""));
        assert!(!is_valid_mainnet_perp_coin("../BTC"));
    }
}
