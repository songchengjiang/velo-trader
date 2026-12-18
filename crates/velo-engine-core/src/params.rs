//! Venue-agnostic order parameter keys and market-order slippage price derivation helpers.
//!
//! Kept in `velo-engine-core` so order planning and smart-order planning remain strictly
//! decoupled from live exchange adapters (`velo-venues` / `nautilus-hyperliquid`).

use nautilus_core::Params;
use rust_decimal::Decimal;

/// Default market-order slippage buffer (in bps) matching live execution client defaults.
pub const DEFAULT_MARKET_ORDER_SLIPPAGE_BPS: u32 = 50;

/// Parameter key enabling dynamic whole-position TP/SL (`sz="0"`, `grouping="positionTpsl"`).
pub const PARAMS_CLOSE_POSITION: &str = "close_position";

/// Optional explicit order-list grouping override (`"na"`, `"normalTpsl"`, `"positionTpsl"`).
pub const PARAMS_GROUPING: &str = "grouping";

/// Optional per-order market slippage map (`{ "<client_order_id>": <bps> }`) for `SubmitOrderList`.
pub const PARAMS_ORDER_SLIPPAGE_BPS: &str = "market_order_slippage_bps_by_client_order_id";

/// Approved BUY ceiling or SELL floor per market leg (`{ "<client_order_id>": "<decimal>" }`).
/// Execution may tighten this price but must never widen it after admission.
pub const PARAMS_ORDER_LIMIT_PRICE_CAP: &str = "velo_order_limit_price_cap";

pub(crate) fn approved_order_price(params: Option<&Params>, cid: &str) -> Option<Decimal> {
    let value = params?.get(PARAMS_ORDER_LIMIT_PRICE_CAP)?;
    let price = value
        .as_str()
        .or_else(|| value.as_object()?.get(cid)?.as_str())?;
    Decimal::from_str_exact(price)
        .ok()
        .filter(|p| *p > Decimal::ZERO)
}

/// Optional order expiration timestamp in epoch milliseconds (`expiresAfter`).
pub const PARAMS_EXPIRES_AFTER_MS: &str = "velo_expires_after_ms";

/// Optional exact decimal percentage override for trailing stop retracement (e.g. `"1.25"`).
pub const PARAMS_TRAILING_RETRACEMENT_PCT: &str = "trailing_retracement_pct";

/// Optional exact decimal price distance override for trailing stop retracement (e.g. `"450"`).
pub const PARAMS_TRAILING_RETRACEMENT_PX: &str = "trailing_retracement_px";

/// Rounds a decimal to at most `sig_figs` significant figures (matching wire precision rules).
#[must_use]
pub fn round_to_sig_figs(value: Decimal, sig_figs: u32) -> Decimal {
    if value.is_zero() {
        return Decimal::ZERO;
    }

    let mantissa = value.mantissa().unsigned_abs();
    let magnitude = mantissa.ilog10() as i32 - value.scale() as i32;

    let shift = sig_figs as i32 - 1 - magnitude;
    let factor = Decimal::from(10_i64.pow(shift.unsigned_abs()));

    if shift >= 0 {
        (value * factor).round() / factor
    } else {
        (value / factor).round() * factor
    }
}

/// Derives a limit price from a reference or trigger price with a configurable slippage buffer in
/// basis points, widening BUY upward and SELL downward.
#[must_use]
pub fn derive_limit_from_trigger(
    trigger_price: Decimal,
    is_buy: bool,
    slippage_bps: u32,
) -> Decimal {
    let slippage = Decimal::new(i64::from(slippage_bps), 4);
    let price = if is_buy {
        trigger_price * (Decimal::ONE + slippage)
    } else {
        trigger_price * (Decimal::ONE - slippage)
    };
    price.normalize()
}

/// Clamps a price to `decimals` fractional digits, rounding in the direction preserving slippage.
#[must_use]
pub fn clamp_price_to_precision(price: Decimal, decimals: u8, is_buy: bool) -> Decimal {
    let scale = Decimal::from(10_u64.pow(u32::from(decimals)));
    if is_buy {
        (price * scale).ceil() / scale
    } else {
        (price * scale).floor() / scale
    }
}

/// Derives the wire limit price used to execute a market or trigger-market order from a reference
/// price, rounded to 5 significant figures and clamped to the instrument's price precision.
#[must_use]
pub fn derive_market_order_limit_price(
    reference: Decimal,
    is_buy: bool,
    price_decimals: u8,
    slippage_bps: u32,
) -> Decimal {
    let derived = derive_limit_from_trigger(reference, is_buy, slippage_bps);
    let sig_rounded = round_to_sig_figs(derived, 5);
    clamp_price_to_precision(sig_rounded, price_decimals, is_buy).normalize()
}
