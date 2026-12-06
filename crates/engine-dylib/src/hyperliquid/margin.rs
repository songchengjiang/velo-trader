use std::num::NonZeroU32;

use nautilus_hyperliquid::http::{
    error::Error as ExchangeError,
    models::{HyperliquidExchangeAction, HyperliquidExchangeResponse, RESPONSE_STATUS_OK},
};
use nautilus_model::{
    instruments::Instrument,
    types::{Currency, Money, fixed::FIXED_PRECISION, money::MoneyRaw},
};
use serde_json::json;

use super::execution::{SubmitError, TestnetExecution};

#[cfg(test)]
mod tests;

pub(super) const MAX_LEVERAGE_INFO_KEY: &str = "maxLeverage";
const USDC_MICRO_PRECISION: u8 = 6;

impl TestnetExecution {
    /// Changes leverage and margin mode for the selected perpetual instrument on testnet.
    pub async fn set_btc_leverage(
        &self,
        leverage: NonZeroU32,
        cross: bool,
    ) -> Result<(), SubmitError> {
        if !self.is_perpetual() {
            return Err(SubmitError::new(
                "unsupported_market",
                "Leverage requires a perpetual instrument",
            ));
        }
        let action = HyperliquidExchangeAction::UpdateLeverage {
            asset: self.asset_index()?,
            is_cross: cross,
            leverage: checked_leverage(self.instrument(), leverage)?,
        };
        self.post_margin_update(&action).await
    }

    /// Adds or removes exact USDC millionths from the selected isolated perpetual position.
    pub async fn adjust_btc_isolated_margin(&self, amount: Money) -> Result<(), SubmitError> {
        if !self.is_perpetual() || self.collateral_currency() != Currency::USDC() {
            return Err(SubmitError::new(
                "unsupported_market",
                "Isolated margin adjustment requires a USDC-collateralized perpetual instrument",
            ));
        }
        let ntli = isolated_margin_micros(amount)?;
        let action = HyperliquidExchangeAction::UpdateIsolatedMargin {
            asset: self.asset_index()?,
            // Hyperliquid ignores the side field in one-way position mode.
            is_buy: true,
            ntli,
        };
        self.post_margin_update(&action).await
    }

    async fn post_margin_update(
        &self,
        action: &HyperliquidExchangeAction,
    ) -> Result<(), SubmitError> {
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Testnet execution WebSocket is disconnected",
            ));
        }
        check_margin_update(self.socket.post_action_exec(&self.signer, action).await)
    }
}

fn checked_leverage(instrument: &dyn Instrument, leverage: NonZeroU32) -> Result<u32, SubmitError> {
    let maximum = instrument
        .info()
        .and_then(|info| info.get_u64(MAX_LEVERAGE_INFO_KEY));
    let leverage = leverage.get();
    if let Some(maximum) = maximum.filter(|&maximum| u64::from(leverage) > maximum) {
        return Err(SubmitError::new(
            "invalid_leverage",
            format!(
                "{} testnet maximum leverage is {maximum}x",
                instrument.raw_symbol()
            ),
        ));
    }
    Ok(leverage)
}

fn isolated_margin_micros(amount: Money) -> Result<i64, SubmitError> {
    let raw_per_micro = MoneyRaw::pow(10, u32::from(FIXED_PRECISION - USDC_MICRO_PRECISION));
    let raw = amount.raw();
    if amount.currency != Currency::USDC() || raw == 0 || raw % raw_per_micro != 0 {
        return Err(SubmitError::new(
            "invalid_margin_amount",
            "Enter a nonzero USDC amount in increments of 0.000001 USDC",
        ));
    }
    i64::try_from(raw / raw_per_micro).map_err(|_| {
        SubmitError::new(
            "invalid_margin_amount",
            "The USDC amount exceeds Hyperliquid's margin adjustment range",
        )
    })
}

fn check_margin_update(
    result: Result<HyperliquidExchangeResponse, ExchangeError>,
) -> Result<(), SubmitError> {
    match result {
        Ok(HyperliquidExchangeResponse::Status { status, response })
            if status == RESPONSE_STATUS_OK && response == json!({"type":"default"}) =>
        {
            Ok(())
        }
        Ok(HyperliquidExchangeResponse::Error { error }) => Err(rejected(error)),
        Err(ExchangeError::BadRequest(message)) if message.starts_with("API error: ") => {
            Err(rejected(message))
        }
        Err(ExchangeError::Auth(_)) => Err(rejected("Hyperliquid rejected testnet authorization")),
        Err(error @ (ExchangeError::RateLimit { .. } | ExchangeError::NonceWindow(_))) => {
            Err(rejected(error.to_string()))
        }
        _ => Err(SubmitError::new(
            "margin_update_outcome_unknown",
            "No definitive testnet margin update result. Check `query leverage` or `query positions` before retrying.",
        )),
    }
}

fn rejected(reason: impl Into<String>) -> SubmitError {
    SubmitError::new("margin_update_rejected", reason)
}
