use std::{num::NonZeroU32, time::Duration};

use nautilus_model::types::{Currency, Money};
use rust_decimal::Decimal;
use tokio::time::timeout;
use velo_command::{
    dsl::{Expr, MarginMode, Unit},
    protocol::{
        CommandError, ExchangeResult, MarginAdjustment, MarginSettings, MarginSettingsChange,
    },
};

use super::{LiveExecution, command_error, invalid};

const SETTINGS_TIMEOUT: Duration = Duration::from_secs(5);
const READBACK_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) async fn change_settings(
    live: &LiveExecution,
    leverage: Option<NonZeroU32>,
    mode: Option<MarginMode>,
) -> Result<ExchangeResult, CommandError> {
    let _guard = live.margin_update.try_lock().map_err(|_| update_busy())?;
    let execution = &live.execution;
    let (current_leverage, current_cross) =
        timeout(SETTINGS_TIMEOUT, execution.btc_margin_settings())
            .await
            .map_err(|_| settings_unavailable("the request timed out"))?
            .map_err(settings_unavailable)?;

    let current = settings(current_leverage, current_cross);
    let leverage = leverage.unwrap_or(current_leverage);
    let cross = mode.unwrap_or(current.mode) == MarginMode::Cross;
    let requested = settings(leverage, cross);
    let observed = if requested == current {
        Some(current)
    } else {
        execution
            .set_btc_leverage(leverage, cross)
            .await
            .map_err(command_error)?;
        timeout(READBACK_TIMEOUT, execution.btc_margin_settings())
            .await
            .ok()
            .and_then(Result::ok)
            .map(|(leverage, cross)| settings(leverage, cross))
    };
    Ok(ExchangeResult::MarginSettingsChange(MarginSettingsChange {
        requested,
        observed,
    }))
}

pub(super) async fn adjust_margin(
    live: &LiveExecution,
    add: bool,
    amount: &Expr,
) -> Result<ExchangeResult, CommandError> {
    let change = margin_change(add, amount)?;
    let _guard = live.margin_update.try_lock().map_err(|_| update_busy())?;
    let execution = &live.execution;
    execution
        .adjust_btc_isolated_margin(change)
        .await
        .map_err(command_error)?;

    let margin_used = timeout(READBACK_TIMEOUT, execution.position_details())
        .await
        .ok()
        .and_then(Result::ok)
        .and_then(|positions| {
            positions
                .into_iter()
                .find(|details| {
                    details.is_cross == Some(false) && !details.position.quantity.is_zero()
                })
                .and_then(|details| details.margin_used)
        });
    Ok(ExchangeResult::MarginAdjustment(MarginAdjustment {
        change,
        margin_used,
    }))
}

pub(super) fn mode(is_cross: bool) -> MarginMode {
    if is_cross {
        MarginMode::Cross
    } else {
        MarginMode::Isolated
    }
}

pub(super) fn settings(leverage: NonZeroU32, is_cross: bool) -> MarginSettings {
    MarginSettings {
        leverage: leverage.get(),
        mode: mode(is_cross),
    }
}

fn margin_change(add: bool, amount: &Expr) -> Result<Money, CommandError> {
    let value = amount
        .literal()
        .filter(|_| amount.unit == Unit::QuoteAmount)
        .and_then(|value| Decimal::from_str_exact(value).ok())
        .filter(|value| *value > Decimal::ZERO && value.round_dp(6) == *value)
        .ok_or_else(|| invalid("Enter a positive USDC amount with up to six decimal places"))?;
    Money::from_decimal_exact(if add { value } else { -value }, Currency::USDC()).map_err(invalid)
}

fn update_busy() -> CommandError {
    CommandError::new(
        "account_update_busy",
        "A margin or leverage change is in progress",
    )
}

fn settings_unavailable(error: impl std::fmt::Display) -> CommandError {
    CommandError::new(
        "margin_settings_unavailable",
        format!("Could not read margin settings for the selected instrument: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use velo_command::dsl::{Action, compile};

    use super::*;

    #[test]
    fn converts_margin_changes_to_signed_usdc_without_rounding() {
        let value = |input| {
            let Action::IsolatedMargin { add, amount } = compile(input).unwrap().action else {
                unreachable!();
            };
            margin_change(add, &amount)
        };
        assert_eq!(
            value("margin add 2.5$").unwrap(),
            "2.5 USDC".parse().unwrap()
        );
        assert_eq!(
            value("margin remove 2.5$").unwrap(),
            "-2.5 USDC".parse().unwrap()
        );
        assert!(value("margin add 0.0000001$").is_err());
    }
}
