//! Simulated exchange parameters for backtest, replay, and paper trading.

use nautilus_model::{
    enums::{AccountType, BookType, OmsType},
    identifiers::Venue,
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use thiserror::Error;

use crate::HYPERLIQUID;

/// Options for configuring a simulated venue for `backtest`, `replay`, or `paper`.
#[derive(Clone, Debug)]
pub struct SimulatedVenueOptions {
    pub starting_balances: Vec<Money>,
    pub default_leverage: Decimal,
    pub book_type: BookType,
}

impl Default for SimulatedVenueOptions {
    fn default() -> Self {
        Self {
            starting_balances: vec![Money::new(100_000.0, Currency::USDC())],
            default_leverage: Decimal::ONE,
            book_type: BookType::L2_MBP,
        }
    }
}

/// Venue-consistent simulated exchange parameters shared by `BacktestEngine` and `paper`.
#[derive(Clone, Debug)]
pub struct SimulatedVenueConfig {
    pub venue: Venue,
    pub oms_type: OmsType,
    pub account_type: AccountType,
    pub book_type: BookType,
    pub starting_balances: Vec<Money>,
    pub base_currency: Option<Currency>,
    pub default_leverage: Decimal,
    pub maker_fee: Decimal,
    pub taker_fee: Decimal,
}

const HYPERLIQUID_MAKER_FEE: Decimal = Decimal::from_parts(15, 0, 0, false, 5); // 0.00015 (1.5 bps)
const HYPERLIQUID_TAKER_FEE: Decimal = Decimal::from_parts(5, 0, 0, false, 4); // 0.00050 (5.0 bps)

/// The simulated venue requires positive default leverage.
#[derive(Debug, Error)]
#[error("Simulated default leverage must be positive")]
pub struct InvalidSimulatedLeverage;

/// Builds the simulated exchange configuration for Hyperliquid.
pub fn build_hyperliquid_simulated_venue(
    opts: &SimulatedVenueOptions,
) -> Result<SimulatedVenueConfig, InvalidSimulatedLeverage> {
    if opts.default_leverage <= Decimal::ZERO {
        return Err(InvalidSimulatedLeverage);
    }
    Ok(SimulatedVenueConfig {
        venue: Venue::new(HYPERLIQUID),
        oms_type: OmsType::Netting,
        account_type: AccountType::Margin,
        book_type: opts.book_type,
        starting_balances: opts.starting_balances.clone(),
        base_currency: Some(Currency::USDC()),
        default_leverage: opts.default_leverage,
        maker_fee: HYPERLIQUID_MAKER_FEE,
        taker_fee: HYPERLIQUID_TAKER_FEE,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hyperliquid_simulation_preserves_venue_parameters_and_validates_leverage() {
        let mut options = SimulatedVenueOptions {
            starting_balances: vec![Money::new(2_500.0, Currency::USDC())],
            default_leverage: Decimal::TWO,
            book_type: BookType::L1_MBP,
        };
        let config = build_hyperliquid_simulated_venue(&options).unwrap();
        assert_eq!(config.venue, Venue::new("HYPERLIQUID"));
        assert_eq!(config.oms_type, OmsType::Netting);
        assert_eq!(config.account_type, AccountType::Margin);
        assert_eq!(config.base_currency, Some(Currency::USDC()));
        assert_eq!(config.starting_balances, options.starting_balances);
        assert_eq!(config.default_leverage, options.default_leverage);
        assert_eq!(config.book_type, options.book_type);
        assert_eq!(config.maker_fee, Decimal::new(15, 5));
        assert_eq!(config.taker_fee, Decimal::new(5, 4));

        for leverage in [Decimal::ZERO, Decimal::NEGATIVE_ONE] {
            options.default_leverage = leverage;
            assert!(build_hyperliquid_simulated_venue(&options).is_err());
        }
    }
}
