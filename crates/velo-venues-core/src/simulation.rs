//! Simulated exchange parameters for backtest, replay, and paper trading.

use nautilus_model::{
    enums::{AccountType, BookType, OmsType},
    identifiers::Venue,
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use thiserror::Error;

use crate::HYPERLIQUID;

const HYPERLIQUID_MAKER_FEE: Decimal = Decimal::from_parts(15, 0, 0, false, 5); // 0.00015 (1.5 bps)
const HYPERLIQUID_TAKER_FEE: Decimal = Decimal::from_parts(5, 0, 0, false, 4); // 0.00050 (5.0 bps)

/// Realistic execution & microstructure simulation parameters for `backtest` and `replay`.
#[derive(Clone, Debug, PartialEq)]
pub struct SimExecutionParams {
    pub prob_fill_on_limit: f64,
    pub prob_slippage: f64,
    pub random_seed: Option<u64>,
    pub latency_insert_ms: u64,
    pub latency_update_ms: u64,
    pub latency_cancel_ms: u64,
    pub maker_fee: Decimal,
    pub taker_fee: Decimal,
    pub default_leverage: Decimal,
    pub trade_execution: bool,
}

impl SimExecutionParams {
    /// Resolve legacy and per-action delays once, before constructing the venue.
    /// An explicit zero overrides an inherited delay.
    pub fn with_latencies(mut self, insert: u64, update: Option<u64>, cancel: Option<u64>) -> Self {
        self.latency_insert_ms = insert;
        self.latency_cancel_ms = cancel.unwrap_or(insert);
        self.latency_update_ms = update.unwrap_or(self.latency_cancel_ms);
        self
    }
}

impl Default for SimExecutionParams {
    fn default() -> Self {
        Self {
            prob_fill_on_limit: 1.0,
            prob_slippage: 0.0,
            random_seed: None,
            latency_insert_ms: 0,
            latency_update_ms: 0,
            latency_cancel_ms: 0,
            maker_fee: HYPERLIQUID_MAKER_FEE,
            taker_fee: HYPERLIQUID_TAKER_FEE,
            default_leverage: Decimal::ONE,
            trade_execution: true,
        }
    }
}

/// Options for configuring a simulated venue for `backtest`, `replay`, or `paper`.
#[derive(Clone, Debug)]
pub struct SimulatedVenueOptions {
    pub starting_balances: Vec<Money>,
    pub default_leverage: Decimal,
    pub book_type: BookType,
    pub execution: SimExecutionParams,
}

impl Default for SimulatedVenueOptions {
    fn default() -> Self {
        Self {
            starting_balances: vec![Money::new(100_000.0, Currency::USDC())],
            default_leverage: Decimal::ONE,
            book_type: BookType::L2_MBP,
            execution: SimExecutionParams::default(),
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
    pub prob_fill_on_limit: f64,
    pub prob_slippage: f64,
    pub random_seed: Option<u64>,
    pub latency_insert_ms: u64,
    pub latency_update_ms: u64,
    pub latency_cancel_ms: u64,
    pub trade_execution: bool,
}

/// Validation failure for simulated venue options.
#[derive(Debug, Error)]
pub enum InvalidSimulatedVenue {
    #[error("Simulated default leverage must be positive")]
    Leverage,
    #[error("Simulated probability must be finite and within [0.0, 1.0]")]
    Probability,
    #[error("Simulated taker fee must be non-negative")]
    TakerFee,
}

/// Builds the simulated exchange configuration for Hyperliquid.
pub fn build_hyperliquid_simulated_venue(
    opts: &SimulatedVenueOptions,
) -> Result<SimulatedVenueConfig, InvalidSimulatedVenue> {
    let leverage = if opts.execution.default_leverage != Decimal::ONE {
        opts.execution.default_leverage
    } else {
        opts.default_leverage
    };
    if leverage <= Decimal::ZERO {
        return Err(InvalidSimulatedVenue::Leverage);
    }
    let valid_prob = |p: f64| p.is_finite() && (0.0..=1.0).contains(&p);
    if !valid_prob(opts.execution.prob_fill_on_limit) || !valid_prob(opts.execution.prob_slippage) {
        return Err(InvalidSimulatedVenue::Probability);
    }
    if opts.execution.taker_fee < Decimal::ZERO {
        return Err(InvalidSimulatedVenue::TakerFee);
    }
    Ok(SimulatedVenueConfig {
        venue: Venue::new(HYPERLIQUID),
        oms_type: OmsType::Netting,
        account_type: AccountType::Margin,
        book_type: opts.book_type,
        starting_balances: opts.starting_balances.clone(),
        base_currency: Some(Currency::USDC()),
        default_leverage: leverage,
        maker_fee: opts.execution.maker_fee,
        taker_fee: opts.execution.taker_fee,
        prob_fill_on_limit: opts.execution.prob_fill_on_limit,
        prob_slippage: opts.execution.prob_slippage,
        random_seed: opts.execution.random_seed,
        latency_insert_ms: opts.execution.latency_insert_ms,
        latency_update_ms: opts.execution.latency_update_ms,
        latency_cancel_ms: opts.execution.latency_cancel_ms,
        trade_execution: opts.execution.trade_execution,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_inheritance_preserves_explicit_zero() {
        for (update, cancel, expected) in [
            (None, None, [12, 12, 12]),
            (None, Some(3), [12, 3, 3]),
            (Some(0), None, [12, 0, 12]),
            (Some(9), Some(0), [12, 9, 0]),
        ] {
            let s = SimExecutionParams::default().with_latencies(12, update, cancel);
            assert_eq!(
                [
                    s.latency_insert_ms,
                    s.latency_update_ms,
                    s.latency_cancel_ms
                ],
                expected
            );
        }
    }

    #[test]
    fn hyperliquid_simulation_preserves_venue_parameters_and_validates_execution() {
        let mut options = SimulatedVenueOptions {
            starting_balances: vec![Money::new(2_500.0, Currency::USDC())],
            default_leverage: Decimal::TWO,
            book_type: BookType::L1_MBP,
            execution: SimExecutionParams {
                maker_fee: Decimal::new(-2, 5), // -0.2 bps rebate allowed
                prob_fill_on_limit: 0.75,
                prob_slippage: 0.1,
                random_seed: Some(42),
                latency_insert_ms: 15,
                latency_update_ms: 10,
                latency_cancel_ms: 5,
                trade_execution: true,
                ..SimExecutionParams::default()
            },
        };
        let config = build_hyperliquid_simulated_venue(&options).unwrap();
        assert_eq!(config.venue, Venue::new("HYPERLIQUID"));
        assert_eq!(config.oms_type, OmsType::Netting);
        assert_eq!(config.account_type, AccountType::Margin);
        assert_eq!(config.base_currency, Some(Currency::USDC()));
        assert_eq!(config.starting_balances, options.starting_balances);
        assert_eq!(config.default_leverage, Decimal::TWO);
        assert_eq!(config.maker_fee, Decimal::new(-2, 5));
        assert_eq!(config.taker_fee, Decimal::new(5, 4));
        assert_eq!(config.latency_insert_ms, 15);
        assert_eq!(config.latency_cancel_ms, 5);
        assert!(config.trade_execution);

        for leverage in [Decimal::ZERO, Decimal::NEGATIVE_ONE] {
            options.default_leverage = leverage;
            assert!(build_hyperliquid_simulated_venue(&options).is_err());
        }
        options.default_leverage = Decimal::TWO;
        options.execution.prob_fill_on_limit = 1.5;
        assert!(build_hyperliquid_simulated_venue(&options).is_err());
    }
}
