// SPDX-License-Identifier: LGPL-3.0-or-later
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
    pub bar_execution: bool,
    pub trade_execution: bool,
    pub liquidity_consumption: bool,
    pub queue_position: bool,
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
            bar_execution: false,
            trade_execution: true,
            liquidity_consumption: true,
            queue_position: false,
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
    pub bar_execution: bool,
    pub trade_execution: bool,
    pub liquidity_consumption: bool,
    pub queue_position: bool,
}

/// The caller owns the cancellable delay when submissions have not yet
/// reached the exchange. A submitted order must only incur that delay once.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InsertDelay {
    Buffered,
    Exchange,
}

pub fn build_simulated_venue_config(
    cfg: &SimulatedVenueConfig,
    insert: InsertDelay,
    modules: Vec<nautilus_backtest::modules::SimulationModuleHandle>,
) -> anyhow::Result<nautilus_backtest::config::SimulatedVenueConfig> {
    use nautilus_core::DurationNanos;
    use nautilus_execution::models::{
        fee::{FeeModelHandle, MakerTakerFeeModel},
        fill::{DefaultFillModel, FillModelHandle},
        latency::{LatencyModelHandle, StaticLatencyModel},
    };
    let insert_ms = match insert {
        InsertDelay::Buffered => 0,
        InsertDelay::Exchange => cfg.latency_insert_ms,
    };
    let ns = |ms: u64| DurationNanos::new(ms.saturating_mul(1_000_000));
    let latency =
        (insert_ms > 0 || cfg.latency_update_ms > 0 || cfg.latency_cancel_ms > 0).then(|| {
            LatencyModelHandle::new(StaticLatencyModel::new(
                DurationNanos::ZERO,
                ns(insert_ms),
                ns(cfg.latency_update_ms),
                ns(cfg.latency_cancel_ms),
            ))
        });
    Ok(nautilus_backtest::config::SimulatedVenueConfig::builder()
        .venue(cfg.venue)
        .oms_type(cfg.oms_type)
        .account_type(cfg.account_type)
        .book_type(cfg.book_type)
        .starting_balances(cfg.starting_balances.clone())
        .maybe_base_currency(cfg.base_currency)
        .default_leverage(cfg.default_leverage)
        .use_message_queue(true)
        .bar_execution(cfg.bar_execution)
        .trade_execution(cfg.trade_execution)
        .liquidity_consumption(cfg.liquidity_consumption)
        .queue_position(cfg.queue_position)
        .fill_model(FillModelHandle::new(DefaultFillModel::new(
            cfg.prob_fill_on_limit,
            cfg.prob_slippage,
            cfg.random_seed,
        )?))
        .maybe_latency_model(latency)
        .fee_model(FeeModelHandle::new(MakerTakerFeeModel::new(
            cfg.maker_fee,
            cfg.taker_fee,
        )))
        .modules(modules)
        .build()?)
}

/// Validation failure for simulated venue options.
#[derive(Debug, Error)]
pub enum InvalidSimulatedVenue {
    #[error("Queue position requires trade execution")]
    QueueWithoutTrades,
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
    if opts.execution.queue_position && !opts.execution.trade_execution {
        return Err(InvalidSimulatedVenue::QueueWithoutTrades);
    }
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
        bar_execution: opts.execution.bar_execution,
        trade_execution: opts.execution.trade_execution,
        liquidity_consumption: opts.execution.liquidity_consumption,
        queue_position: opts.execution.queue_position,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_position_is_explicit_and_requires_trade_execution() {
        let mut options = SimulatedVenueOptions::default();
        options.execution.queue_position = true;
        let config = build_hyperliquid_simulated_venue(&options).unwrap();
        assert!(
            build_simulated_venue_config(&config, InsertDelay::Exchange, vec![])
                .unwrap()
                .queue_position
        );
        options.execution.trade_execution = false;
        assert!(matches!(
            build_hyperliquid_simulated_venue(&options),
            Err(InvalidSimulatedVenue::QueueWithoutTrades)
        ));
    }

    #[test]
    fn bar_matching_is_explicit_in_both_simulation_drivers() {
        let mut options = SimulatedVenueOptions {
            book_type: BookType::L1_MBP,
            ..Default::default()
        };
        options.execution.bar_execution = true;
        let cfg = build_hyperliquid_simulated_venue(&options).unwrap();
        for mode in [InsertDelay::Exchange, InsertDelay::Buffered] {
            let native = build_simulated_venue_config(&cfg, mode, vec![]).unwrap();
            assert_eq!(native.book_type, BookType::L1_MBP);
            assert!(native.bar_execution);
        }
    }

    #[test]
    fn exchange_and_buffered_inserts_share_matching_and_fee_settings() {
        let mut options = SimulatedVenueOptions::default();
        options.execution.random_seed = Some(73);
        options.execution.maker_fee = Decimal::new(-1, 5);
        options.execution.trade_execution = false;
        options.execution.liquidity_consumption = true;
        options.execution.queue_position = false;
        options.execution.latency_insert_ms = 5;
        let cfg = build_hyperliquid_simulated_venue(&options).unwrap();
        for mode in [InsertDelay::Exchange, InsertDelay::Buffered] {
            let native = build_simulated_venue_config(&cfg, mode, vec![]).unwrap();
            assert_eq!(native.book_type, options.book_type);
            assert!(native.use_message_queue);
            assert!(!native.trade_execution);
            assert!(!native.bar_execution);
            assert!(native.liquidity_consumption);
            assert!(!native.queue_position);
            assert_eq!(
                native.latency_model.is_some(),
                mode == InsertDelay::Exchange
            );
        }
    }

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
                liquidity_consumption: true,
                queue_position: false,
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
