//! Canonical simulated exchange configuration and module factory shared by Backtest and Paper.

use nautilus_backtest::{
    config::SimulatedVenueConfig as NautilusSimulatedVenueConfig, modules::SimulationModuleHandle,
};
use nautilus_core::DurationNanos;
use nautilus_execution::models::{
    fee::{FeeModelHandle, MakerTakerFeeModel},
    fill::{DefaultFillModel, FillModelHandle},
    latency::{LatencyModelHandle, StaticLatencyModel},
};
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

/// Realistic execution & microstructure simulation parameters shared across Backtest and Paper.
///
/// `liquidity_consumption` and `queue_position` are independent simulation knobs and are never
/// substituted by `trade_execution`.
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
    pub use_message_queue: bool,
    pub bar_execution: bool,
    pub trade_execution: bool,
    pub liquidity_consumption: bool,
    pub queue_position: bool,
}

impl SimExecutionParams {
    /// Resolve legacy and per-action delays once, before constructing the venue.
    /// An explicit zero overrides an inherited delay.
    #[must_use]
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
            use_message_queue: true,
            bar_execution: false,
            trade_execution: true,
            liquidity_consumption: true,
            queue_position: false,
        }
    }
}

/// Options for configuring a simulated venue for Backtest or Paper.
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
#[derive(Clone, Debug, PartialEq)]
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
    pub use_message_queue: bool,
    pub bar_execution: bool,
    pub trade_execution: bool,
    pub liquidity_consumption: bool,
    pub queue_position: bool,
}

impl SimulatedVenueConfig {
    /// Resolves effective per-action latencies when a legacy scalar `fallback_latency_ms` is given.
    #[must_use]
    pub fn with_resolved_legacy_latency(mut self, fallback_latency_ms: u64) -> Self {
        let explicit = self.latency_insert_ms != 0
            || self.latency_update_ms != 0
            || self.latency_cancel_ms != 0;
        if !explicit && fallback_latency_ms > 0 {
            self.latency_insert_ms = fallback_latency_ms;
            self.latency_update_ms = fallback_latency_ms;
            self.latency_cancel_ms = fallback_latency_ms;
        }
        self
    }

    /// Computes the exact Nautilus `StaticLatencyModel` arrival delay for each action under the
    /// chosen [`InsertLatencyMode`].
    #[must_use]
    pub fn exchange_latencies_ns(&self, mode: InsertLatencyMode) -> (u64, u64, u64) {
        let insert_ns = match mode {
            InsertLatencyMode::BufferedPreReservation => 0,
            InsertLatencyMode::ExchangeDirect => self.latency_insert_ms.saturating_mul(1_000_000),
        };
        let update_ns = self.latency_update_ms.saturating_mul(1_000_000);
        let cancel_ns = self.latency_cancel_ms.saturating_mul(1_000_000);
        (insert_ns, update_ns, cancel_ns)
    }
}

/// Controls whether opening submission insert latency is timed in an upstream pre-reservation
/// buffer (requiring `insert = 0` on the underlying `SimulatedExchange` to prevent double counting)
/// or timed directly inside `SimulatedExchange`'s `StaticLatencyModel`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InsertLatencyMode {
    /// Opening submissions are timed in the pre-reservation/admission buffer; underlying
    /// `SimulatedExchange` `insert` latency is strictly `0` regardless of re-validation outcome.
    /// Resting order amends and cancels still use Nautilus `StaticLatencyModel`.
    BufferedPreReservation,
    /// All actions (insert, update, cancel) are timed directly inside Nautilus `StaticLatencyModel`.
    ExchangeDirect,
}

/// Factory for attaching shared `SimulationModule` instances when constructing a simulated venue.
pub trait SimulationModuleFactory {
    fn build_modules(
        &self,
        cfg: &SimulatedVenueConfig,
    ) -> anyhow::Result<Vec<SimulationModuleHandle>>;
}

/// Default empty module factory when no custom simulation modules are attached.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopModuleFactory;

impl SimulationModuleFactory for NoopModuleFactory {
    fn build_modules(
        &self,
        _cfg: &SimulatedVenueConfig,
    ) -> anyhow::Result<Vec<SimulationModuleHandle>> {
        Ok(Vec::new())
    }
}

/// Static list module factory for sharing pre-built `SimulationModuleHandle` instances.
#[derive(Clone, Debug, Default)]
pub struct StaticModuleFactory {
    modules: Vec<SimulationModuleHandle>,
}

impl StaticModuleFactory {
    #[must_use]
    pub fn new(modules: Vec<SimulationModuleHandle>) -> Self {
        Self { modules }
    }
}

impl SimulationModuleFactory for StaticModuleFactory {
    fn build_modules(
        &self,
        _cfg: &SimulatedVenueConfig,
    ) -> anyhow::Result<Vec<SimulationModuleHandle>> {
        Ok(self.modules.clone())
    }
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
    #[error("Simulated venue must enable use_message_queue")]
    MessageQueueDisabled,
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
    if !opts.execution.use_message_queue {
        return Err(InvalidSimulatedVenue::MessageQueueDisabled);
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
        use_message_queue: opts.execution.use_message_queue,
        bar_execution: opts.execution.bar_execution,
        trade_execution: opts.execution.trade_execution,
        liquidity_consumption: opts.execution.liquidity_consumption,
        queue_position: opts.execution.queue_position,
    })
}

/// Canonical Nautilus [`NautilusSimulatedVenueConfig`] constructor consumed by BOTH
/// `BacktestEngine::add_venue` and Paper's `LiveSimulatedPaperClient` (`SimulatedExchange::new`).
///
/// Enforces 100% config parity: `use_message_queue = true`, Maker/Taker fees (including negative
/// maker rebates), RNG seed, `DefaultFillModel`, single-counted `StaticLatencyModel`, `book_type`,
/// `bar_execution`, `trade_execution`, `liquidity_consumption`, `queue_position`, and modules built
/// via the shared [`SimulationModuleFactory`].
pub fn build_simulated_venue_config(
    cfg: &SimulatedVenueConfig,
    latency_mode: InsertLatencyMode,
    module_factory: &dyn SimulationModuleFactory,
) -> anyhow::Result<NautilusSimulatedVenueConfig> {
    anyhow::ensure!(
        cfg.use_message_queue,
        "SimulatedVenueConfig must enforce use_message_queue = true"
    );
    let fill_model = FillModelHandle::new(DefaultFillModel::new(
        cfg.prob_fill_on_limit,
        cfg.prob_slippage,
        cfg.random_seed,
    )?);
    let fee_model = FeeModelHandle::new(MakerTakerFeeModel::new(cfg.maker_fee, cfg.taker_fee));
    let (insert_ns, update_ns, cancel_ns) = cfg.exchange_latencies_ns(latency_mode);
    let latency_model = (insert_ns > 0 || update_ns > 0 || cancel_ns > 0).then(|| {
        LatencyModelHandle::new(StaticLatencyModel::new(
            DurationNanos::ZERO,
            DurationNanos::new(insert_ns),
            DurationNanos::new(update_ns),
            DurationNanos::new(cancel_ns),
        ))
    });
    let modules = module_factory.build_modules(cfg)?;
    let nautilus_cfg = NautilusSimulatedVenueConfig::builder()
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
        .fill_model(fill_model)
        .maybe_latency_model(latency_model)
        .fee_model(fee_model)
        .modules(modules)
        .build()?;
    Ok(nautilus_cfg)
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
                bar_execution: true,
                trade_execution: false,
                liquidity_consumption: true,
                queue_position: true,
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
        assert_eq!(config.latency_update_ms, 10);
        assert_eq!(config.latency_cancel_ms, 5);
        assert!(config.use_message_queue);
        assert!(config.bar_execution);
        assert!(!config.trade_execution);
        assert!(config.liquidity_consumption);
        assert!(config.queue_position);

        // Verify shared Nautilus builder preserves independent flags and single-counted insert latency.
        let buffered = build_simulated_venue_config(
            &config,
            InsertLatencyMode::BufferedPreReservation,
            &NoopModuleFactory,
        )
        .unwrap();
        assert!(buffered.use_message_queue);
        assert_eq!(buffered.book_type, BookType::L1_MBP);
        assert!(buffered.bar_execution);
        assert!(!buffered.trade_execution);
        assert!(buffered.liquidity_consumption);
        assert!(buffered.queue_position);
        assert_eq!(
            config.exchange_latencies_ns(InsertLatencyMode::BufferedPreReservation),
            (0, 10_000_000, 5_000_000)
        );
        assert_eq!(
            config.exchange_latencies_ns(InsertLatencyMode::ExchangeDirect),
            (15_000_000, 10_000_000, 5_000_000)
        );

        let direct = build_simulated_venue_config(
            &config,
            InsertLatencyMode::ExchangeDirect,
            &NoopModuleFactory,
        )
        .unwrap();
        assert!(direct.use_message_queue);
        assert_eq!(direct.book_type, BookType::L1_MBP);
        assert!(direct.liquidity_consumption);
        assert!(direct.queue_position);
        assert!(!direct.trade_execution);

        for leverage in [Decimal::ZERO, Decimal::NEGATIVE_ONE] {
            options.default_leverage = leverage;
            assert!(build_hyperliquid_simulated_venue(&options).is_err());
        }
        options.default_leverage = Decimal::TWO;
        options.execution.prob_fill_on_limit = 1.5;
        assert!(build_hyperliquid_simulated_venue(&options).is_err());
        options.execution.prob_fill_on_limit = 0.75;
        options.execution.use_message_queue = false;
        assert!(build_hyperliquid_simulated_venue(&options).is_err());
    }
}
