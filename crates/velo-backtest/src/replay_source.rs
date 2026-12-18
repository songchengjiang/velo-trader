//! Thin adapters bridging `velo-replay` and `velo-venues-core` into `velo-engine-core`.

use std::path::Path;

use nautilus_model::{enums::BookType, instruments::InstrumentAny, types::Money};
use velo_command::manifest::BarSource;
use velo_engine_core::backtest_host::{
    BacktestDataBatch, BacktestDataSource, BacktestDataStream, BacktestDecodedFrame, MarketStreams,
    SimulatedVenueSpec, funding::FundingPlan,
};
pub(crate) use velo_replay::run::single_file_streams;
use velo_replay::{
    HistoricalDataDecoder, ReplayReader, StreamingDataBatcher, frame_to_nautilus_data,
};
use velo_venues_core::{
    SimExecutionParams, SimulatedVenueOptions, build_hyperliquid_simulated_venue,
};

/// Builds the Hyperliquid [`SimulatedVenueSpec`] with default execution parameters.
pub fn hyperliquid_simulated_venue_spec(
    initial_balance: Money,
) -> anyhow::Result<SimulatedVenueSpec> {
    hyperliquid_simulated_venue_spec_with_params(initial_balance, SimExecutionParams::default())
}

/// Builds the Hyperliquid [`SimulatedVenueSpec`] with explicit [`SimExecutionParams`].
pub fn hyperliquid_simulated_venue_spec_with_params(
    initial_balance: Money,
    execution: SimExecutionParams,
) -> anyhow::Result<SimulatedVenueSpec> {
    let cfg = build_hyperliquid_simulated_venue(&SimulatedVenueOptions {
        starting_balances: vec![initial_balance],
        default_leverage: execution.default_leverage,
        book_type: BookType::L2_MBP,
        execution,
    })?;
    Ok(cfg)
}

/// Wraps any [`HistoricalDataDecoder`] as a [`BacktestDataSource`] for `BacktestHostHandle`.
pub struct ReplayBacktestSource<D> {
    decoder: D,
    streams: Option<MarketStreams>,
    funding: bool,
    settlements: Option<FundingPlan>,
    control: Option<velo_replay::reader::DecodeControl>,
}

impl<D: HistoricalDataDecoder + 'static> ReplayBacktestSource<D> {
    #[must_use]
    pub const fn new(decoder: D) -> Self {
        Self {
            decoder,
            streams: None,
            funding: true,
            settlements: None,
            control: None,
        }
    }
    pub(crate) fn with_market_streams(mut self, streams: MarketStreams) -> Self {
        self.streams = Some(streams);
        self
    }

    pub(crate) fn with_control(mut self, control: velo_replay::reader::DecodeControl) -> Self {
        self.control = Some(control);
        self
    }
    #[must_use]
    pub const fn with_funding(mut self, enabled: bool) -> Self {
        self.funding = enabled;
        self
    }

    /// Supply independently verified settlement evidence without replacing L2.
    #[must_use]
    pub fn with_settlements(mut self, plan: FundingPlan) -> Self {
        self.settlements = Some(plan);
        self
    }
}

struct ReplayBacktestStream<D: HistoricalDataDecoder> {
    batcher: StreamingDataBatcher<D>,
}

impl<D: HistoricalDataDecoder> BacktestDataStream for ReplayBacktestStream<D> {
    fn next_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        Ok(self.batcher.next_batch()?.map(|batch| BacktestDataBatch {
            quote_frames: batch
                .data
                .iter()
                .filter_map(|d| match d {
                    nautilus_model::data::Data::BookDeltas(b) => {
                        Some((b.instrument_id, b.sequence))
                    }
                    _ => None,
                })
                .collect(),
            data: batch.data,
            first_time_ms: batch.first_time_ms,
            last_time_ms: batch.last_time_ms,
            frames: batch.frames,
        }))
    }

    fn next_decoded_frame(&mut self) -> anyhow::Result<Option<BacktestDecodedFrame>> {
        Ok(self
            .batcher
            .next_decoded_frame()?
            .map(|frame| BacktestDecodedFrame {
                time_ms: frame.time_ms,
                quote_frames: vec![(frame.quote.instrument_id, frame.sequence)],
                data: frame_to_nautilus_data(frame),
            }))
    }
}

impl<D: HistoricalDataDecoder + 'static> BacktestDataSource for ReplayBacktestSource<D> {
    fn market_streams(&self) -> anyhow::Result<Option<MarketStreams>> {
        match &self.streams {
            Some(streams) => Ok(Some(streams.clone())),
            None => single_file_streams(self.instrument(), &[], BarSource::Auto).map(Some),
        }
    }

    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        Ok(self
            .funding
            .then(|| self.settlements.clone().unwrap_or_default()))
    }
    fn record_ledger(&self) -> bool {
        self.settlements.is_some()
    }
    fn instrument(&self) -> &InstrumentAny {
        self.decoder.instrument()
    }

    fn open_stream(
        self: Box<Self>,
        parquet_path: &Path,
        from_ms: u64,
        to_ms: u64,
        chunk_frames: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
        let reader = ReplayReader::open(parquet_path, from_ms, to_ms)?
            .with_control(self.control.unwrap_or_default());
        let batcher = StreamingDataBatcher::new_incremental(reader, self.decoder, chunk_frames);
        Ok(Box::new(ReplayBacktestStream { batcher }))
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::Currency;

    use super::*;

    #[test]
    fn hyperliquid_spec_matches_velo_venues_core_source_of_truth() {
        let balance = Money::new(12_500.0, Currency::USDC());
        let expected = build_hyperliquid_simulated_venue(&SimulatedVenueOptions {
            starting_balances: vec![balance],
            default_leverage: rust_decimal::Decimal::ONE,
            book_type: BookType::L2_MBP,
            ..SimulatedVenueOptions::default()
        })
        .unwrap();
        let spec = hyperliquid_simulated_venue_spec(balance).unwrap();
        assert_eq!(spec.venue, expected.venue);
        assert_eq!(spec.oms_type, expected.oms_type);
        assert_eq!(spec.account_type, expected.account_type);
        assert_eq!(spec.book_type, expected.book_type);
        assert_eq!(spec.starting_balances, expected.starting_balances);
        assert_eq!(spec.base_currency, expected.base_currency);
        assert_eq!(spec.default_leverage, expected.default_leverage);
        assert_eq!(spec.maker_fee, expected.maker_fee);
        assert_eq!(spec.taker_fee, expected.taker_fee);
    }
}
