//! A raw feed may drive matching and several signal bars. A derived bar
//! never becomes a source of liquidity or creates another quote.
use super::SimulatedVenueSpec;
use anyhow::{Result, ensure};
use nautilus_model::{
    data::{BarSpecification, BarType},
    enums::{AggregationSource, BarAggregation, BookType, PriceType},
    identifiers::InstrumentId,
};
use std::collections::BTreeMap;
use velo_command::manifest::BarSource;

pub type MarketStreams = BTreeMap<InstrumentId, HistoricalInputs>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HistoricalInputs {
    pub l2: bool,
    /// Independent BBO. L2 has its own paired quote and never needs this.
    pub quotes: bool,
    pub trades: bool,
    pub bars: Vec<BarType>,
    pub bar_source: BarSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionFeed {
    Depth,
    Quotes,
    Trades,
    LastBar(BarType),
}

pub fn timeframe(bt: &BarType) -> String {
    let spec = bt.spec();
    let unit = match spec.aggregation {
        BarAggregation::Minute => 'm',
        BarAggregation::Hour => 'h',
        BarAggregation::Day => 'd',
        BarAggregation::Week => 'w',
        _ => unreachable!("validated fixed historical interval"),
    };
    format!("{}{unit}", spec.step)
}

impl HistoricalInputs {
    pub fn has_quotes(&self) -> bool {
        self.l2 || self.quotes
    }

    pub fn execution(&self) -> Option<ExecutionFeed> {
        if self.l2 {
            Some(ExecutionFeed::Depth)
        } else if self.quotes {
            Some(ExecutionFeed::Quotes)
        } else if self.trades {
            Some(ExecutionFeed::Trades)
        } else {
            self.bars
                .iter()
                .copied()
                .filter(|b| !b.is_internally_aggregated() && b.spec().price_type == PriceType::Last)
                .min_by_key(|b| b.spec().timedelta())
                .map(ExecutionFeed::LastBar)
        }
    }
    pub fn execution_bar(&self) -> Option<BarType> {
        if let Some(ExecutionFeed::LastBar(bt)) = self.execution() {
            Some(bt)
        } else {
            None
        }
    }

    pub fn supports(&self, bt: BarType) -> bool {
        if !bt.is_internally_aggregated() {
            return self.bar_source != BarSource::Internal && self.bars.contains(&bt);
        }
        self.bar_source != BarSource::External
            && match bt.spec().price_type {
                PriceType::Last => self.trades,
                PriceType::Mid | PriceType::Bid | PriceType::Ask => self.has_quotes(),
                _ => false,
            }
    }

    /// Resolve once per requested interval. An explicit LAST must never
    /// silently become a midpoint. Quote-only data defaults to MID.
    pub fn resolve_bar(&self, id: InstrumentId, request: &str) -> Result<BarType> {
        let (tf, price) = request
            .split_once(':')
            .map_or((request, None), |(a, b)| (a, Some(b)));
        let external = self
            .bars
            .iter()
            .find(|b| !b.is_internally_aggregated() && timeframe(b) == tf);
        let (step, unit) = tf
            .split_at_checked(tf.len().saturating_sub(1))
            .ok_or_else(|| anyhow::anyhow!("invalid interval {tf}"))?;
        let agg = match (step, unit) {
            ("1" | "3" | "5" | "15" | "30", "m") => BarAggregation::Minute,
            ("1" | "2" | "4" | "8" | "12", "h") => BarAggregation::Hour,
            ("1" | "3", "d") => BarAggregation::Day,
            ("1", "w") => BarAggregation::Week,
            _ => anyhow::bail!("unsupported bar interval {tf}"),
        };
        let kind = match price {
            Some("mid") => PriceType::Mid,
            Some("bid") => PriceType::Bid,
            Some("ask") => PriceType::Ask,
            None if !self.trades
                && self.has_quotes()
                && (external.is_none() || self.bar_source == BarSource::Internal) =>
            {
                PriceType::Mid
            }
            None | Some("last") => PriceType::Last,
            _ => anyhow::bail!("unsupported bar price in {request}"),
        };
        if self.bar_source != BarSource::Internal
            && kind == PriceType::Last
            && let Some(bt) = external
        {
            return Ok(*bt);
        }
        ensure!(
            self.bar_source != BarSource::External,
            "missing external bar {request} for {id}"
        );
        let bt = BarType::new(
            id,
            BarSpecification::new(step.parse()?, agg, kind),
            AggregationSource::Internal,
        );
        ensure!(
            self.supports(bt),
            "cannot aggregate {bt}: {} required",
            if kind == PriceType::Last {
                "trades"
            } else {
                "quotes or L2"
            }
        );
        Ok(bt)
    }

    /// An explicit timeframe in a role or indicator is itself a request.
    pub fn strategy_bar(&self, id: InstrumentId, tf: &str) -> Result<BarType> {
        if let Some(bt) = self.bars.iter().find(|bt| timeframe(bt) == tf) {
            return Ok(*bt);
        }
        self.resolve_bar(id, tf)
    }

    pub fn bind_bars(&mut self, id: InstrumentId, requested: &[String]) -> Result<()> {
        let inferred;
        let requests = if requested.is_empty() && self.bar_source == BarSource::Internal {
            inferred = self.bars.iter().map(timeframe).collect::<Vec<_>>();
            &inferred[..]
        } else if requested.is_empty() {
            return Ok(());
        } else {
            requested
        };
        let mut resolved = Vec::<BarType>::new();
        for name in requests {
            let bt = self.resolve_bar(id, name)?;
            ensure!(
                !resolved.iter().any(|b| b.spec().step == bt.spec().step
                    && b.spec().aggregation == bt.spec().aggregation),
                "duplicate or ambiguous bar period {} for {id}",
                timeframe(&bt)
            );
            resolved.push(bt);
        }
        self.bars = resolved;
        Ok(())
    }
}

/// A Nautilus venue has one book type and one set of execution switches.
/// Keep a single account and decline incompatible venue-wide settings.
pub(super) fn configure_execution(
    streams: &MarketStreams,
    venue: &mut SimulatedVenueSpec,
) -> Result<()> {
    ensure!(!streams.is_empty(), "no selected market data");
    for (id, input) in streams {
        ensure!(input.execution().is_some(), "no execution data for {id}");
        ensure!(
            !(input.l2 && input.quotes),
            "duplicate quote sources for {id}"
        );
        ensure!(
            input
                .bars
                .iter()
                .all(|bt| bt.instrument_id() == *id && input.supports(*bt)),
            "mismatched bar source for {id}"
        );
    }
    let depth = streams.values().any(|s| s.l2);
    ensure!(
        streams.values().all(|s| s.l2 == depth),
        "cannot mix L2 and depth-free instruments on a single simulated venue"
    );
    ensure!(
        !venue.queue_position || streams.values().all(|s| s.l2 && s.trades),
        "queue_position requires L2 and trades"
    );
    venue.book_type = if depth {
        BookType::L2_MBP
    } else {
        BookType::L1_MBP
    };
    venue.bar_execution = streams.values().any(|s| s.execution_bar().is_some());
    ensure!(
        !venue.bar_execution
            || streams.values().all(|s| s.execution_bar().is_some()
                || s.bars.iter().all(|b| b.is_internally_aggregated())),
        "cannot enable bar execution on the same venue as combined trades and bars or quotes and bars"
    );
    ensure!(
        venue.trade_execution
            || streams
                .values()
                .all(|s| s.execution() != Some(ExecutionFeed::Trades)),
        "trade execution is disabled for a print-driven market"
    );
    Ok(())
}
