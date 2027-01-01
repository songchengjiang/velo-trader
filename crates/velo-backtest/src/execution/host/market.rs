// SPDX-License-Identifier: LGPL-3.0-or-later
//! Select matching inputs independently of the callbacks visible to strategies.
use super::SimulatedVenueSpec;
use crate::replay::{ExecutionFeed, MarketStreams};
use anyhow::{Result, ensure};
use nautilus_model::enums::BookType;
use velo_engine_core::bridge::{BridgeSubscriptions, MarketInputs, SubscriptionPlan};

/// The host has validated that every bound instrument has a feed. Keep
/// execution inputs subscribed even when their callbacks are disabled.
pub(super) fn historical_subscriptions(
    mut subs: BridgeSubscriptions,
    feeds: &MarketStreams,
) -> SubscriptionPlan {
    subs.bar_types.retain(|bt| {
        feeds
            .get(&bt.instrument_id())
            .is_some_and(|feed| feed.supports(*bt))
    });
    subs.compile(|id, requested| {
        let feed = &feeds[&id];
        let callbacks = MarketInputs {
            quotes: requested.quotes && feed.has_quotes(),
            trades: requested.trades && feed.trades,
            book_deltas: requested.book_deltas && feed.l2,
        };
        let execution = MarketInputs {
            quotes: feed.has_quotes(),
            trades: !feed.has_quotes() && feed.trades,
            book_deltas: feed.l2,
        };
        (callbacks, execution, feed.execution_bar())
    })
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::HistoricalInputs;
    use nautilus_model::{data::BarType, identifiers::InstrumentId};

    #[test]
    fn quote_and_bar_inputs_filter_callbacks_per_instrument() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mid = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-MID-INTERNAL");
        let last = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-INTERNAL");
        let close = BarType::from("ETH-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let feeds = MarketStreams::from([
            (
                btc,
                HistoricalInputs {
                    quotes: true,
                    ..Default::default()
                },
            ),
            (
                eth,
                HistoricalInputs {
                    bars: vec![close],
                    ..Default::default()
                },
            ),
        ]);
        let mut subs = BridgeSubscriptions::single(btc, true, true, true, vec![mid, last, close]);
        subs.extra_instruments.push(eth);
        let plan = historical_subscriptions(subs, &feeds);
        assert_eq!(
            plan.inputs(btc),
            Some(MarketInputs {
                quotes: true,
                ..Default::default()
            })
        );
        assert_eq!(plan.inputs(eth), Some(MarketInputs::default()));
        assert_eq!(plan.strategy().bar_types, [mid, close]);
    }

    #[test]
    fn execution_inputs_do_not_enable_unrequested_callbacks() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let close = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        for feed in [
            HistoricalInputs {
                quotes: true,
                ..Default::default()
            },
            HistoricalInputs {
                bars: vec![close],
                ..Default::default()
            },
        ] {
            let plan = historical_subscriptions(
                BridgeSubscriptions::single(id, false, false, false, vec![]),
                &MarketStreams::from([(id, feed)]),
            );
            assert_eq!(plan.inputs(id), Some(MarketInputs::default()));
            assert!(plan.strategy().bar_types.is_empty());
        }
    }
}
