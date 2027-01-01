// SPDX-License-Identifier: LGPL-3.0-or-later
//! Pair native L2 deltas with the quotes produced by the same replay frames.
use std::collections::{HashMap, VecDeque};

use nautilus_model::{
    data::{OrderBookDeltas, QuoteTick},
    identifiers::InstrumentId,
};

use velo_engine_core::bridge::SubscriptionPlan;

#[derive(Default)]
pub(crate) struct QuoteFrames {
    pending_deltas: HashMap<(InstrumentId, u64), Box<OrderBookDeltas>>,
    quote_frames: VecDeque<(InstrumentId, u64)>,
}

impl QuoteFrames {
    pub(crate) fn stage(&mut self, plan: &SubscriptionPlan, frames: &[(InstrumentId, u64)]) {
        if !plan.strategy().book_deltas {
            return;
        }
        self.clear();
        self.quote_frames.extend(
            frames
                .iter()
                .copied()
                .filter(|(id, _)| plan.inputs(*id).is_some_and(|i| i.book_deltas)),
        );
    }

    pub(crate) fn push(&mut self, deltas: &OrderBookDeltas) {
        if !self.quote_frames.is_empty() {
            self.pending_deltas.insert(
                (deltas.instrument_id, deltas.sequence),
                Box::new(deltas.clone()),
            );
        }
    }

    /// A quote carries no sequence number. Only the next staged key can match,
    /// and a mismatch must leave both the key and its deltas available.
    pub(crate) fn take(&mut self, quote: &QuoteTick) -> Option<Box<OrderBookDeltas>> {
        let key = *self.quote_frames.front()?;
        if key.0 != quote.instrument_id {
            return None;
        }
        let book = self.pending_deltas.get(&key)?;
        if book.instrument_id != key.0 || book.sequence != key.1 || book.ts_event != quote.ts_event
        {
            return None;
        }
        self.quote_frames.pop_front();
        self.pending_deltas.remove(&key)
    }

    pub(crate) fn clear(&mut self) {
        self.pending_deltas.clear();
        self.quote_frames.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::OrderBookDelta,
        types::{Price, Quantity},
    };
    use velo_engine_core::bridge::BridgeSubscriptions;

    fn sample_quote(inst: InstrumentId, ts: u64) -> QuoteTick {
        QuoteTick::new(
            inst,
            Price::from("100.0"),
            Price::from("101.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            ts.into(),
            ts.into(),
        )
    }

    fn deltas(id: InstrumentId, seq: u64, ts: u64) -> OrderBookDeltas {
        let clear = OrderBookDelta::clear(id, seq, ts.into(), ts.into());
        OrderBookDeltas::new(id, vec![clear])
    }

    #[test]
    fn interleaved_quote_cannot_consume_another_instruments_sequence() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut subs = BridgeSubscriptions::single(btc, true, false, true, vec![]);
        subs.extra_instruments.push(eth);
        let mut frames = QuoteFrames::default();
        frames.stage(&subs.with_l2_frames(), &[(btc, 2), (eth, 1), (btc, 1)]);
        frames.push(&deltas(btc, 1, 10));
        frames.push(&deltas(eth, 1, 10));
        assert!(frames.take(&sample_quote(btc, 10)).is_none());
        frames.push(&deltas(btc, 2, 10));
        assert!(frames.take(&sample_quote(eth, 10)).is_none());
        assert_eq!(frames.take(&sample_quote(btc, 10)).unwrap().sequence, 2);
        assert!(frames.take(&sample_quote(btc, 10)).is_none());
        assert_eq!(
            frames.take(&sample_quote(eth, 10)).unwrap().instrument_id,
            eth
        );
        assert_eq!(frames.take(&sample_quote(btc, 10)).unwrap().sequence, 1);
        assert!(frames.pending_deltas.is_empty());
        assert!(frames.quote_frames.is_empty());
    }

    #[test]
    fn timestamp_mismatch_keeps_the_expected_frame_pending() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let plan = BridgeSubscriptions::single(btc, true, false, true, vec![]).with_l2_frames();
        let mut frames = QuoteFrames::default();
        frames.stage(&plan, &[(btc, 1)]);
        frames.push(&deltas(btc, 1, 10));
        assert!(frames.take(&sample_quote(btc, 9)).is_none());
        assert_eq!(frames.take(&sample_quote(btc, 10)).unwrap().sequence, 1);
        assert!(frames.take(&sample_quote(btc, 10)).is_none());
    }

    #[test]
    fn staging_a_new_batch_discards_unmatched_keys_and_deltas() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let plan = BridgeSubscriptions::single(btc, true, false, true, vec![]).with_l2_frames();
        let mut frames = QuoteFrames::default();
        frames.stage(&plan, &[(btc, 1), (btc, 2)]);
        frames.push(&deltas(btc, 2, 10));
        frames.stage(&plan, &[(btc, 2)]);
        assert!(frames.take(&sample_quote(btc, 10)).is_none());
        frames.push(&deltas(btc, 2, 11));
        assert_eq!(frames.take(&sample_quote(btc, 11)).unwrap().sequence, 2);
    }
}
