//! Resolve the native subscriptions once, independently of how a step runs.
use std::{collections::HashMap, sync::Arc};

use nautilus_model::{data::BarType, enums::BookType, identifiers::InstrumentId};

use crate::{
    backtest_host::{HistoricalInputs, MarketStreams},
    role_gate::RoleGate,
};

/// Inputs consumed by a strategy instance, including indicator and cache updates.
#[derive(Clone, Debug)]
pub struct BridgeSubscriptions {
    pub instrument_id: InstrumentId,
    pub extra_instruments: Vec<InstrumentId>,
    pub quotes: bool,
    pub trades: bool,
    pub book_deltas: bool,
    pub mark_funding: bool,
    pub timer_ms: Option<u64>,
    pub bar_types: Vec<BarType>,
    pub role_gate: Option<RoleGate>,
}

impl BridgeSubscriptions {
    #[must_use]
    pub fn single(
        instrument_id: InstrumentId,
        quotes: bool,
        trades: bool,
        book_deltas: bool,
        bar_types: Vec<BarType>,
    ) -> Self {
        Self {
            instrument_id,
            extra_instruments: Vec::new(),
            quotes,
            trades,
            book_deltas,
            mark_funding: false,
            timer_ms: None,
            bar_types,
            role_gate: None,
        }
    }

    #[must_use]
    pub fn from_role_gate(gate: RoleGate, mark_funding: bool, timer_ms: Option<u64>) -> Self {
        let table = &gate.plan.session.instrument_table;
        let instrument_id = table[0];
        let extra_instruments = table[1..].to_vec();
        let quotes = gate.plan.session.subscriptions.iter().any(|s| s.quote);
        let trades = gate.plan.session.subscriptions.iter().any(|s| s.trade);
        let book_deltas = gate
            .plan
            .session
            .subscriptions
            .iter()
            .any(|s| s.book_deltas);
        let bar_types = gate.plan.bars.values().copied().collect();
        Self {
            instrument_id,
            extra_instruments,
            quotes,
            trades,
            book_deltas,
            mark_funding,
            timer_ms,
            bar_types,
            role_gate: Some(gate),
        }
    }

    #[must_use]
    pub fn all_instruments(&self) -> Vec<InstrumentId> {
        let mut out = Vec::with_capacity(1 + self.extra_instruments.len());
        out.push(self.instrument_id);
        for &id in &self.extra_instruments {
            if !out.contains(&id) {
                out.push(id);
            }
        }
        out
    }

    #[must_use]
    pub fn contains_instrument(&self, id: InstrumentId) -> bool {
        id == self.instrument_id || self.extra_instruments.contains(&id)
    }

    #[must_use]
    pub fn wants_quotes(&self, id: InstrumentId) -> bool {
        match &self.role_gate {
            Some(g) => g.plan.session.index(id, |s| s.quote).is_ok(),
            None => self.quotes && self.contains_instrument(id),
        }
    }

    #[must_use]
    pub fn wants_trades(&self, id: InstrumentId) -> bool {
        match &self.role_gate {
            Some(g) => g.plan.session.index(id, |s| s.trade).is_ok(),
            None => self.trades && self.contains_instrument(id),
        }
    }

    #[must_use]
    pub fn wants_book_deltas(&self, id: InstrumentId) -> bool {
        match &self.role_gate {
            Some(g) => g.plan.session.index(id, |s| s.book_deltas).is_ok(),
            None => self.book_deltas && self.contains_instrument(id),
        }
    }

    /// Infrastructure feeds keep the engine current without expanding worker inputs.
    pub fn plan(
        self,
        required: impl Fn(InstrumentId, MarketInputs) -> MarketInputs,
    ) -> SubscriptionPlan {
        self.compile(None, required)
    }

    pub(crate) fn with_historical_streams(self, feeds: Arc<MarketStreams>) -> SubscriptionPlan {
        self.compile(Some(feeds), |_, _| MarketInputs::default())
    }

    fn compile(
        mut self,
        historical: Option<Arc<MarketStreams>>,
        required: impl Fn(InstrumentId, MarketInputs) -> MarketInputs,
    ) -> SubscriptionPlan {
        let mut streams = Vec::new();
        let mut primary = MarketInputs::default();
        let mut extra_routes = HashMap::with_capacity(self.extra_instruments.len());
        if let Some(feeds) = &historical {
            self.bar_types.retain(|bt| {
                feeds
                    .get(&bt.instrument_id())
                    .is_some_and(|f| f.supports(*bt))
            });
        }
        for id in self.all_instruments() {
            let available = historical.as_ref().map(|feeds| &feeds[&id]);
            let inputs = MarketInputs {
                quotes: self.wants_quotes(id) && available.is_none_or(HistoricalInputs::has_quotes),
                trades: self.wants_trades(id) && available.is_none_or(|f| f.trades),
                book_deltas: self.wants_book_deltas(id) && available.is_none_or(|f| f.l2),
            };
            // Execution and cache maintenance can consume an input even if the
            // strategy never subscribed to its callback.
            let extra = match available {
                Some(f) => MarketInputs {
                    quotes: f.has_quotes(),
                    book_deltas: f.l2,
                    trades: !f.has_quotes() && f.trades,
                },
                None => required(id, inputs),
            };
            if inputs.book_deltas || extra.book_deltas {
                streams.push(Stream::ManagedBook(id, BookType::L2_MBP));
            }
            if inputs.quotes || extra.quotes {
                streams.push(Stream::Quotes(id));
            }
            if inputs.trades || extra.trades {
                streams.push(Stream::Trades(id));
            }
            if let Some(bt) = available.and_then(HistoricalInputs::execution_bar) {
                streams.push(Stream::Bar(bt));
            }
            if self.mark_funding {
                streams.extend([Stream::Mark(id), Stream::Index(id), Stream::Funding(id)]);
            }
            if id == self.instrument_id {
                primary = inputs;
            } else {
                extra_routes.insert(id, inputs);
            }
        }
        for &bar in &self.bar_types {
            if !streams.contains(&Stream::Bar(bar)) {
                streams.push(Stream::Bar(bar));
            }
        }
        SubscriptionPlan {
            strategy: self,
            streams,
            primary,
            extra_routes,
            historical,
        }
    }

    /// A worker reading ctx.book in a quote callback needs managed depth too.
    pub fn with_quote_depth(self) -> SubscriptionPlan {
        self.plan(|_, inputs| MarketInputs {
            book_deltas: inputs.quotes,
            ..Default::default()
        })
    }

    /// Historical L2 frames drive both the managed book and the paired quote,
    /// even when a strategy only needs its final view in on_stop.
    pub fn with_l2_frames(self) -> SubscriptionPlan {
        self.plan(|_, _| MarketInputs {
            book_deltas: true,
            quotes: true,
            ..Default::default()
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MarketInputs {
    pub quotes: bool,
    pub trades: bool,
    pub book_deltas: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stream {
    ManagedBook(InstrumentId, BookType),
    Quotes(InstrumentId),
    Trades(InstrumentId),
    Mark(InstrumentId),
    Index(InstrumentId),
    Funding(InstrumentId),
    Bar(BarType),
}

/// One immutable registration list for both attach and detach. Only the
/// strategy's inputs are consulted during warmup and live event delivery.
#[derive(Debug)]
pub struct SubscriptionPlan {
    pub(super) strategy: BridgeSubscriptions,
    pub(super) streams: Vec<Stream>,
    primary: MarketInputs,
    extra_routes: HashMap<InstrumentId, MarketInputs>,
    historical: Option<Arc<MarketStreams>>,
}

impl SubscriptionPlan {
    pub(super) fn source(&self, id: InstrumentId) -> Option<&HistoricalInputs> {
        self.historical.as_ref()?.get(&id)
    }

    pub(super) fn single_price(&self, id: InstrumentId) -> Option<&HistoricalInputs> {
        self.source(id).filter(|f| !f.has_quotes())
    }
    pub(super) fn inputs(&self, id: InstrumentId) -> Option<MarketInputs> {
        if id == self.strategy.instrument_id {
            Some(self.primary)
        } else {
            self.extra_routes.get(&id).copied()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use velo_command::{binding::RolePlan, strategy::StrategyIndicatorSubscriptions};

    #[test]
    fn internal_feeds_do_not_leak_into_bound_inputs() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let sol = InstrumentId::from("SOL-USD-PERP.HYPERLIQUID");
        let decl = StrategyIndicatorSubscriptions {
            roles: serde_json::from_str(
                r#"[
                {"name":"leader","permission":"observe","inputs":["bar:1m"]},
                {"name":"target","permission":"trade","inputs":["book_deltas"]},
                {"name":"tape","permission":"observe","inputs":["trade"]}
            ]"#,
            )
            .unwrap(),
            ..Default::default()
        };
        let bindings = [
            ("leader".to_owned(), btc),
            ("target".to_owned(), eth),
            ("tape".to_owned(), sol),
        ]
        .into();
        let roles = RolePlan::compile(&decl, &bindings).unwrap().unwrap();
        let subs = RoleGate::new(roles, vec![]).bridge_subscriptions(false, None);
        let bar = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let live = subs.clone().with_quote_depth();
        let historical = subs.with_l2_frames();
        for plan in [&live, &historical] {
            assert_eq!(plan.inputs(btc), Some(MarketInputs::default()));
            assert_eq!(
                plan.inputs(eth),
                Some(MarketInputs {
                    quotes: true,
                    book_deltas: true,
                    trades: false
                })
            );
            assert_eq!(
                plan.inputs(sol),
                Some(MarketInputs {
                    trades: true,
                    ..Default::default()
                })
            );
            assert_eq!(
                plan.inputs(InstrumentId::from("XRP-USD-PERP.HYPERLIQUID")),
                None
            );
            assert!(plan.streams.contains(&Stream::Bar(bar)));
            assert!(plan.streams.contains(&Stream::Trades(sol)));
        }
        assert_eq!(live.streams.len(), 4);
        assert!(
            live.streams
                .contains(&Stream::ManagedBook(eth, BookType::L2_MBP))
        );
        assert!(live.streams.contains(&Stream::Quotes(eth)));
        for id in [btc, eth, sol] {
            assert!(
                historical
                    .streams
                    .contains(&Stream::ManagedBook(id, BookType::L2_MBP))
            );
            assert!(historical.streams.contains(&Stream::Quotes(id)));
        }
        assert_eq!(historical.streams.len(), 8);
    }

    #[test]
    fn native_registration_is_unique_and_independent_of_execution_mode() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let minute = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let hour = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-HOUR-LAST-EXTERNAL");
        let mut subs =
            BridgeSubscriptions::single(id, false, false, false, vec![minute, hour, minute]);
        subs.extra_instruments.push(id);
        let bars = subs.clone().plan(|_, _| MarketInputs::default());
        assert_eq!(bars.streams, [Stream::Bar(minute), Stream::Bar(hour)]);
        subs.mark_funding = true;
        subs.quotes = true;
        let cached = subs.with_quote_depth();
        assert_eq!(
            cached.streams,
            [
                Stream::ManagedBook(id, BookType::L2_MBP),
                Stream::Quotes(id),
                Stream::Mark(id),
                Stream::Index(id),
                Stream::Funding(id),
                Stream::Bar(minute),
                Stream::Bar(hour),
            ]
        );
        assert!(!cached.inputs(id).unwrap().book_deltas);
    }
}
