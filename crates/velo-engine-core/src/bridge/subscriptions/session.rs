//! Bind a strategy once, before either driver delivers its first frame.
use std::{collections::BTreeMap, io};

use nautilus_model::{
    data::BarType,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use velo_command::{
    binding::RolePlan,
    strategy::{StrategyIndicatorSubscriptions, StrategyMarketCallbacks},
    strategy_step::{Session, build_bar_type_table},
};

use super::{BridgeSubscriptions, RoleGate};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionDelivery {
    Mailbox,
    Direct,
}

pub struct SessionConfig<'a> {
    pub delivery: SessionDelivery,
    pub roles: Vec<(String, InstrumentId)>,
    pub callbacks: StrategyMarketCallbacks,
    pub indicators: &'a StrategyIndicatorSubscriptions,
    pub execution_callbacks: bool,
    pub bar_type: Option<BarType>,
}

pub struct CompiledSession {
    pub session: Session,
    pub bar_type: Option<BarType>,
    pub indicator_bars: BTreeMap<String, BarType>,
    /// Inputs consumed by callbacks and indicators, excluding cache-only updates.
    pub subscribed: StrategyMarketCallbacks,
    /// Native inputs. The bar table is also the worker's startup table.
    pub subscriptions: BridgeSubscriptions,
}

impl SessionConfig<'_> {
    /// Resolve bars and feed availability in the host before creating the gate.
    /// Role bindings reorder the host instruments to match worker indices.
    pub fn compile(
        self,
        instruments: &mut Vec<InstrumentAny>,
        resolve_roles: impl FnOnce(&mut RolePlan) -> io::Result<()>,
        resolve_bars: impl FnOnce(
            InstrumentId,
            Option<BarType>,
        ) -> io::Result<(Option<BarType>, BTreeMap<String, BarType>)>,
    ) -> io::Result<CompiledSession> {
        let Self {
            delivery,
            roles,
            callbacks,
            indicators,
            execution_callbacks,
            bar_type,
        } = self;
        let bindings = roles.into_iter().collect();
        if let Some(mut plan) = RolePlan::compile(indicators, &bindings)
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?
        {
            if bar_type.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Role strategies declare bars per role, not via --candle",
                ));
            }
            resolve_roles(&mut plan)?;
            let ids = &plan.session.instrument_table;
            if !instruments
                .iter()
                .map(Instrument::id)
                .eq(ids.iter().copied())
            {
                let by_id: BTreeMap<_, _> = instruments.iter().map(|i| (i.id(), i)).collect();
                *instruments = ids
                    .iter()
                    .map(|id| {
                        by_id.get(id).copied().cloned().ok_or_else(|| {
                            io::Error::other(format!("missing bound instrument {id}"))
                        })
                    })
                    .collect::<io::Result<_>>()?;
            }
            let session = plan.session.clone();
            let indicator_bars = plan.bars.clone();
            let subscriptions = BridgeSubscriptions::from_role_gate(
                RoleGate::new(plan, instruments.clone()),
                callbacks.mark_funding,
                callbacks.timer_ms,
            );
            return Ok(CompiledSession {
                session,
                bar_type: None,
                indicator_bars,
                subscribed: StrategyMarketCallbacks {
                    quote: subscriptions.quotes,
                    trade: subscriptions.trades,
                    book_deltas: subscriptions.book_deltas,
                    bar: !subscriptions.bar_types.is_empty(),
                    ..callbacks
                },
                subscriptions,
            });
        }

        let id = instruments
            .first()
            .ok_or_else(|| io::Error::other("strategy must bind at least one instrument"))?
            .id();
        let (bar_type, indicator_bars) = resolve_bars(id, bar_type)?;
        let needs_main_bar = callbacks.bar || indicators.inputs.bar;
        let subscribed = StrategyMarketCallbacks {
            quote: callbacks.quote || indicators.inputs.quote,
            trade: callbacks.trade || indicators.inputs.trade,
            book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
            bar: match delivery {
                SessionDelivery::Mailbox => needs_main_bar && bar_type.is_some(),
                SessionDelivery::Direct => needs_main_bar || !indicators.timeframes.is_empty(),
            },
            ..callbacks
        };
        let bar_type = bar_type.filter(|_| delivery == SessionDelivery::Direct || needs_main_bar);
        let bar_types = build_bar_type_table(bar_type, &indicator_bars);
        // Mailbox callbacks read a local quote. A direct driver can read the
        // synchronous cache, except that receipts and funding can precede a quote.
        let quotes = subscribed.quote
            || execution_callbacks
            || subscribed.mark_funding
            || (delivery == SessionDelivery::Mailbox
                && (subscribed.trade
                    || subscribed.book_deltas
                    || !bar_types.is_empty()
                    || subscribed.timer_ms.is_some()));
        let session = Session::single(
            id,
            StrategyMarketCallbacks {
                quote: match delivery {
                    SessionDelivery::Mailbox => quotes,
                    SessionDelivery::Direct => subscribed.quote,
                },
                bar: !bar_types.is_empty(),
                ..subscribed
            },
        );
        Ok(CompiledSession {
            session,
            bar_type,
            indicator_bars,
            subscribed,
            subscriptions: BridgeSubscriptions {
                instrument_id: id,
                extra_instruments: instruments[1..].iter().map(Instrument::id).collect(),
                quotes,
                trades: subscribed.trade,
                book_deltas: subscribed.book_deltas,
                bar_types,
                mark_funding: subscribed.mark_funding,
                timer_ms: subscribed.timer_ms,
                role_gate: None,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest_host::return_stats_tests::test_perp_instrument;
    use nautilus_model::types::Currency;
    use velo_command::strategy_step::InputGap;

    #[test]
    fn both_drivers_bind_the_same_role_indices_and_resolved_bar_dependency() {
        let btc = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());
        let eth = test_perp_instrument("ETH-USD-PERP.HYPERLIQUID", Currency::USDC());
        let internal = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-MID-INTERNAL");
        let indicators = StrategyIndicatorSubscriptions {
            roles: serde_json::from_str(
                r#"[
                {"name":"maker","permission":"trade","inputs":["trade"],"depends_on":["leader"]},
                {"name":"leader","permission":"observe","inputs":["bar:1m"]}
            ]"#,
            )
            .unwrap(),
            ..Default::default()
        };
        for delivery in [SessionDelivery::Mailbox, SessionDelivery::Direct] {
            let mut instruments = vec![eth.clone(), btc.clone()];
            let compiled = SessionConfig {
                delivery,
                roles: vec![("maker".into(), eth.id()), ("leader".into(), btc.id())],
                callbacks: StrategyMarketCallbacks {
                    mark_funding: true,
                    timer_ms: Some(50),
                    ..Default::default()
                },
                indicators: &indicators,
                execution_callbacks: false,
                bar_type: None,
            }
            .compile(
                &mut instruments,
                |plan| plan.map_bars(|_| Ok(internal)).map_err(io::Error::other),
                |_, _| unreachable!(),
            )
            .unwrap();
            let subs = compiled.subscriptions;
            let gate = subs.role_gate.as_ref().unwrap();
            assert_eq!(instruments[0].id(), btc.id());
            assert_eq!(gate.instruments[1].id(), eth.id());
            assert_eq!(compiled.session, gate.plan.session);
            assert_eq!(compiled.session.tradable_indices, [1]);
            assert_eq!(subs.bar_types, [internal]);
            assert!(
                gate.plan.required[&eth.id()]
                    .feeds
                    .contains(&(btc.id(), InputGap::Bar(internal)))
            );
            assert!(!subs.wants_quotes(btc.id()));
            assert!(subs.wants_quotes(eth.id()));
            assert!(subs.mark_funding && compiled.subscribed.mark_funding);
            assert_eq!(subs.timer_ms, Some(50));
            compiled
                .session
                .validate_start(
                    &indicators,
                    compiled.bar_type,
                    &compiled.indicator_bars,
                    &subs.bar_types,
                )
                .unwrap();
        }
    }

    #[test]
    fn cache_only_quotes_do_not_enable_quote_callbacks_or_extra_bar_subscriptions() {
        let bar = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let indicators = StrategyIndicatorSubscriptions {
            inputs: StrategyMarketCallbacks {
                trade: true,
                bar: true,
                ..Default::default()
            },
            timeframes: vec!["1m".into()],
            ..Default::default()
        };
        let mut instruments = vec![test_perp_instrument(
            "BTC-USD-PERP.HYPERLIQUID",
            Currency::USDC(),
        )];
        for delivery in [SessionDelivery::Mailbox, SessionDelivery::Direct] {
            for execution_callbacks in [false, true] {
                let compiled = SessionConfig {
                    delivery,
                    roles: vec![],
                    callbacks: StrategyMarketCallbacks::default(),
                    indicators: &indicators,
                    execution_callbacks,
                    bar_type: Some(bar),
                }
                .compile(
                    &mut instruments,
                    |_| unreachable!(),
                    |_, main| Ok((main, [("1m".into(), bar)].into())),
                )
                .unwrap();
                assert!(!compiled.subscribed.quote);
                assert!(compiled.subscribed.trade && compiled.subscribed.bar);
                assert_eq!(compiled.subscriptions.bar_types, [bar]);
                assert_eq!(
                    compiled.subscriptions.quotes,
                    delivery == SessionDelivery::Mailbox || execution_callbacks
                );
                assert_eq!(
                    compiled.session.subscriptions[0].quote,
                    delivery == SessionDelivery::Mailbox
                );
            }
        }
    }
}
