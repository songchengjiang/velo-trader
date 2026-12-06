use std::{cell::Cell, error::Error, rc::Rc};

use nautilus_common::{
    actor::DataActor,
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedIntoHandler},
};
use nautilus_data::engine::config::DataEngineConfig;
use nautilus_model::{
    data::{Data, QuoteTick, TradeTick},
    enums::AggressorSide,
    identifiers::{ClientId, InstrumentId, Symbol, TradeId},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};

use crate::OfflineKernel;

const INSTRUMENT: &str = "BTC-USD-PERP.HYPERLIQUID";
const FIRST_EVENT_NS: u64 = 1_700_000_000_000_000_000;
const QUOTE_PRICES: [(&str, &str); 3] = [
    ("50000.0", "50000.1"),
    ("50001.0", "50001.1"),
    ("50002.0", "50002.1"),
];

/// Runs a native Nautilus strategy against a read-only stream from an external data client.
/// Create and use the bridge on a thread without another active Nautilus kernel.
pub struct StrategyMarketBridge {
    kernel: OfflineKernel,
    quote: Rc<Cell<Option<QuoteTick>>>,
    trade: Rc<Cell<Option<TradeTick>>>,
}

impl StrategyMarketBridge {
    pub fn new(instrument: InstrumentAny) -> anyhow::Result<Self> {
        let instrument_id = instrument.id();
        let client_id = ClientId::from("VELO-STRATEGY-MARKET");
        let mut kernel = OfflineKernel::with_data_config(Some(
            DataEngineConfig::builder()
                .external_clients(vec![client_id])
                .build(),
        ))
        .map_err(|error| anyhow::anyhow!("Could not initialize strategy market bridge: {error}"))?;

        let engine = Rc::downgrade(&kernel.0.data_engine);
        msgbus::register_data_command_endpoint(
            MessagingSwitchboard::data_engine_queue_execute(),
            TypedIntoHandler::from(move |command| {
                if let Some(engine) = engine.upgrade() {
                    engine.borrow_mut().execute(command);
                }
            }),
        );
        kernel.0.cache.borrow_mut().add_instrument(instrument)?;

        let quote = Rc::new(Cell::new(None));
        let trade = Rc::new(Cell::new(None));
        kernel.0.trader.borrow_mut().add_strategy(MarketCollector {
            core: StrategyCore::new(StrategyConfig::default()),
            instrument_id,
            client_id,
            quote: Rc::clone(&quote),
            trade: Rc::clone(&trade),
        })?;
        kernel.0.start();
        kernel.0.start_trader()?;
        Ok(Self {
            kernel,
            quote,
            trade,
        })
    }

    /// Submits a quote to Nautilus and returns the value delivered to `on_quote`.
    pub fn process_quote(&mut self, quote: QuoteTick) -> Option<QuoteTick> {
        self.kernel
            .0
            .data_engine
            .borrow_mut()
            .process_data(Data::Quote(quote));
        self.quote.take()
    }

    /// Submits a trade to Nautilus and returns the value delivered to `on_trade`.
    pub fn process_trade(&mut self, trade: TradeTick) -> Option<TradeTick> {
        self.kernel
            .0
            .data_engine
            .borrow_mut()
            .process_data(Data::Trade(trade));
        self.trade.take()
    }
}

impl Drop for StrategyMarketBridge {
    fn drop(&mut self) {
        self.kernel.0.stop_trader();
    }
}

/// Sends three BTC quote/trade pairs through a registered Nautilus strategy.
/// Call on a thread without an active kernel.
pub fn strategy_fixture_ticks() -> Result<Vec<(QuoteTick, TradeTick)>, Box<dyn Error + Send + Sync>>
{
    collect_ticks().map_err(Into::into)
}

fn collect_ticks() -> anyhow::Result<Vec<(QuoteTick, TradeTick)>> {
    let instrument_id = InstrumentId::from(INSTRUMENT);
    let instrument = CryptoPerpetual::builder()
        .instrument_id(instrument_id)
        .raw_symbol(Symbol::from("BTC"))
        .base_currency(Currency::BTC())
        .quote_currency(Currency::USDC())
        .settlement_currency(Currency::USDC())
        .is_inverse(false)
        .price_precision(1)
        .size_precision(3)
        .price_increment(Price::from("0.1"))
        .size_increment(Quantity::from("0.001"))
        .ts_event(0.into())
        .ts_init(0.into())
        .build()?;
    let mut bridge = StrategyMarketBridge::new(InstrumentAny::CryptoPerpetual(instrument))?;
    let mut trace = Vec::with_capacity(QUOTE_PRICES.len());
    for (index, (bid, ask)) in QUOTE_PRICES.into_iter().enumerate() {
        let ts_event = FIRST_EVENT_NS + index as u64 * 1_000_000_000;
        let quote = QuoteTick::new(
            instrument_id,
            Price::from(bid),
            Price::from(ask),
            Quantity::from("0.001"),
            Quantity::from("0.002"),
            ts_event.into(),
            (ts_event + 1_000).into(),
        );
        let trade = TradeTick::new(
            instrument_id,
            quote.ask_price,
            quote.ask_size,
            AggressorSide::Buy,
            TradeId::from(format!("paper-{}", index + 1).as_str()),
            (ts_event + 1).into(),
            (ts_event + 1_001).into(),
        );
        trace.push((
            bridge
                .process_quote(quote)
                .ok_or_else(|| anyhow::anyhow!("Nautilus strategy fixture missed quote {index}"))?,
            bridge
                .process_trade(trade)
                .ok_or_else(|| anyhow::anyhow!("Nautilus strategy fixture missed trade {index}"))?,
        ));
    }
    Ok(trace)
}

#[derive(Debug)]
struct MarketCollector {
    core: StrategyCore,
    instrument_id: InstrumentId,
    client_id: ClientId,
    quote: Rc<Cell<Option<QuoteTick>>>,
    trade: Rc<Cell<Option<TradeTick>>>,
}

nautilus_strategy!(MarketCollector);

impl DataActor for MarketCollector {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(self.instrument_id, Some(self.client_id), None);
        self.subscribe_trades(self.instrument_id, Some(self.client_id), None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        self.quote.set(Some(*quote));
        Ok(())
    }

    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        self.trade.set(Some(*trade));
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.unsubscribe_quotes(self.instrument_id, Some(self.client_id), None);
        self.unsubscribe_trades(self.instrument_id, Some(self.client_id), None);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_callback_trace_is_repeatable() {
        let first = strategy_fixture_ticks().unwrap();
        let second = strategy_fixture_ticks().unwrap();
        assert_eq!(first, second);
        assert_eq!(first.len(), 3);
        for (index, (quote, trade)) in first.iter().enumerate() {
            assert_eq!(quote.instrument_id, InstrumentId::from(INSTRUMENT));
            assert_eq!(quote.bid_price.to_string(), QUOTE_PRICES[index].0);
            assert_eq!(quote.ask_price.to_string(), QUOTE_PRICES[index].1);
            assert_eq!(quote.bid_size, Quantity::from("0.001"));
            assert_eq!(quote.ask_size, Quantity::from("0.002"));
            let ts_event = FIRST_EVENT_NS + index as u64 * 1_000_000_000;
            assert_eq!(quote.ts_event.as_u64(), ts_event);
            assert_eq!(quote.ts_init.as_u64(), ts_event + 1_000);
            assert_eq!(trade.instrument_id, quote.instrument_id);
            assert_eq!(trade.price, quote.ask_price);
            assert_eq!(trade.size, quote.ask_size);
            assert_eq!(trade.aggressor_side, AggressorSide::Buy);
            assert_eq!(trade.trade_id.to_string(), format!("paper-{}", index + 1));
            assert_eq!(trade.ts_event.as_u64(), ts_event + 1);
            assert_eq!(trade.ts_init.as_u64(), ts_event + 1_001);
        }
    }
}
