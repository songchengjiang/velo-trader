use std::{cell::RefCell, error::Error, rc::Rc};

use nautilus_common::{
    actor::DataActor,
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedIntoHandler},
};
use nautilus_data::engine::config::DataEngineConfig;
use nautilus_model::{
    data::{
        Bar, BarType, BookOrder, Data, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
        bar::get_bar_interval_ns,
    },
    enums::{AggressorSide, BookAction, BookType, OrderSide, RecordFlag},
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
    callback: Rc<RefCell<Option<Data>>>,
}

impl StrategyMarketBridge {
    pub fn new(instrument: InstrumentAny, bar_types: Vec<BarType>) -> anyhow::Result<Self> {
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

        let callback = Rc::new(RefCell::new(None));
        kernel.0.trader.borrow_mut().add_strategy(MarketCollector {
            core: StrategyCore::new(StrategyConfig::default()),
            instrument_id,
            client_id,
            bar_types,
            callback: Rc::clone(&callback),
        })?;
        kernel.0.start();
        kernel.0.start_trader()?;
        Ok(Self { kernel, callback })
    }

    /// Feeds native market data into DataEngine and returns the emitted strategy event.
    pub fn process(&mut self, data: Data) -> Option<Data> {
        self.kernel.0.data_engine.borrow_mut().process_data(data);
        self.callback.borrow_mut().take()
    }
}

impl Drop for StrategyMarketBridge {
    fn drop(&mut self) {
        self.kernel.0.stop_trader();
    }
}

/// Sends three BTC groups of quotes, trades, book snapshots, and optional bars through Nautilus.
/// Call on a thread without an active kernel.
pub fn strategy_fixture_ticks(
    bar_types: Vec<BarType>,
) -> Result<Vec<Data>, Box<dyn Error + Send + Sync>> {
    collect_ticks(bar_types).map_err(Into::into)
}

fn collect_ticks(bar_types: Vec<BarType>) -> anyhow::Result<Vec<Data>> {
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
    let mut bridge = StrategyMarketBridge::new(
        InstrumentAny::CryptoPerpetual(instrument),
        bar_types.clone(),
    )?;
    let mut trace = Vec::with_capacity(QUOTE_PRICES.len() * (3 + bar_types.len()));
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
        let book = fixture_book(quote, 9_007_199_254_740_993 + index as u64);
        for data in [
            Data::Quote(quote),
            Data::Trade(trade),
            Data::BookDeltas(Box::new(book)),
        ]
        .into_iter()
        .chain(
            bar_types
                .iter()
                .map(|&bar_type| Data::Bar(fixture_bar(bar_type, quote, index))),
        ) {
            trace.push(bridge.process(data).ok_or_else(|| {
                anyhow::anyhow!("Nautilus strategy fixture missed event {}", trace.len())
            })?);
        }
    }
    Ok(trace)
}

fn fixture_bar(bar_type: BarType, quote: QuoteTick, index: usize) -> Bar {
    let interval = get_bar_interval_ns(&bar_type).as_u64();
    // Synthetic bars precede the first fixture quote for the requested interval.
    let boundary = FIRST_EVENT_NS - FIRST_EVENT_NS % interval;
    let open_time = boundary - (QUOTE_PRICES.len() - index) as u64 * interval;
    Bar::new(
        bar_type,
        quote.bid_price,
        quote.ask_price,
        quote.bid_price,
        quote.ask_price,
        Quantity::from("0.003"),
        open_time.into(),
        (quote.ts_init.as_u64() + 3).into(),
    )
}

fn fixture_book(quote: QuoteTick, sequence: u64) -> OrderBookDeltas {
    let instrument_id = quote.instrument_id;
    let ts_event = (quote.ts_event.as_u64() + 2).into();
    let ts_init = (quote.ts_init.as_u64() + 2).into();
    let snapshot = RecordFlag::F_SNAPSHOT as u8;
    let level = |order, flags| {
        OrderBookDelta::new(
            instrument_id,
            BookAction::Add,
            order,
            flags,
            sequence,
            ts_event,
            ts_init,
        )
    };
    OrderBookDeltas::new(
        instrument_id,
        vec![
            OrderBookDelta::clear(instrument_id, sequence, ts_event, ts_init),
            level(
                BookOrder::new(
                    OrderSide::Buy,
                    quote.bid_price,
                    quote.bid_size,
                    9_007_199_254_741_010,
                ),
                snapshot,
            ),
            level(
                BookOrder::new(
                    OrderSide::Sell,
                    quote.ask_price,
                    quote.ask_size,
                    9_007_199_254_741_011,
                ),
                snapshot | RecordFlag::F_LAST as u8,
            ),
        ],
    )
}

#[derive(Debug)]
struct MarketCollector {
    core: StrategyCore,
    instrument_id: InstrumentId,
    client_id: ClientId,
    bar_types: Vec<BarType>,
    callback: Rc<RefCell<Option<Data>>>,
}

nautilus_strategy!(MarketCollector);

impl DataActor for MarketCollector {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(self.instrument_id, Some(self.client_id), None);
        self.subscribe_trades(self.instrument_id, Some(self.client_id), None);
        self.subscribe_book_deltas(
            self.instrument_id,
            BookType::L2_MBP,
            None,
            Some(self.client_id),
            true,
            None,
        );
        if !self.bar_types.is_empty() {
            self.subscribe_bars(self.bar_types.clone(), Some(self.client_id), None);
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        self.callback.replace(Some(Data::Quote(*quote)));
        Ok(())
    }

    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        self.callback.replace(Some(Data::Trade(*trade)));
        Ok(())
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        self.callback
            .replace(Some(Data::BookDeltas(Box::new(deltas.clone()))));
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        self.callback.replace(Some(Data::Bar(*bar)));
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.unsubscribe_quotes(self.instrument_id, Some(self.client_id), None);
        self.unsubscribe_trades(self.instrument_id, Some(self.client_id), None);
        self.unsubscribe_book_deltas(self.instrument_id, Some(self.client_id), None);
        if !self.bar_types.is_empty() {
            let bar_types = std::mem::take(&mut self.bar_types);
            self.unsubscribe_bars(bar_types, Some(self.client_id), None);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_callback_trace_is_repeatable() {
        let bar_type = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let first = strategy_fixture_ticks(vec![bar_type]).unwrap();
        let second = strategy_fixture_ticks(vec![bar_type]).unwrap();
        let without_bars = strategy_fixture_ticks(Vec::new()).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.len(), 12);
        assert_eq!(
            without_bars,
            first
                .iter()
                .filter(|event| !matches!(event, Data::Bar(_)))
                .cloned()
                .collect::<Vec<_>>()
        );
        for (index, group) in first.chunks_exact(4).enumerate() {
            let [
                Data::Quote(quote),
                Data::Trade(trade),
                Data::BookDeltas(book),
                Data::Bar(bar),
            ] = group
            else {
                panic!("Expected one event of each type");
            };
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
            assert_eq!(book.instrument_id, quote.instrument_id);
            assert_eq!(book.deltas[0].action, BookAction::Clear);
            assert_eq!(book.deltas[1].order.price, quote.bid_price);
            assert_eq!(book.deltas[2].order.price, quote.ask_price);
            assert_eq!(book.ts_event.as_u64(), ts_event + 2);
            assert_eq!(bar.instrument_id(), quote.instrument_id);
            assert_eq!(bar.open, quote.bid_price);
            assert_eq!(bar.close, quote.ask_price);
            assert_eq!(
                bar.ts_event.as_u64(),
                1_699_999_800_000_000_000 + index as u64 * 60_000_000_000
            );
        }
    }
}
