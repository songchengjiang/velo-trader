//! Injection surface for synchronous strategy cores and native test handlers.
use super::MarketStreams;
use nautilus_common::cache::Cache;
use nautilus_model::data::{Bar, Data, OrderBookDeltas, QuoteTick, TradeTick};
use std::{
    cell::RefCell,
    io,
    rc::Rc,
    sync::{Arc, atomic::AtomicBool},
};
use velo_command::strategy::{BookSnapshot, MarkFundingEvent, StrategyExecutionEvent};
use velo_engine_core::{
    bridge::BridgeSubscriptions,
    execution::{BufferedStrategyCommand, CommandRejection},
};
#[derive(Clone, Debug)]
pub struct BacktestStepInput {
    pub ts_event_ns: u64,
    pub execution_events: Vec<StrategyExecutionEvent>,
    pub rejected_commands: Vec<CommandRejection>,
    pub book_deltas: Option<Box<OrderBookDeltas>>,
    pub book_snapshot: Option<BookSnapshot>,
    pub quote: Option<QuoteTick>,
    pub trade: Option<TradeTick>,
    pub bar: Option<Bar>,
    pub mark_funding: Option<MarkFundingEvent>,
    pub timer_now_ms: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct BacktestStepOutput {
    pub commands: Vec<BufferedStrategyCommand>,
    pub faulted: Option<String>,
}

pub trait BacktestStepHandler: 'static {
    /// Opt into receipt-only steps while the native event's Cache is still
    /// current. Native market-driven handlers keep their existing cadence.
    /// During an L2 frame, identify its still pending BBO by instrument,
    /// replay sequence and visibility time, even before the book is updated.
    fn step_on_execution(
        &mut self,
        _paired_quote: Option<(nautilus_model::identifiers::InstrumentId, u64, u64)>,
    ) -> bool {
        false
    }

    /// Synchronous consumers can defer materializing depth until the quote is read.
    fn needs_quote_snapshot(&self) -> bool {
        true
    }

    fn warmup(&mut self, _data: &Data) -> io::Result<()> {
        Ok(())
    }
    fn open_trading_window(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput;
    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        _cache: &Cache,
    ) -> BacktestStepOutput {
        self.on_step(input)
    }
    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        Vec::new()
    }
    fn on_finish(&mut self, _trailing_exec_events: Vec<StrategyExecutionEvent>) {}
    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        _trailing_rejections: Vec<CommandRejection>,
    ) {
        self.on_finish(trailing_exec_events);
    }
    fn on_finish_with_cache(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<CommandRejection>,
        _cache: &Cache,
    ) -> Vec<BufferedStrategyCommand> {
        self.on_finish_with_context(trailing_exec_events, trailing_rejections);
        Vec::new()
    }
    fn is_paused(&self) -> bool {
        false
    }
}

pub trait BacktestStepHandlerFactory: Send + 'static {
    fn configure_market_streams(&mut self, _streams: Arc<MarketStreams>) {}

    fn build_on_engine_thread(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)>;
    fn build_on_engine_thread_with_stop_flag(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
        _stop_flag: Arc<AtomicBool>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
        self.build_on_engine_thread(cache_rc)
    }
    fn abort_startup(self: Box<Self>) {}
}
