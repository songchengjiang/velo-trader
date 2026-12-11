//! Transport-agnostic channel interface connecting V8 strategy ops (`ctx.query.*`, `ctx.trade.*`)
//! to either a subprocess host pipe or an in-process backtest engine bridge.

use std::{cell::RefCell, io, rc::Rc};

use velo_command::strategy::{StrategyQuery, StrategyQueryResult, StrategyTrade};

pub trait StrategyHostChannel: 'static {
    fn pending_trade_limit(&self) -> usize;
    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult>;
    fn trade(&mut self, trade: StrategyTrade, after: Option<u32>) -> io::Result<u32>;
}

pub type SharedChannel = Rc<RefCell<dyn StrategyHostChannel>>;
