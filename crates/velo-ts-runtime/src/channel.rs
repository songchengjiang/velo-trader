//! Transport-agnostic channel interface connecting V8 strategy ops (`ctx.query.*`, `ctx.trade.*`)
//! to either a subprocess host pipe or an in-process backtest engine bridge.

use std::{cell::RefCell, io, rc::Rc};

use velo_command::{
    strategy::{StrategyQuery, StrategyQueryResult},
    strategy_step::{Session, StrategyTradeAction},
};

pub trait StrategyHostChannel: 'static {
    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult>;

    fn submit(&mut self, session: &Session, action: StrategyTradeAction) -> io::Result<()> {
        if !session.authorize(&action.trade) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Unauthorized trading target",
            ));
        }
        self.push_trade(action)
    }

    fn push_trade(&mut self, action: StrategyTradeAction) -> io::Result<()>;
}

pub type SharedChannel = Rc<RefCell<dyn StrategyHostChannel>>;
