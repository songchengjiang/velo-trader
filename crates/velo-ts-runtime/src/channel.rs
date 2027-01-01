// SPDX-License-Identifier: LGPL-3.0-or-later
//! Transport-agnostic channel interface connecting V8 strategy ops (`ctx.query.*`, `ctx.trade.*`)
//! to a bounded strategy thread or the synchronous backtest engine.

use std::{cell::RefCell, io, rc::Rc};

use velo_command::strategy::StrategyQueryResult;
use velo_strategy_step::{Session, StrategyQuery, StrategyTradeAction};

/// Counts the encoded bytes at the V8 boundary before retaining an action.
#[derive(Default)]
pub struct ActionBudget(usize);

impl ActionBudget {
    pub fn charge(&mut self, bytes: usize) -> io::Result<()> {
        const LIMIT: usize = 4 * 1024 * 1024;
        if bytes > LIMIT - self.0 {
            return Err(io::Error::other("Strategy action byte limit exceeded"));
        }
        self.0 += bytes;
        Ok(())
    }

    pub fn reset(&mut self) {
        self.0 = 0;
    }
}

pub trait StrategyHostChannel: 'static {
    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult>;

    fn charge_action(&mut self, _bytes: usize) -> io::Result<()> {
        Ok(())
    }

    fn submit(
        &mut self,
        session: &Session,
        action: StrategyTradeAction,
        bytes: usize,
    ) -> io::Result<()> {
        if !session.authorize(&action.trade) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Unauthorized trading target",
            ));
        }
        self.charge_action(bytes)?;
        self.push_trade(action)
    }

    fn push_trade(&mut self, action: StrategyTradeAction) -> io::Result<()>;
}

pub type SharedChannel = Rc<RefCell<dyn StrategyHostChannel>>;

#[test]
fn action_bytes_are_bounded_even_for_a_single_large_batch() {
    let mut budget = ActionBudget::default();
    budget.charge(4 * 1024 * 1024).unwrap();
    assert!(budget.charge(1).is_err());
    budget.reset();
    assert!(budget.charge(usize::MAX).is_err());
    budget.charge(1).unwrap();
}
