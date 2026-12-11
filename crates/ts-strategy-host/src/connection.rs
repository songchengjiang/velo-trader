use std::{
    cell::RefCell,
    io::{self, Stdin, Stdout},
    rc::Rc,
};
use velo_command::{
    ipc::{FrameError, read_frame_sync, write_frame_sync},
    strategy::{
        StrategyHostReply, StrategyHostRequest, StrategyQuery, StrategyQueryResult, StrategyTrade,
    },
};
use velo_ts_runtime::StrategyHostChannel;

pub(crate) type Connection = Rc<RefCell<Pipes>>;

pub(crate) fn connect(pending_trade_limit: usize) -> Connection {
    Rc::new(RefCell::new(Pipes {
        input: io::stdin(),
        output: io::stdout(),
        next_id: 1,
        pending_trade_limit,
    }))
}

pub(crate) struct Pipes {
    input: Stdin,
    output: Stdout,
    next_id: u32,
    pending_trade_limit: usize,
}

impl Pipes {
    pub(crate) fn receive(&mut self) -> Result<Option<StrategyHostRequest>, FrameError> {
        read_frame_sync(&mut self.input)
    }

    pub(crate) fn send(&mut self, reply: &StrategyHostReply) -> Result<(), FrameError> {
        write_frame_sync(&mut self.output, reply)
    }

    fn allocate_id(&mut self) -> io::Result<u32> {
        let id = self.next_id;
        self.next_id = id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("Strategy request ID exhausted"))?;
        Ok(id)
    }
}

impl StrategyHostChannel for Pipes {
    fn pending_trade_limit(&self) -> usize {
        self.pending_trade_limit
    }

    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
        let id = self.allocate_id()?;
        self.send(&StrategyHostReply::Query { id, query })
            .map_err(io::Error::other)?;
        match self.receive().map_err(io::Error::other)? {
            Some(StrategyHostRequest::QueryResult {
                id: received,
                result,
            }) if received == id => Ok(result),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Unexpected strategy query response",
            )),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Strategy query connection closed",
            )),
        }
    }

    fn trade(&mut self, trade: StrategyTrade, after: Option<u32>) -> io::Result<u32> {
        let id = self.allocate_id()?;
        self.send(&StrategyHostReply::Trade { id, trade, after })
            .map_err(io::Error::other)?;
        Ok(id)
    }
}
