//! Observe execution callbacks without changing the production delivery path.

use tokio::sync::mpsc;
use velo_engine_core::execution::{DriverContext, ExecutionNotice, MarketEvent, StrategyEventSink};
use velo_live_core::MailboxDriver;
use velo_strategy_step::StrategyExecutionEvent;

pub fn observe(
    driver: MailboxDriver,
) -> (
    impl StrategyEventSink,
    mpsc::Receiver<StrategyExecutionEvent>,
) {
    let (events, rx) = mpsc::channel(256);
    (ExecutionProbe { driver, events }, rx)
}

struct ExecutionProbe {
    driver: MailboxDriver,
    events: mpsc::Sender<StrategyExecutionEvent>,
}

impl StrategyEventSink for ExecutionProbe {
    fn on_market(&mut self, ctx: &DriverContext<'_>, event: MarketEvent<'_>) -> anyhow::Result<()> {
        self.driver.on_market(ctx, event)
    }

    fn on_execution(&mut self, ctx: &DriverContext<'_>, event: ExecutionNotice) {
        match event {
            ExecutionNotice::Report(report) => {
                self.driver
                    .on_execution(ctx, ExecutionNotice::Report(report.clone()));
                if let Err(mpsc::error::TrySendError::Full(_)) = self.events.try_send(report) {
                    panic!("execution probe overflowed before the test consumed its events");
                }
            }
            other => self.driver.on_execution(ctx, other),
        }
    }
}
