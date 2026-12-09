use std::{sync::Arc, time::Duration};

use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep};

use super::LiveExecution;
use crate::{journal::JournalError, reporting::ExecutionStatus};

const ACK_FLUSH_INTERVAL: Duration = Duration::from_secs(1);
const ACK_RETRY_DELAY: Duration = Duration::from_millis(250);

impl LiveExecution {
    pub(super) async fn write_acknowledgments(self: Arc<Self>) {
        let mut ticks = interval_at(Instant::now() + ACK_FLUSH_INTERVAL, ACK_FLUSH_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            if self.journal.queued_acks() == 0 {
                continue;
            }
            let mut result = self.flush_ack_batch().await;
            while result.is_err() {
                sleep(ACK_RETRY_DELAY).await;
                result = self.flush_ack_batch().await;
            }
            if let Ok(true) = result {
                self.recovery.send_replace(());
            }
        }
    }

    pub(crate) async fn flush_acknowledgments(&self) -> Result<(), JournalError> {
        loop {
            self.flush_ack_batch().await?;
            if self.journal.queued_acks() == 0 {
                return Ok(());
            }
        }
    }

    /// Returns true when a successful flush clears an earlier writer failure.
    async fn flush_ack_batch(&self) -> Result<bool, JournalError> {
        let mut failed = self.ack_flush_failed.lock().await;
        match self.journal.flush_acks().await {
            Ok(()) => Ok(std::mem::take(&mut *failed)),
            Err(error) => {
                if !*failed {
                    *failed = true;
                    self.status(ExecutionStatus::OrderJournalError {
                        operation: "flush_order_acknowledgments",
                        reason: error.to_string(),
                    });
                    self.request_recovery();
                }
                Err(error)
            }
        }
    }
}
