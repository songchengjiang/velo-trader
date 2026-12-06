use std::{sync::Arc, time::Duration};

use engine_dylib::hyperliquid::{TestnetExecution, TestnetExecutionEvents, TestnetMarketCatalog};
use nautilus_model::instruments::InstrumentAny;
use tokio::{
    sync::{Mutex, watch},
    time::{sleep, timeout},
};
use velo_command::protocol::{CommandError, PendingOrders, RecoveryState, RecoveryStatus};

use crate::{
    journal::{Journal, JournalError},
    reporting::{ExecutionStatus, Report, Reports},
};

const RECOVERY_RETRY: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(test)]
pub(crate) mod tests;

struct RecoveryProgress {
    state: RecoveryState,
    last_error: Option<String>,
}

#[derive(Clone)]
pub struct LiveExecution {
    pub execution: TestnetExecution,
    pub journal: Journal,
    pub protection_update: Arc<Mutex<()>>,
    pub margin_update: Arc<Mutex<()>>,
    markets: Arc<TestnetMarketCatalog>,
    recovery: watch::Sender<()>,
    recovery_progress: watch::Sender<RecoveryProgress>,
    reports: Reports,
}

impl LiveExecution {
    pub fn start(
        execution: TestnetExecution,
        mut events: TestnetExecutionEvents,
        journal: Journal,
        reports: Reports,
        markets: Arc<TestnetMarketCatalog>,
    ) -> Arc<Self> {
        let (recovery, requests) = watch::channel(());
        let (recovery_progress, _) = watch::channel(RecoveryProgress {
            state: RecoveryState::Initializing,
            last_error: None,
        });
        let live = Arc::new(Self {
            execution,
            journal,
            protection_update: Arc::new(Mutex::new(())),
            margin_update: Arc::new(Mutex::new(())),
            markets,
            recovery,
            recovery_progress,
            reports,
        });
        let reconnect = live.recovery.clone();
        tokio::spawn(async move {
            while events.next_reconnect().await.is_some() {
                reconnect.send_replace(());
            }
        });
        tokio::spawn(Arc::clone(&live).recover(requests));
        live
    }

    pub fn for_instrument(&self, instrument: &InstrumentAny) -> Self {
        let mut selected = self.clone();
        selected.execution = self.execution.for_instrument(instrument);
        selected
    }

    pub(crate) fn instruments(&self) -> &[InstrumentAny] {
        self.markets.instruments()
    }

    pub fn request_recovery(&self) {
        self.recovery.send_replace(());
    }

    pub(crate) async fn recovery_status(&self) -> Result<RecoveryStatus, CommandError> {
        let (regular, native) = self
            .journal
            .unconfirmed_counts()
            .await
            .map_err(recovery_query_error)?;
        let connected = self.execution.execution_connected();
        let progress = self.recovery_progress.borrow();
        let pending_count = regular.saturating_add(native);
        let state = if !connected || (progress.state == RecoveryState::Ready && pending_count > 0) {
            RecoveryState::WaitingForReconciliation
        } else {
            progress.state
        };
        Ok(RecoveryStatus {
            state,
            pending_count,
            native_unconfirmed_count: native,
            account_configured: true,
            execution_connected: connected,
            last_error: progress.last_error.clone(),
        })
    }

    pub(crate) async fn pending_orders(&self) -> Result<PendingOrders, CommandError> {
        self.journal
            .unconfirmed_orders()
            .await
            .map_err(recovery_query_error)
    }

    pub fn journal_error(&self, operation: &'static str, error: JournalError) {
        self.status(ExecutionStatus::OrderJournalError {
            operation,
            reason: error.to_string(),
        });
    }

    async fn recover(self: Arc<Self>, mut requests: watch::Receiver<()>) {
        loop {
            requests.borrow_and_update();
            self.recovery_progress.send_modify(|progress| {
                progress.state = RecoveryState::Initializing;
            });
            let (orders, fills) = tokio::join!(self.recover_orders(), self.recover_fills());
            let complete = orders.as_ref().is_ok_and(|complete| *complete) && fills.is_ok();
            let last_error = orders
                .err()
                .or_else(|| fills.err())
                .map(|error| error.chars().take(240).collect());
            self.recovery_progress.send_replace(RecoveryProgress {
                state: if complete {
                    RecoveryState::Ready
                } else {
                    RecoveryState::WaitingForReconciliation
                },
                last_error,
            });
            if complete {
                if requests.changed().await.is_err() {
                    break;
                }
            } else {
                tokio::select! {
                    _ = sleep(RECOVERY_RETRY) => {},
                    result = requests.changed() => if result.is_err() { break; },
                }
            }
        }
    }

    async fn recover_orders(&self) -> Result<bool, String> {
        let pending = match self.journal.pending().await {
            Ok(pending) => pending,
            Err(error) => {
                self.journal_error("read_pending", error);
                return Err("Could not read unresolved orders from the order journal".into());
            }
        };
        let mut complete = true;
        let mut first_error = None;
        for cloid in pending {
            match timeout(
                REQUEST_TIMEOUT,
                self.execution.order_status_for_recovery(&cloid),
            )
            .await
            {
                Ok(Ok(Some(status))) => match self.journal.record_recovery(&cloid, &status).await {
                    Ok(true) => self.status(ExecutionStatus::OrderRecovered { cloid, status }),
                    Ok(false) => {}
                    Err(error) => {
                        first_error.get_or_insert_with(|| {
                            format!("Could not record recovered order {cloid}: {error}")
                        });
                        self.journal_error("reconcile_order", error);
                    }
                },
                Ok(Ok(None)) => {
                    self.status(ExecutionStatus::OrderRecoveryPending { cloid });
                    complete = false;
                }
                Ok(Err(error)) => {
                    let reason = format!("Order {cloid}: {error}");
                    self.recovery_error(reason.clone());
                    first_error.get_or_insert(reason);
                }
                Err(_) => {
                    let reason = format!("Order {cloid}: status request timed out");
                    self.recovery_error(reason.clone());
                    first_error.get_or_insert(reason);
                }
            }
        }
        first_error.map_or(Ok(complete), Err)
    }

    async fn recover_fills(&self) -> Result<(), String> {
        match timeout(
            REQUEST_TIMEOUT,
            self.execution
                .account_fills_for_recovery(self.markets.instruments()),
        )
        .await
        {
            Ok(Ok(fills)) => {
                for fill in fills {
                    if let Err(error) = self.journal.record_fill(&fill).await {
                        let reason = format!("Could not record recovered fill: {error}");
                        self.journal_error("reconcile_fill", error);
                        return Err(reason);
                    }
                }
                Ok(())
            }
            Ok(Err(error)) => {
                let reason = format!("Recent fills: {error}");
                self.recovery_error(reason.clone());
                Err(reason)
            }
            Err(_) => {
                let reason = String::from("Recent fills request timed out");
                self.recovery_error(reason.clone());
                Err(reason)
            }
        }
    }

    fn status(&self, status: ExecutionStatus) {
        self.reports.send(Report::Execution(status));
    }

    fn recovery_error(&self, reason: String) {
        self.status(ExecutionStatus::OrderRecoveryError { reason });
    }
}

fn recovery_query_error(error: JournalError) -> CommandError {
    CommandError::new("order_journal_unavailable", error.to_string())
}
