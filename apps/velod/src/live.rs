use std::{sync::Arc, time::Duration};

use engine_dylib::hyperliquid::{TestnetExecution, TestnetExecutionEvents, TestnetMarketCatalog};
use nautilus_model::instruments::InstrumentAny;
use tokio::{
    sync::{Mutex, watch},
    time::{sleep, timeout},
};

use crate::{
    journal::{Journal, JournalError},
    reporting::{ExecutionStatus, Report, Reports},
};

const RECOVERY_RETRY: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct LiveExecution {
    pub execution: TestnetExecution,
    pub journal: Journal,
    pub protection_update: Arc<Mutex<()>>,
    pub margin_update: Arc<Mutex<()>>,
    markets: Arc<TestnetMarketCatalog>,
    recovery: watch::Sender<()>,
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
        let live = Arc::new(Self {
            execution,
            journal,
            protection_update: Arc::new(Mutex::new(())),
            margin_update: Arc::new(Mutex::new(())),
            markets,
            recovery,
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

    pub fn request_recovery(&self) {
        self.recovery.send_replace(());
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
            let (orders_complete, fills_complete) =
                tokio::join!(self.recover_orders(), self.recover_fills());
            if orders_complete && fills_complete {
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

    async fn recover_orders(&self) -> bool {
        let pending = match self.journal.pending().await {
            Ok(pending) => pending,
            Err(error) => {
                self.journal_error("read_pending", error);
                return false;
            }
        };
        let mut complete = true;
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
                        self.journal_error("reconcile_order", error);
                        complete = false;
                    }
                },
                Ok(Ok(None)) => {
                    self.status(ExecutionStatus::OrderRecoveryPending { cloid });
                    complete = false;
                }
                Ok(Err(error)) => {
                    self.recovery_error(format!("Order {cloid}: {error}"));
                    complete = false;
                }
                Err(_) => {
                    self.recovery_error(format!("Order {cloid}: status request timed out"));
                    complete = false;
                }
            }
        }
        complete
    }

    async fn recover_fills(&self) -> bool {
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
                        self.journal_error("reconcile_fill", error);
                        return false;
                    }
                }
                true
            }
            Ok(Err(error)) => {
                self.recovery_error(format!("Recent fills: {error}"));
                false
            }
            Err(_) => {
                self.recovery_error("Recent fills request timed out".into());
                false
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
