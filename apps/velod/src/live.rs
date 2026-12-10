use std::{sync::Arc, time::Duration};

use engine_dylib::hyperliquid::{
    ExecutionReport, OrderDenial, OrderGate, OrderGuard, OrderIdentity, SubmitError,
    TestnetExecution, TestnetExecutionEvent, TestnetExecutionEvents, TestnetMarketCatalog,
};
use nautilus_model::{
    identifiers::{InstrumentId, StrategyId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport},
};
use tokio::{
    sync::{Mutex, mpsc, watch},
    time::{sleep, timeout},
};
use velo_command::{
    protocol::{CommandError, PendingOrders, RecoveryState, RecoveryStatus},
    strategy::StrategyExecutionEvent,
};

use crate::{
    journal::{Journal, JournalError},
    reporting::{ExecutionStatus, Report, Reports},
};

mod ack_writer;
pub(crate) mod strategy_execution;
use strategy_execution::StrategyExecution;

const RECOVERY_RETRY: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(test)]
pub(crate) mod tests;

struct RecoveryProgress {
    state: RecoveryState,
    last_error: Option<String>,
    connection_generation: Option<u64>,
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
    recovery_gate: OrderGate,
    ack_flush_failed: Arc<Mutex<bool>>,
    strategy_execution: Arc<Mutex<StrategyExecution>>,
    reports: Reports,
}

impl LiveExecution {
    pub fn start(
        execution: TestnetExecution,
        events: TestnetExecutionEvents,
        journal: Journal,
        reports: Reports,
        markets: Arc<TestnetMarketCatalog>,
    ) -> Arc<Self> {
        let (recovery, requests) = watch::channel(());
        let (recovery_progress, _) = watch::channel(RecoveryProgress {
            state: RecoveryState::Initializing,
            last_error: None,
            connection_generation: None,
        });
        let live = Arc::new(Self {
            execution,
            journal,
            protection_update: Arc::new(Mutex::new(())),
            margin_update: Arc::new(Mutex::new(())),
            markets,
            recovery,
            recovery_progress,
            recovery_gate: OrderGate::new(OrderDenial::Recovering),
            ack_flush_failed: Arc::default(),
            strategy_execution: Arc::default(),
            reports,
        });
        tokio::spawn(Arc::clone(&live).consume_execution(events));
        tokio::spawn(Arc::clone(&live).write_acknowledgments());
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

    pub(crate) async fn subscribe_strategy_execution(
        &self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
    ) -> mpsc::Receiver<StrategyExecutionEvent> {
        self.strategy_execution
            .lock()
            .await
            .subscribe(strategy_id, instrument_id)
    }

    async fn consume_execution(self: Arc<Self>, mut events: TestnetExecutionEvents) {
        while let Some(event) = events.next_event().await {
            match event {
                TestnetExecutionEvent::Reconnected => self.request_recovery(),
                TestnetExecutionEvent::Reports(reports) => {
                    for report in reports {
                        let result = match report {
                            ExecutionReport::Order(report) => {
                                self.order_report(report, false).await
                            }
                            ExecutionReport::Fill(fill) => self.fill_report(fill, false).await,
                        };
                        if let Err(error) = result {
                            self.journal_error("private_execution_event", error);
                            self.request_recovery();
                        }
                    }
                }
            }
        }
    }

    pub(crate) async fn order_report(
        &self,
        report: OrderStatusReport,
        ack: bool,
    ) -> Result<(), JournalError> {
        if report.account_id != self.execution.account_id() {
            return Ok(());
        }
        let Some(instrument) = self.instrument(report.instrument_id) else {
            return Ok(());
        };
        self.strategy_execution
            .lock()
            .await
            .order(&self.journal, instrument, report, ack)
            .await
    }

    async fn fill_report(
        &self,
        report: FillReport,
        reconciliation: bool,
    ) -> Result<(), JournalError> {
        if report.account_id != self.execution.account_id() {
            return Ok(());
        }
        let Some(instrument) = self.instrument(report.instrument_id) else {
            return Ok(());
        };
        self.strategy_execution
            .lock()
            .await
            .fill(&self.journal, instrument, report, reconciliation)
            .await
    }

    pub(crate) async fn record_rejection(
        &self,
        identity: &OrderIdentity,
        error: &SubmitError,
    ) -> Result<(), JournalError> {
        let mut strategy_execution = self.strategy_execution.lock().await;
        let changed = self
            .journal
            .record_rejection(&identity.cloid, error.code)
            .await?;
        if changed && error.is_confirmed_venue_rejection() {
            strategy_execution
                .rejection(
                    &self.journal,
                    self.execution.account_id(),
                    self.execution.instrument().id(),
                    identity.client_order_id,
                    &error.message,
                )
                .await?;
        }
        Ok(())
    }

    fn instrument(&self, instrument_id: InstrumentId) -> Option<&InstrumentAny> {
        self.instruments()
            .iter()
            .find(|instrument| instrument.id() == instrument_id)
    }

    pub fn request_recovery(&self) {
        self.recovery_gate.close();
        self.recovery.send_replace(());
    }

    pub(crate) fn order_gates(&self) -> [OrderGate; 2] {
        [self.execution.connection_gate(), self.recovery_gate.clone()]
    }

    pub(crate) fn order_guard(
        &self,
        market: Option<&OrderGate>,
    ) -> Result<OrderGuard, CommandError> {
        let connection = self.execution.connection_gate();
        let state = connection.state();
        if !state.ready || !self.execution.execution_connected() {
            return Err(order_denial(OrderDenial::Disconnected));
        }
        if self.recovery_progress.borrow().connection_generation != Some(state.generation) {
            return Err(order_denial(OrderDenial::Recovering));
        }
        let guard = OrderGuard::acquire(self.order_gates().into_iter().chain(market.cloned()))
            .map_err(order_denial)?;
        if connection.state().generation != state.generation {
            return Err(order_denial(OrderDenial::Disconnected));
        }
        Ok(guard)
    }

    pub(crate) fn guarded(&self, guard: OrderGuard) -> Self {
        let mut scoped = self.clone();
        scoped.execution = scoped.execution.with_order_guard(guard);
        scoped
    }

    /// Interrupts read-only preparation for a request whose order lease has expired.
    pub(crate) async fn prepare_order<T>(
        &self,
        operation: impl Future<Output = Result<T, CommandError>>,
    ) -> Result<T, CommandError> {
        match self.execution.submission_guard() {
            Some(guard) => tokio::select! {
                biased;
                denial = guard.invalidated() => Err(order_denial(denial)),
                result = operation => result,
            },
            None => operation.await,
        }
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
        let current_generation = self.execution.connection_gate().state().generation;
        let state = if !connected
            || (progress.state == RecoveryState::Ready
                && (!self.recovery_gate.state().ready
                    || pending_count > 0
                    || progress.connection_generation != Some(current_generation)))
        {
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
            let gate_generation = self.recovery_gate.state().generation;
            let connection_gate = self.execution.connection_gate();
            let connection = connection_gate.state();
            self.recovery_progress.send_modify(|progress| {
                progress.state = RecoveryState::Initializing;
            });
            let reconciled = self.reconcile().await;
            let complete = reconciled.as_ref().is_ok_and(|complete| *complete)
                && connection.ready
                && connection_gate.state().ready
                && connection_gate.state().generation == connection.generation
                && self.recovery_gate.state().generation == gate_generation;
            let last_error = reconciled
                .err()
                .map(|error| error.chars().take(240).collect());
            self.recovery_progress.send_replace(RecoveryProgress {
                state: if complete {
                    RecoveryState::Ready
                } else {
                    RecoveryState::WaitingForReconciliation
                },
                last_error,
                connection_generation: complete.then_some(connection.generation),
            });
            if complete {
                self.recovery_gate.open(gate_generation);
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

    async fn reconcile(&self) -> Result<bool, String> {
        let flush_error = |error| format!("Could not persist order acknowledgments: {error}");
        self.flush_acknowledgments().await.map_err(flush_error)?;
        let (orders, fills) = tokio::join!(self.recover_orders(), self.recover_fills());
        let orders = orders?;
        fills?;
        let (_, native) = self
            .journal
            .unconfirmed_counts()
            .await
            .map_err(|error| format!("Could not read unconfirmed order counts: {error}"))?;
        self.flush_acknowledgments().await.map_err(flush_error)?;
        Ok(orders && native == 0)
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
                    Ok(advanced) => {
                        let order = &status["order"];
                        if let Some(oid) = order["oid"].as_u64()
                            && let Some(coin) = order["coin"].as_str()
                            && let Some(instrument) = self
                                .instruments()
                                .iter()
                                .find(|item| item.raw_symbol().as_str() == coin)
                        {
                            let result = self
                                .strategy_execution
                                .lock()
                                .await
                                .recovered_order(
                                    &self.journal,
                                    instrument,
                                    VenueOrderId::new(oid.to_string()),
                                )
                                .await;
                            if let Err(error) = result {
                                self.journal_error("reconcile_strategy_fill", error);
                            }
                        }
                        if advanced {
                            self.status(ExecutionStatus::OrderRecovered { cloid, status });
                        }
                    }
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
            Ok(Ok(mut fills)) => {
                fills.sort_by_key(|fill| fill.ts_event);
                for fill in fills {
                    if let Err(error) = self.fill_report(fill, true).await {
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

pub(crate) fn order_denial(denial: OrderDenial) -> CommandError {
    CommandError::new(denial.code(), denial.to_string())
}

pub(crate) fn is_order_denial(error: &CommandError) -> bool {
    matches!(
        error.code.as_str(),
        "execution_disconnected" | "execution_recovering" | "strategy_market_disconnected"
    )
}
