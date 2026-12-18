//! Coalesce lifecycle changes without a disk wait in any trading callback.
use super::registry::SupervisorBackend;
use std::rc::{Rc, Weak};
use tokio::{
    sync::watch,
    task::{JoinHandle, spawn_blocking},
};
use velo_storage::run_history::RunHistory;

pub(super) struct HistoryWriter {
    sender: Rc<watch::Sender<RunHistory>>,
    task: JoinHandle<()>,
}

impl HistoryWriter {
    /// Runs, including aborted supervisors and launches still in preflight,
    /// only upgrade this weak pointer for synchronous lifecycle notifications.
    pub(super) fn downgrade(&self) -> Weak<watch::Sender<RunHistory>> {
        Rc::downgrade(&self.sender)
    }

    pub(super) async fn open(backend: &SupervisorBackend) -> Option<Self> {
        let environment = backend.environment();
        let account = match backend {
            SupervisorBackend::Live { state, .. } => state.borrow().ctx.strategy_account_scope(),
            SupervisorBackend::OfflinePaperFixture => "offline-fixture".to_owned(),
            SupervisorBackend::OfflineUnavailable(_) => return None,
        };
        let result = spawn_blocking(move || RunHistory::for_environment(environment, &account))
            .await
            .map_err(anyhow::Error::from)
            .and_then(|result| result);
        match result {
            Ok(history) => Some(Self::spawn(history)),
            Err(e) => {
                eprintln!("velod [strategy_history_disabled]: {e:#}");
                None
            }
        }
    }

    pub(super) fn spawn(history: RunHistory) -> Self {
        let (tx, mut rx) = watch::channel(history);
        // One writer owns the file. Complete each atomic replacement before
        // reading the newest snapshot so older writes cannot win a race.
        let task = tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                let snapshot = rx.borrow_and_update().clone();
                if let Err(e) = spawn_blocking(move || {
                    if let Err(e) = snapshot.save() {
                        eprintln!("velod [strategy_history_write_failed]: {e:#}");
                    }
                })
                .await
                {
                    eprintln!("velod [strategy_history_writer_failed]: {e}");
                }
            }
        });
        Self {
            sender: Rc::new(tx),
            task,
        }
    }

    pub(super) async fn close(self) {
        // A supervisor exceeding the shutdown budget never delivered a terminal
        // state. Keep it distinct from a confirmed stop.
        self.sender
            .send_if_modified(RunHistory::interrupt_unfinished);
        drop(self.sender);
        if let Err(e) = self.task.await {
            eprintln!("velod [strategy_history_shutdown_failed]: {e}");
        }
    }
}
