use std::{
    sync::{Arc, Mutex},
    thread,
};

use rusqlite::Connection;
use tokio::sync::{mpsc, oneshot};

#[cfg(test)]
use crate::strategy::latency_probe;

use super::{
    JournalError, Observations,
    risk::{RiskAdmission, RiskAdmissionError, commit_risk_batch},
};

const WRITE_QUEUE_CAPACITY: usize = 256;
const MAX_ADMISSION_BATCH: usize = 32;

type Job = Box<dyn FnOnce(&mut Connection, &str) + Send>;

#[derive(Clone)]
pub(super) struct Writer {
    queue: mpsc::Sender<Work>,
}

enum Work {
    Admit(Admission),
    Run(Job),
}

struct Admission {
    request: RiskAdmission,
    reply: oneshot::Sender<Result<(), RiskAdmissionError>>,
    #[cfg(test)]
    queued: Option<std::time::Instant>,
}

impl Writer {
    pub(super) fn start(
        name: &str,
        connection: Connection,
        account: Arc<str>,
        memory: Arc<Mutex<Observations>>,
    ) -> Result<Self, JournalError> {
        let (queue, receiver) = mpsc::channel(WRITE_QUEUE_CAPACITY);
        thread::Builder::new()
            .name(name.into())
            .spawn(move || write_loop(connection, &account, &memory, receiver))
            .map_err(JournalError::WriterStart)?;
        Ok(Self { queue })
    }

    pub(super) async fn admit(&self, request: RiskAdmission) -> Result<(), RiskAdmissionError> {
        let (reply, result) = oneshot::channel();
        self.queue
            .send(Work::Admit(Admission {
                request,
                reply,
                #[cfg(test)]
                queued: latency_probe::now(),
            }))
            .await
            .map_err(|_| JournalError::WriterStopped)?;
        result.await.map_err(|_| JournalError::WriterStopped)?
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        run: impl FnOnce(&mut Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        let (reply, result) = oneshot::channel();
        self.queue
            .send(Work::Run(Box::new(move |connection, account| {
                let _ = reply.send(run(connection, account));
            })))
            .await
            .map_err(|_| JournalError::WriterStopped)?;
        result.await.map_err(|_| JournalError::WriterStopped)?
    }
}

fn write_loop(
    mut connection: Connection,
    account: &str,
    memory: &Mutex<Observations>,
    mut queue: mpsc::Receiver<Work>,
) {
    let mut next = None;
    while let Some(work) = next.take().or_else(|| queue.blocking_recv()) {
        match work {
            Work::Run(job) => job(&mut connection, account),
            Work::Admit(order) => {
                // Requests that arrived during the preceding write share a commit. Other
                // foreground writes (like pause) keep their place in the queue.
                let mut batch = vec![order];
                while batch.len() < MAX_ADMISSION_BATCH {
                    match queue.try_recv() {
                        Ok(Work::Admit(order)) => batch.push(order),
                        Ok(work) => {
                            next = Some(work);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                commit_admissions(&mut connection, account, memory, batch);
            }
        }
    }
}

fn commit_admissions(
    connection: &mut Connection,
    account: &str,
    memory: &Mutex<Observations>,
    batch: Vec<Admission>,
) {
    let (requests, replies): (Vec<_>, Vec<_>) = batch
        .into_iter()
        .map(|order| {
            #[cfg(test)]
            latency_probe::elapsed("journal_admission_queue", order.queued);
            (order.request, order.reply)
        })
        .unzip();
    match commit_risk_batch(connection, account, &requests) {
        Ok(results) => {
            for ((reply, result), request) in replies.into_iter().zip(results).zip(requests) {
                let result = result.and_then(|()| {
                    let mut memory = memory.lock().map_err(|_| JournalError::Poisoned)?;
                    for intent in request.intents {
                        let owner = intent.owner();
                        memory.track(
                            intent.cloid,
                            intent.client_order_id,
                            Some(request.instrument.clone()),
                            None,
                            owner,
                        )?;
                    }
                    Ok(())
                });
                let _ = reply.send(result);
            }
        }
        Err(error) => {
            let error = Arc::new(error);
            for reply in replies {
                let _ = reply.send(Err(JournalError::Batch(Arc::clone(&error)).into()));
            }
        }
    }
}
