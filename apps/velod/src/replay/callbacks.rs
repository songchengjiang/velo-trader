use std::{io, sync::Mutex};

use tokio::sync::{mpsc, oneshot};
use velo_command::strategy::StrategyMarketCallbacks;

use crate::market_data::StrategyMarketEvent;

pub(crate) struct ReplayCallbacks(Mutex<Option<Vec<Listener>>>);

struct Listener {
    callbacks: StrategyMarketCallbacks,
    sender: mpsc::Sender<ReplayDelivery>,
}

pub(crate) struct ReplayDelivery {
    pub(crate) event: Option<StrategyMarketEvent>,
    pub(crate) done: oneshot::Sender<()>,
}

impl Default for ReplayCallbacks {
    fn default() -> Self {
        Self(Mutex::new(Some(Vec::new())))
    }
}

impl ReplayCallbacks {
    pub(crate) fn subscribe(
        &self,
        callbacks: StrategyMarketCallbacks,
    ) -> io::Result<mpsc::Receiver<ReplayDelivery>> {
        if callbacks.bar || callbacks.trade {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Replay Parquet supplies book and quote callbacks",
            ));
        }
        let mut listeners = self.0.lock().expect("replay callback registry poisoned");
        let listeners = listeners
            .as_mut()
            .ok_or_else(|| io::Error::other("Replay job has ended"))?;
        let (sender, receiver) = mpsc::channel(1);
        listeners.push(Listener { callbacks, sender });
        Ok(receiver)
    }

    pub(super) async fn deliver(&self, event: Option<StrategyMarketEvent>) {
        let listeners = {
            let mut guard = self.0.lock().expect("replay callback registry poisoned");
            let Some(listeners) = guard.as_mut() else {
                return;
            };
            listeners.retain(|listener| !listener.sender.is_closed());
            listeners
                .iter()
                .filter(|listener| match &event {
                    Some(StrategyMarketEvent::Quote(_)) => listener.callbacks.quote,
                    Some(StrategyMarketEvent::BookDeltas(_)) => listener.callbacks.book_deltas,
                    None => true,
                    _ => false,
                })
                .map(|listener| listener.sender.clone())
                .collect::<Vec<_>>()
        };
        // Serialize hosts in subscription order and wait for their commands before pacing the next frame.
        for listener in listeners {
            let (done, consumed) = oneshot::channel();
            if listener
                .send(ReplayDelivery {
                    event: event.clone(),
                    done,
                })
                .await
                .is_ok()
            {
                let _ = consumed.await;
            }
        }
    }

    pub(super) fn close(&self) {
        self.0
            .lock()
            .expect("replay callback registry poisoned")
            .take();
    }
}
