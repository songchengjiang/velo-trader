// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use arc_swap::ArcSwapOption;
use nautilus_common::live::get_runtime;
use nautilus_network::{error::SendError, websocket::WebSocketClient};
use tokio::{
    sync::{Semaphore, mpsc, oneshot},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

use super::{
    client::PostRequestError,
    messages::{HyperliquidWsRequest, PostRequest, PostResponse},
    order_guard::{OrderDenial, OrderGate, OrderGuard},
    post::PostRouter,
    rate_limits::WebSocketRateLimits,
};
use crate::http::error::Error;

const MAX_QUEUED_ACTIONS: usize = 256;
type DispatchResult = Result<oneshot::Receiver<PostResponse>, PostRequestError>;

#[derive(Debug)]
pub(super) struct ActionWriter {
    connection: OrderGate,
    queue: ArcSwapOption<mpsc::Sender<QueuedAction>>,
    slots: Arc<Semaphore>,
}

#[derive(Debug)]
pub(super) struct QueuedAction {
    id: u64,
    payload: String,
    epoch: u64,
    deadline: Instant,
    guard: OrderGuard,
    connection: OrderGuard,
    caller_cancelled: CancellationToken,
    claimed: Arc<AtomicBool>,
    dispatch: oneshot::Sender<DispatchResult>,
}

impl ActionWriter {
    pub(super) fn new(limit: usize, connection: OrderGate) -> Self {
        Self {
            connection,
            queue: ArcSwapOption::empty(),
            slots: Arc::new(Semaphore::new(limit)),
        }
    }

    pub(super) fn open_queue(&self) -> mpsc::Receiver<QueuedAction> {
        let (tx, rx) = mpsc::channel(MAX_QUEUED_ACTIONS);
        self.queue.store(Some(Arc::new(tx)));
        rx
    }

    pub(super) fn close_queue(&self) {
        self.queue.store(None);
    }

    pub(super) async fn submit(
        &self,
        id: u64,
        request: PostRequest,
        epoch: u64,
        timeout: Duration,
        order_guard: Option<&OrderGuard>,
    ) -> Result<PostResponse, PostRequestError> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| not_sent(OrderDenial::PostQueueTimeout))?;
        let connection = OrderGuard::acquire([self.connection.clone()]).map_err(not_sent)?;
        let mut guard = connection.clone();
        if let Some(order_guard) = order_guard {
            guard.extend(order_guard);
        }
        guard.check().map_err(not_sent)?;
        let payload = serde_json::to_string(&HyperliquidWsRequest::Post { id, request }).map_err(
            |error| PostRequestError::BeforeDispatch(Error::transport(error.to_string())),
        )?;

        let queue = self
            .queue
            .load_full()
            .ok_or_else(|| not_sent(OrderDenial::Disconnected))?;
        let caller_cancelled = CancellationToken::new();
        let _cancel_on_drop = caller_cancelled.drop_guard_ref();
        let claimed = Arc::new(AtomicBool::new(false));
        let (dispatch, mut dispatched) = oneshot::channel();
        queue
            .try_send(QueuedAction {
                id,
                payload,
                epoch,
                deadline,
                guard: guard.clone(),
                connection: connection.clone(),
                caller_cancelled: caller_cancelled.clone(),
                claimed: claimed.clone(),
                dispatch,
            })
            .map_err(|error| {
                not_sent(match error {
                    mpsc::error::TrySendError::Full(_) => OrderDenial::PostQueueFull,
                    mpsc::error::TrySendError::Closed(_) => OrderDenial::Disconnected,
                })
            })?;

        let result = tokio::select! {
            biased;
            result = &mut dispatched => result,
            denial = guard.invalidated() => {
                if !claimed.swap(true, Ordering::AcqRel) {
                    return Err(not_sent(denial));
                }
                // Account/market changes after dispatch don't invalidate its receipt.
                tokio::select! {
                    biased;
                    result = &mut dispatched => result,
                    _ = connection.invalidated() => return Err(disconnected_after_write()),
                    () = sleep_until(deadline) => return Err(PostRequestError::AfterDispatch(Error::Timeout)),
                }
            }
            () = sleep_until(deadline) => {
                return Err(if claimed.swap(true, Ordering::AcqRel) {
                    PostRequestError::AfterDispatch(Error::Timeout)
                } else {
                    not_sent(OrderDenial::PostQueueTimeout)
                });
            }
        };
        let response = result.map_err(|_| {
            if claimed.load(Ordering::Acquire) {
                disconnected_after_write()
            } else {
                not_sent(OrderDenial::Disconnected)
            }
        })??;
        tokio::select! {
            biased;
            result = response => result.map_err(|_| disconnected_after_write()),
            _ = connection.invalidated() => Err(disconnected_after_write()),
            () = sleep_until(deadline) => Err(PostRequestError::AfterDispatch(Error::Timeout)),
        }
    }

    pub(super) async fn run(
        &self,
        mut queue: mpsc::Receiver<QueuedAction>,
        socket: &WebSocketClient,
        rate_limits: &WebSocketRateLimits,
        router: &Arc<PostRouter>,
    ) {
        let writer_stopped = CancellationToken::new();
        let _stop_on_drop = writer_stopped.drop_guard_ref();
        while let Some(mut action) = queue.recv().await {
            let result = self
                .write(&mut action, socket, rate_limits, router, &writer_stopped)
                .await;
            let _ = action.dispatch.send(result);
        }
        // Queue closure can precede transport shutdown. The owning handler ends
        // this writer's lifetime when it stops using the socket.
        std::future::pending().await
    }

    async fn write(
        &self,
        action: &mut QueuedAction,
        socket: &WebSocketClient,
        rate_limits: &WebSocketRateLimits,
        router: &Arc<PostRouter>,
        writer_stopped: &CancellationToken,
    ) -> DispatchResult {
        let reserve = async {
            // Only this serial writer takes action slots. Wait for capacity without
            // counting a rate-limited action as sent, or spending a rate token early.
            drop(
                self.slots
                    .acquire()
                    .await
                    .expect("the action budget never closes"),
            );
            let venue_slot = router.reserve_slot().await?;
            rate_limits.acquire_message().await;
            let action_slot = self
                .slots
                .clone()
                .try_acquire_owned()
                .expect("the serial writer has the available slot");
            Ok::<_, Error>((action_slot, venue_slot))
        };
        let (action_slot, venue_slot) = tokio::select! {
            biased;
            denial = action.guard.invalidated() => return Err(not_sent(denial)),
            () = sleep_until(action.deadline) => return Err(not_sent(OrderDenial::PostQueueTimeout)),
            () = action.caller_cancelled.cancelled() => return Err(not_sent(OrderDenial::PostQueueTimeout)),
            permits = reserve => permits.map_err(PostRequestError::BeforeDispatch)?,
        };

        // The registration owns the permits independently of the caller's receipt
        // deadline. An action may still be outstanding after that receipt expires.
        let registration = CancellationToken::new();
        let response = router
            .register_reserved(action.id, &registration, venue_slot, Some(action_slot))
            .await
            .map_err(PostRequestError::BeforeDispatch)?;
        let id = action.id;
        let cleanup_router = router.clone();
        let connection = action.connection.clone();
        let cleanup_registration = registration.clone();
        let writer_stopped = writer_stopped.clone();
        let writing = CancellationToken::new();
        let _writing = writing.clone().drop_guard();
        get_runtime().spawn(async move {
            tokio::select! {
                () = cleanup_registration.cancelled() => return,
                _ = connection.invalidated() => {},
                () = writer_stopped.cancelled() => {},
            }
            writing.cancelled().await;
            cleanup_router
                .cancel_registration(id, &cleanup_registration)
                .await;
        });
        let result = self.write_registered(action, socket).await;
        if matches!(&result, Err(PostRequestError::BeforeDispatch(_))) {
            router.cancel_registration(action.id, &registration).await;
        }
        result.map(|()| response)
    }

    async fn write_registered(
        &self,
        action: &mut QueuedAction,
        socket: &WebSocketClient,
    ) -> Result<(), PostRequestError> {
        if action.caller_cancelled.is_cancelled() || action.claimed.swap(true, Ordering::AcqRel) {
            return Err(not_sent(OrderDenial::PostQueueTimeout));
        }
        action.guard.check().map_err(not_sent)?;
        if !socket.is_active() || socket.connection_epoch() != action.epoch {
            return Err(not_sent(OrderDenial::Disconnected));
        }
        if Instant::now() >= action.deadline {
            return Err(not_sent(OrderDenial::PostQueueTimeout));
        }
        // A transport write error may leave delivery undetermined. Keep the
        // registration until the venue responds or this connection ends.
        socket
            .send_text_on_connection(std::mem::take(&mut action.payload), None, action.epoch)
            .await
            .map_err(|error| match error {
                SendError::ConnectionChanged | SendError::Closed | SendError::Timeout => {
                    not_sent(OrderDenial::Disconnected)
                }
                SendError::BufferFull => not_sent(OrderDenial::PostQueueFull),
                _ => PostRequestError::AfterDispatch(Error::transport(error.to_string())),
            })
    }
}

fn not_sent(denial: OrderDenial) -> PostRequestError {
    PostRequestError::BeforeDispatch(Error::OrderNotSent(denial))
}

fn disconnected_after_write() -> PostRequestError {
    PostRequestError::AfterDispatch(Error::transport(
        "execution WebSocket disconnected before the action response",
    ))
}
