// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use arc_swap::ArcSwapOption;
use nautilus_network::{error::SendError, websocket::WebSocketClient};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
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
use crate::{http::error::Error, velo::PRIORITY_RESERVED_WS_ACTION_SLOTS};

const MAX_QUEUED_ACTIONS: usize = 256;
type DispatchResult = Result<oneshot::Receiver<PostResponse>, PostRequestError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ActionPriority {
    Priority,
    Normal,
}

#[derive(Debug)]
struct ActionQueues {
    priority: mpsc::Sender<QueuedAction>,
    normal: mpsc::Sender<QueuedAction>,
}

#[derive(Debug)]
pub(super) struct ActionReceivers {
    priority: mpsc::Receiver<QueuedAction>,
    normal: mpsc::Receiver<QueuedAction>,
}

enum WriteOutcome {
    Finished(DispatchResult),
    Preempted(Option<QueuedAction>),
}

#[derive(Debug)]
pub(super) struct ActionWriter {
    connection: OrderGate,
    queues: ArcSwapOption<ActionQueues>,
    total_slots: Arc<Semaphore>,
    normal_slots: Arc<Semaphore>,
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
        let limit = limit.max(1);
        let reserved = if limit > PRIORITY_RESERVED_WS_ACTION_SLOTS {
            PRIORITY_RESERVED_WS_ACTION_SLOTS
        } else {
            limit / 4
        };
        let normal_limit = limit - reserved;
        Self {
            connection,
            queues: ArcSwapOption::empty(),
            total_slots: Arc::new(Semaphore::new(limit)),
            normal_slots: Arc::new(Semaphore::new(normal_limit)),
        }
    }

    pub(super) fn open_queue(&self) -> ActionReceivers {
        let (prio_tx, prio_rx) = mpsc::channel(MAX_QUEUED_ACTIONS);
        let (norm_tx, norm_rx) = mpsc::channel(MAX_QUEUED_ACTIONS);
        self.queues.store(Some(Arc::new(ActionQueues {
            priority: prio_tx,
            normal: norm_tx,
        })));
        ActionReceivers {
            priority: prio_rx,
            normal: norm_rx,
        }
    }

    pub(super) fn close_queue(&self) {
        self.queues.store(None);
    }

    pub(super) async fn submit(
        &self,
        id: u64,
        request: PostRequest,
        epoch: u64,
        timeout: Duration,
        order_guard: Option<&OrderGuard>,
        priority: ActionPriority,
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

        let queues = self
            .queues
            .load_full()
            .ok_or_else(|| not_sent(OrderDenial::Disconnected))?;
        let queue = match priority {
            ActionPriority::Priority => &queues.priority,
            ActionPriority::Normal => &queues.normal,
        };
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
        mut queues: ActionReceivers,
        socket: &WebSocketClient,
        rate_limits: &WebSocketRateLimits,
        router: &Arc<PostRouter>,
    ) {
        let mut conn_watch = self.connection.subscribe();
        let mut pending_normal: Option<QueuedAction> = None;

        loop {
            // Drain priority actions first to prevent any head-of-line blocking.
            if let Ok(mut prio) = queues.priority.try_recv() {
                if let WriteOutcome::Finished(result) = self
                    .write_action(&mut prio, None, None, socket, rate_limits, router)
                    .await
                {
                    let _ = prio.dispatch.send(result);
                }
                continue;
            }

            if let Some(mut normal) = pending_normal.take() {
                if let Ok(normal_permit) = self.normal_slots.clone().try_acquire_owned() {
                    match self
                        .write_action(
                            &mut normal,
                            Some(normal_permit),
                            Some(&mut queues.priority),
                            socket,
                            rate_limits,
                            router,
                        )
                        .await
                    {
                        WriteOutcome::Finished(result) => {
                            let _ = normal.dispatch.send(result);
                        }
                        WriteOutcome::Preempted(Some(mut prio)) => {
                            pending_normal = Some(normal);
                            if let WriteOutcome::Finished(result) = self
                                .write_action(&mut prio, None, None, socket, rate_limits, router)
                                .await
                            {
                                let _ = prio.dispatch.send(result);
                            }
                        }
                        WriteOutcome::Preempted(None) => {
                            let _ = normal
                                .dispatch
                                .send(Err(not_sent(OrderDenial::Disconnected)));
                            break;
                        }
                    }
                    continue;
                }

                let acquire_normal = self.normal_slots.clone().acquire_owned();
                tokio::pin!(acquire_normal);
                enum WaitOutcome {
                    Priority(Option<QueuedAction>),
                    Disconnected,
                    ConnChanged,
                    NormalSlot(OwnedSemaphorePermit),
                    Failed(PostRequestError),
                }
                let outcome = tokio::select! {
                    biased;
                    prio = queues.priority.recv() => WaitOutcome::Priority(prio),
                    changed = conn_watch.changed() => {
                        if changed.is_ok() && !conn_watch.borrow_and_update().ready {
                            WaitOutcome::Disconnected
                        } else {
                            WaitOutcome::ConnChanged
                        }
                    }
                    denial = normal.guard.invalidated() => WaitOutcome::Failed(not_sent(denial)),
                    () = sleep_until(normal.deadline) => WaitOutcome::Failed(not_sent(OrderDenial::PostQueueTimeout)),
                    () = normal.caller_cancelled.cancelled() => WaitOutcome::Failed(not_sent(OrderDenial::PostQueueTimeout)),
                    permit = &mut acquire_normal => {
                        WaitOutcome::NormalSlot(permit.expect("normal action budget never closes"))
                    }
                };
                match outcome {
                    WaitOutcome::Priority(Some(mut prio)) => {
                        pending_normal = Some(normal);
                        if let WriteOutcome::Finished(result) = self
                            .write_action(&mut prio, None, None, socket, rate_limits, router)
                            .await
                        {
                            let _ = prio.dispatch.send(result);
                        }
                    }
                    WaitOutcome::Priority(None) => {
                        let _ = normal
                            .dispatch
                            .send(Err(not_sent(OrderDenial::Disconnected)));
                        break;
                    }
                    WaitOutcome::Disconnected => {
                        router.cancel_all_actions().await;
                        let _ = normal
                            .dispatch
                            .send(Err(not_sent(OrderDenial::Disconnected)));
                    }
                    WaitOutcome::ConnChanged => {
                        pending_normal = Some(normal);
                    }
                    WaitOutcome::NormalSlot(normal_permit) => {
                        match self
                            .write_action(
                                &mut normal,
                                Some(normal_permit),
                                Some(&mut queues.priority),
                                socket,
                                rate_limits,
                                router,
                            )
                            .await
                        {
                            WriteOutcome::Finished(result) => {
                                let _ = normal.dispatch.send(result);
                            }
                            WriteOutcome::Preempted(Some(mut prio)) => {
                                pending_normal = Some(normal);
                                if let WriteOutcome::Finished(result) = self
                                    .write_action(&mut prio, None, None, socket, rate_limits, router)
                                    .await
                                {
                                    let _ = prio.dispatch.send(result);
                                }
                            }
                            WriteOutcome::Preempted(None) => {
                                let _ = normal
                                    .dispatch
                                    .send(Err(not_sent(OrderDenial::Disconnected)));
                                break;
                            }
                        }
                    }
                    WaitOutcome::Failed(err) => {
                        let _ = normal.dispatch.send(Err(err));
                    }
                }
                continue;
            }

            tokio::select! {
                biased;
                prio = queues.priority.recv() => {
                    let Some(mut prio) = prio else { break };
                    if let WriteOutcome::Finished(result) = self
                        .write_action(&mut prio, None, None, socket, rate_limits, router)
                        .await
                    {
                        let _ = prio.dispatch.send(result);
                    }
                }
                changed = conn_watch.changed() => {
                    if changed.is_ok() && !conn_watch.borrow_and_update().ready {
                        router.cancel_all_actions().await;
                    }
                }
                normal = queues.normal.recv() => {
                    let Some(normal) = normal else { break };
                    pending_normal = Some(normal);
                }
            }
        }

        // Queue closure can precede transport shutdown. Keep watching connection
        // invalidation so in-flight permits release on disconnect without per-action tasks.
        while conn_watch.changed().await.is_ok() {
            if !conn_watch.borrow_and_update().ready {
                router.cancel_all_actions().await;
            }
        }
        router.cancel_all_actions().await;
        std::future::pending().await
    }

    async fn write_action(
        &self,
        action: &mut QueuedAction,
        normal_permit: Option<OwnedSemaphorePermit>,
        mut priority_rx: Option<&mut mpsc::Receiver<QueuedAction>>,
        socket: &WebSocketClient,
        rate_limits: &WebSocketRateLimits,
        router: &Arc<PostRouter>,
    ) -> WriteOutcome {
        let reserve = async {
            // Only this serial writer takes total action slots. Wait for capacity without
            // counting a rate-limited action as sent, or spending a rate token early.
            drop(
                self.total_slots
                    .acquire()
                    .await
                    .expect("the action budget never closes"),
            );
            let venue_slot = router.reserve_slot().await?;
            rate_limits.acquire_message().await;
            let action_slot = self
                .total_slots
                .clone()
                .try_acquire_owned()
                .expect("the serial writer has the available slot");
            Ok::<_, Error>((action_slot, venue_slot))
        };
        let (action_slot, venue_slot) = tokio::select! {
            biased;
            prio = async {
                match priority_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => return WriteOutcome::Preempted(prio),
            denial = action.guard.invalidated() => return WriteOutcome::Finished(Err(not_sent(denial))),
            () = sleep_until(action.deadline) => return WriteOutcome::Finished(Err(not_sent(OrderDenial::PostQueueTimeout))),
            () = action.caller_cancelled.cancelled() => return WriteOutcome::Finished(Err(not_sent(OrderDenial::PostQueueTimeout))),
            permits = reserve => match permits {
                Ok(p) => p,
                Err(err) => return WriteOutcome::Finished(Err(PostRequestError::BeforeDispatch(err))),
            },
        };

        // The registration owns the permits independently of the caller's receipt
        // deadline. Bulk epoch/disconnect cleanup replaces per-action spawned tasks.
        let registration = CancellationToken::new();
        let response = match router
            .register_reserved(
                action.id,
                &registration,
                Some(action.epoch),
                venue_slot,
                Some(action_slot),
                normal_permit,
            )
            .await
        {
            Ok(resp) => resp,
            Err(err) => return WriteOutcome::Finished(Err(PostRequestError::BeforeDispatch(err))),
        };
        let result = self.write_registered(action, socket).await;
        if matches!(&result, Err(PostRequestError::BeforeDispatch(_))) {
            router.cancel_registration(action.id, &registration).await;
        } else if action.connection.check().is_err() {
            // Connection dropped right after write; bulk cleanup frees permits promptly.
            router.cancel_all_actions().await;
        }
        WriteOutcome::Finished(result.map(|()| response))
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures_util::{SinkExt, StreamExt};
    use nautilus_network::websocket::{WebSocketClient, WebSocketConfig};
    use tokio::{
        net::TcpListener,
        sync::mpsc,
        time::{Duration, timeout},
    };
    use tokio_tungstenite::tungstenite::Message;

    use super::*;
    use crate::{
        http::models::{HyperliquidExchangeAction, HyperliquidExchangeRequest, HyperliquidSignature},
        websocket::messages::{PostResponse, PostResponsePayload},
    };

    fn dummy_action_request(nonce: u64) -> HyperliquidExchangeRequest<HyperliquidExchangeAction> {
        HyperliquidExchangeRequest::new(
            HyperliquidExchangeAction::Cancel {
                cancels: vec![],
                fast: None,
            },
            nonce,
            HyperliquidSignature {
                r: "0x01".to_owned().into(),
                s: "0x02".to_owned().into(),
                v: 27,
            },
        )
    }

    #[tokio::test]
    async fn queued_strategy_request_is_revoked_even_if_pause_and_resume_coalesce() {
        use crate::velo::HyperliquidExecutionGates;
        use nautilus_model::identifiers::StrategyId;

        let gates = HyperliquidExecutionGates::new();
        gates.mark_connected();
        gates.mark_recovery_ready();
        let writer = ActionWriter::new(64, gates.connection.clone());
        let mut queues = writer.open_queue();
        let a = StrategyId::from("STRAT-A");
        let b = StrategyId::from("STRAT-B");
        let now = || nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        let old = now();
        let guard = gates
            .acquire_strategy_order_guard([(b, old), (a, old)])
            .unwrap();
        let other = gates.acquire_strategy_order_guard([(b, old)]).unwrap();
        let request = writer.submit(
            1,
            PostRequest::Action {
                payload: dummy_action_request(1),
            },
            0,
            Duration::from_secs(5),
            Some(&guard),
            ActionPriority::Normal,
        );
        tokio::pin!(request);
        assert!(futures_util::poll!(&mut request).is_pending());
        let queued = queues.normal.try_recv().unwrap();
        gates.opening.set_strategy_paused(a.as_str(), true);
        assert!(gates.acquire_strategy_order_guard([(a, now())]).is_err());
        assert!(gates.acquire_strategy_order_guard([]).is_ok());
        assert!(gates.acquire_cancel_guard().is_ok());
        gates.opening.set_strategy_paused(a.as_str(), false);
        assert!(matches!(
            timeout(Duration::from_secs(1), request).await.unwrap(),
            Err(PostRequestError::BeforeDispatch(Error::OrderNotSent(
                OrderDenial::StrategyInvalidated
            )))
        ));
        assert_eq!(queued.guard.check(), Err(OrderDenial::StrategyInvalidated));
        assert!(gates.acquire_strategy_order_guard([(a, old)]).is_err());
        assert!(gates.acquire_strategy_order_guard([(a, now())]).is_ok());
        assert!(other.check().is_ok());
    }

    #[tokio::test]
    async fn priority_cancel_dispatches_without_blocking_when_normal_queue_saturated() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (seen_tx, mut seen_rx) = mpsc::unbounded_channel::<u64>();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text)
                    && let Some(id) = v.get("id").and_then(|x| x.as_u64())
                {
                    let _ = seen_tx.send(id);
                    // Hold all 48 normal orders in-flight; answer only the priority cancel (id == 999).
                    if id == 999 {
                        let reply = serde_json::json!({
                            "channel": "post",
                            "data": {
                                "id": id,
                                "response": {
                                    "type": "action",
                                    "payload": {"status": "ok", "response": {"type": "default"}}
                                }
                            }
                        });
                        let _ = ws.send(Message::Text(reply.to_string().into())).await;
                    }
                }
            }
        });

        let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<String>();
        let config = WebSocketConfig {
            url: format!("ws://{addr}"),
            headers: vec![],
            heartbeat_interval_secs: None,
            heartbeat_payload: None,
            heartbeat_timeout_secs: None,
            connect_timeout_ms: Some(2_000),
            reconnect_delay_initial_ms: Some(100),
            reconnect_delay_max_ms: Some(500),
            reconnect_backoff_factor: Some(1.5),
            reconnect_jitter_ms: Some(10),
            reconnect_max_attempts: Some(1),
            idle_timeout_ms: None,
            writer_capacity: None,
            backend: Default::default(),
            proxy_url: None,
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        };
        let message_handler = Arc::new(move |msg: nautilus_network::Message| {
            if let nautilus_network::Message::Text(text) = msg {
                let _ = msg_tx.send(String::from_utf8_lossy(&text).into_owned());
            }
        });
        let socket = Arc::new(
            WebSocketClient::builder()
                .config(config)
                .message_handler(message_handler)
                .connect()
                .await
                .unwrap(),
        );
        let epoch = socket.connection_epoch();
        let conn_gate = OrderGate::new(OrderDenial::Disconnected);
        conn_gate.open(conn_gate.state().generation);

        let writer = Arc::new(ActionWriter::new(64, conn_gate.clone()));
        let receivers = writer.open_queue();
        let router = PostRouter::new();
        let rate_limits = Arc::new(WebSocketRateLimits::new());

        let router_rx = Arc::clone(&router);
        let reader_task = tokio::spawn(async move {
            while let Some(text) = msg_rx.recv().await {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text)
                    && let Some(data) = v.get("data")
                    && let Some(id) = data.get("id").and_then(|x| x.as_u64())
                {
                    let payload = data["response"]["payload"].clone();
                    router_rx
                        .complete(PostResponse {
                            id,
                            response: PostResponsePayload::Action { payload },
                        })
                        .await;
                }
            }
        });

        let writer_run = Arc::clone(&writer);
        let router_run = Arc::clone(&router);
        let socket_run = Arc::clone(&socket);
        let rl_run = Arc::clone(&rate_limits);
        let run_task = tokio::spawn(async move {
            writer_run
                .run(receivers, &socket_run, &rl_run, &router_run)
                .await;
        });

        // Saturate all 48 normal slots (64 total - 16 reserved for priority) + 1 queued 49th normal order.
        let mut normal_tasks = Vec::new();
        for id in 1..=49u64 {
            let w = Arc::clone(&writer);
            normal_tasks.push(tokio::spawn(async move {
                w.submit(
                    id,
                    PostRequest::Action {
                        payload: dummy_action_request(id),
                    },
                    epoch,
                    Duration::from_secs(5),
                    None,
                    ActionPriority::Normal,
                )
                .await
            }));
        }

        // Wait until all 48 normal slots are dispatched to the wire.
        let mut received_normal = 0usize;
        while received_normal < 48 {
            let id = timeout(Duration::from_secs(2), seen_rx.recv())
                .await
                .expect("48 normal actions should dispatch")
                .unwrap();
            assert!((1..=49).contains(&id));
            received_normal += 1;
        }
        // Confirm the 49th normal action is blocked waiting for a normal slot.
        assert!(
            timeout(Duration::from_millis(50), seen_rx.recv())
                .await
                .is_err(),
            "49th normal action must wait once 48 normal slots are saturated"
        );

        // Now submit a priority cancel: it MUST bypass the saturated normal queue and succeed immediately!
        let prio_res = timeout(
            Duration::from_millis(500),
            writer.submit(
                999,
                PostRequest::Action {
                    payload: dummy_action_request(999),
                },
                epoch,
                Duration::from_secs(2),
                None,
                ActionPriority::Priority,
            ),
        )
        .await
        .expect("priority cancel must dispatch without waiting for normal slots")
        .expect("priority cancel should receive response");
        assert_eq!(prio_res.id, 999);

        // Disconnect closes connection gate and releases all 48 in-flight permits cleanly.
        conn_gate.close();
        for t in normal_tasks {
            let _ = timeout(Duration::from_secs(1), t).await;
        }
        run_task.abort();
        reader_task.abort();
        server.abort();
    }
}
