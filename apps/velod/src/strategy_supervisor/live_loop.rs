use std::{
    collections::{BTreeMap, VecDeque},
    io,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::BarType,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};
use velo_command::{
    strategy::{
        BookSnapshot, StrategyExecutionEvent, StrategyMarketCallbacks, StrategyState,
        StrategyStatus,
    },
    strategy_wire::{Session, StepBatch, WireRequest, WireTradeAction, build_bar_type_table},
};
use velo_engine_core::{
    backtest_strategy_core::{bounded_message, publish_strategy_status, synthetic_order_denied},
    bridge::{
        BridgeLiveWaiters, BridgeMarketEvent, BridgeSubscriptions, BridgeTelemetry, MarketMailbox,
        VeloStrategyBridge,
    },
    strategy_staging::StagedStrategy,
};
use velod::paper_sim::{offline_paper_fixture_ticks, parse_candle_bar_type};

use super::{
    FIXTURE_INTERVAL,
    async_host::AsyncHost,
    process::{WireHostHandshake, spawn_and_handshake},
    registry::{
        Control, ControlAction, ControlReply, RunCounters, SupervisorBackend, apply_bridge_drops,
        apply_run_counters, check_run_epoch, error, stop_outcome,
    },
};

#[expect(clippy::too_many_arguments)]
pub(super) async fn supervise_async(
    executable: PathBuf,
    staged: StagedStrategy,
    instruments: Vec<InstrumentAny>,
    roles: Vec<(String, InstrumentId)>,
    bar_type: Option<BarType>,
    backend: SupervisorBackend,
    run_id: String,
    run_epoch: u64,
    epoch_gate: Arc<AtomicU64>,
    telemetry: BridgeTelemetry,
    counters: Arc<RunCounters>,
    pre_handshake: Option<WireHostHandshake>,
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<Option<ControlReply>> {
    let primary_id = instruments[0].id();
    let extra_instruments: Vec<InstrumentId> =
        instruments.iter().skip(1).map(Instrument::id).collect();
    let all_instrument_ids: Vec<InstrumentId> = instruments.iter().map(Instrument::id).collect();
    let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
    let frozen_flag = Arc::new(AtomicBool::new(false));

    let mut attached_live_strategy = false;
    let startup = {
        let start = async {
            let handshake = match pre_handshake {
                Some(h) => h,
                None => {
                    spawn_and_handshake(
                        &executable,
                        backend.environment(),
                        staged.source.path(),
                        staged.indicators.as_ref().map(|dir| dir.path()),
                        backend.pending_trade_limit(),
                        None,
                    )
                    .await?
                }
            };
            let callbacks = handshake.callbacks;
            let indicators = handshake.indicators.clone();
            let param_schema = handshake.param_schema.clone();
            let initial_params = handshake.initial_params.clone();
            let mut host = AsyncHost::from_handshake(
                handshake,
                strategy_id,
                instruments.clone(),
                backend.clone(),
                run_epoch,
                Arc::clone(&epoch_gate),
            );
            status.send_modify(|current| {
                current.param_version = 1;
                current.params = initial_params.clone();
                current.param_schema = param_schema;
                current.run_epoch = run_epoch;
            });
            let execution_callbacks = host.execution_callbacks;
            if indicators.inputs.bar && bar_type.is_none() {
                let _ = host.terminate().await;
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Strategy bar indicator has no timeframe; pass `candle <interval>`",
                ));
            }
            let mut indicator_bars = BTreeMap::new();
            for timeframe in indicators.timeframes {
                let bt = match parse_candle_bar_type(primary_id, &timeframe) {
                    Ok(bt) => bt,
                    Err(e) => {
                        let _ = host.terminate().await;
                        return Err(io::Error::new(io::ErrorKind::InvalidInput, e.message));
                    }
                };
                indicator_bars.insert(timeframe, bt);
            }
            let subscribed = StrategyMarketCallbacks {
                quote: callbacks.quote || indicators.inputs.quote,
                trade: callbacks.trade || indicators.inputs.trade,
                book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
                bar: bar_type.is_some() && (callbacks.bar || indicators.inputs.bar),
                mark_funding: callbacks.mark_funding,
                timer_ms: callbacks.timer_ms,
            };
            if !subscribed.bar {
                status.send_modify(|current| current.candle_interval = None);
            }

            let bound_bar_type = subscribed.bar.then_some(bar_type).flatten();
            let bar_type_table = build_bar_type_table(bound_bar_type, &indicator_bars);
            let all_bars = bar_type_table.clone();

            let session_sub = StrategyMarketCallbacks {
                bar: !bar_type_table.is_empty(),
                ..subscribed
            };
            let session = if roles.is_empty() && all_instrument_ids.len() == 1 {
                Session::single(primary_id, session_sub)
            } else {
                let subs = vec![session_sub; roles.len()];
                Session::multi(roles.clone(), subs)
            };

            let (startup_trades, startup_logs) = match host
                .callback(WireRequest::Start {
                    session,
                    bar_type: bound_bar_type,
                    indicator_bars,
                    bar_type_table,
                    initial_params,
                })
                .await
            {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = host.terminate().await;
                    return Err(err);
                }
            };

            let (stream, exec_stream) = match &backend {
                SupervisorBackend::Live { .. } => {
                    let slot = match backend.live_slot() {
                        Ok(slot) => slot,
                        Err(e) => {
                            let _ = host.terminate().await;
                            return Err(io::Error::other(e.message));
                        }
                    };
                    let ctx = slot.ctx;
                    let mailbox = MarketMailbox::new(all_instrument_ids.clone());
                    let (exec_tx, exec_rx) = mpsc::unbounded_channel();
                    let subs = BridgeSubscriptions {
                        instrument_id: primary_id,
                        extra_instruments,
                        quotes: subscribed.quote || subscribed.timer_ms.is_some(),
                        trades: subscribed.trade,
                        book_deltas: subscribed.book_deltas,
                        bar_types: all_bars,
                        mark_funding: subscribed.mark_funding,
                        timer_ms: subscribed.timer_ms,
                    };
                    let bridge = VeloStrategyBridge::new_live(
                        strategy_id,
                        subs,
                        Arc::clone(&mailbox),
                        exec_tx,
                        BridgeLiveWaiters::new(),
                        ctx.risk_gate(),
                        telemetry.clone(),
                    );
                    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
                        let _ = host.terminate().await;
                        return Ok(StartupOutcome::Stop(None));
                    }
                    if let Err(e) = ctx.attach_strategy(bridge) {
                        let _ = host.terminate().await;
                        return Err(io::Error::other(e.message));
                    }
                    attached_live_strategy = true;
                    (
                        MarketFeedStream::Mailbox { mailbox },
                        execution_callbacks.then_some(exec_rx),
                    )
                }
                SupervisorBackend::OfflinePaperFixture => {
                    let ticks = offline_paper_fixture_ticks(primary_id, &all_bars);
                    let filtered: VecDeque<BridgeMarketEvent> = ticks
                        .into_iter()
                        .filter(|ev| match ev {
                            BridgeMarketEvent::Quote(_) => subscribed.quote,
                            BridgeMarketEvent::Trade(_) => subscribed.trade,
                            BridgeMarketEvent::BookDeltas(_) => subscribed.book_deltas,
                            BridgeMarketEvent::Bar(_) => !all_bars.is_empty(),
                        })
                        .collect();
                    let group_size = (subscribed.quote as usize)
                        + (subscribed.trade as usize)
                        + (subscribed.book_deltas as usize)
                        + all_bars.len();
                    (
                        MarketFeedStream::Fixture {
                            events: filtered,
                            group_size: group_size.max(1),
                            in_group: 0,
                            next_due: Instant::now(),
                        },
                        None,
                    )
                }
                _ => {
                    let _ = host.terminate().await;
                    return Err(io::Error::other("Invalid backend for async supervisor"));
                }
            };

            Ok::<_, io::Error>(StartupOutcome::Ready(
                Box::new(host),
                stream,
                exec_stream,
                startup_trades,
                startup_logs,
                subscribed.timer_ms,
            ))
        };
        tokio::pin!(start);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break StartupOutcome::Stop(None),
                control = commands.recv() => {
                    let Some(control) = control else { break StartupOutcome::Stop(None) };
                    match control {
                        Control::Lifecycle { action: ControlAction::Stop, reply } => {
                            if !reply.is_closed() {
                                break StartupOutcome::Stop(Some(reply));
                            }
                        }
                        Control::Lifecycle { reply, .. }
                        | Control::UpdateParams { reply, .. } => {
                            let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                        }
                    }
                }
                result = &mut start => break result?,
            }
        }
    };

    let (mut host, mut feed, mut exec_rx, startup_trades, startup_logs, timer_ms) = match startup {
        StartupOutcome::Ready(host, feed, exec_rx, trades, logs, timer_ms) => {
            (*host, feed, exec_rx, trades, logs, timer_ms)
        }
        StartupOutcome::Stop(reply) => {
            frozen_flag.store(true, Ordering::Release);
            detach_live(&backend, attached_live_strategy, strategy_id);
            return stop_outcome(reply, Ok(()));
        }
    };

    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
        frozen_flag.store(true, Ordering::Release);
        detach_live(&backend, attached_live_strategy, strategy_id);
        let _ = host.terminate().await;
        return stop_outcome(None, Ok(()));
    }

    let mut logs = VecDeque::new();
    publish_strategy_status(status, &mut logs, startup_logs, |current| {
        current.state = StrategyState::Running;
    });

    // Dispatch any trades emitted during `on_start` asynchronously (Fire-and-Forget).
    let mut pending_denials: VecDeque<StrategyExecutionEvent> = VecDeque::new();
    dispatch_and_collect_denials(&host, strategy_id, &startup_trades, &mut pending_denials);

    let mut timer = timer_ms.map(|ms| {
        let mut iv = tokio::time::interval(Duration::from_millis(ms.max(1)));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        iv
    });

    let loop_result: io::Result<Option<ControlReply>> = async {
        loop {
            let running = status.borrow().state == StrategyState::Running;
            let has_denials = running && host.execution_callbacks && !pending_denials.is_empty();

            tokio::select! {
                biased;
                _ = &mut stopping => return Ok(None),
                control = commands.recv() => {
                    let Some(control) = control else { return Ok(None) };
                    let state = status.borrow().state;
                    match control {
                        Control::Lifecycle { action, reply } => {
                            if reply.is_closed() { continue; }
                            let next = match action {
                                ControlAction::Pause if state == StrategyState::Running => {
                                    frozen_flag.store(true, Ordering::Release);
                                    StrategyState::Paused
                                }
                                ControlAction::Resume if state == StrategyState::Paused => {
                                    frozen_flag.store(false, Ordering::Release);
                                    feed.on_resume();
                                    StrategyState::Running
                                }
                                ControlAction::Stop => {
                                    frozen_flag.store(true, Ordering::Release);
                                    return Ok(Some(reply));
                                }
                                _ => {
                                    let _ = reply.send(Err(error(
                                        "invalid_strategy_state",
                                        "This control does not apply to the current strategy state",
                                    )));
                                    continue;
                                }
                            };
                            status.send_modify(|current| {
                                current.state = next;
                                apply_bridge_drops(current, &telemetry);
                                apply_run_counters(current, &counters);
                            });
                            let _ = reply.send(Ok(status.borrow().clone()));
                        }
                        Control::UpdateParams {
                            updates,
                            expected_version,
                            reply,
                        } => {
                            if reply.is_closed() { continue; }
                            if !matches!(state, StrategyState::Running | StrategyState::Paused) {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "Parameters can only be updated while running or paused",
                                )));
                                continue;
                            }
                            match host.update_params(updates, expected_version).await {
                                Ok(Ok((version, params, param_logs))) => {
                                    publish_strategy_status(status, &mut logs, param_logs, |current| {
                                        current.param_version = version;
                                        current.params = params;
                                        apply_bridge_drops(current, &telemetry);
                                        apply_run_counters(current, &counters);
                                    });
                                    let _ = reply.send(Ok(status.borrow().clone()));
                                }
                                Ok(Err(cmd_err)) => {
                                    let _ = reply.send(Err(cmd_err));
                                }
                                Err(io_err) => {
                                    let _ = reply.send(Err(error(
                                        "strategy_control_failed",
                                        bounded_message(&io_err.to_string()),
                                    )));
                                    return Err(io_err);
                                }
                            }
                        }
                    }
                }
                exit = host.child.wait() => {
                    return Err(io::Error::other(format!("Strategy host exited unexpectedly ({})", exit?)));
                }
                _ = std::future::ready(()), if has_denials => {
                    let mut batch = StepBatch::default();
                    while let Some(ev) = pending_denials.pop_front() {
                        batch.execution_events.push(ev);
                    }
                    drain_exec_rx(&mut exec_rx, &host, &frozen_flag, &mut batch.execution_events);
                    feed.drain_if_mailbox(&mut batch);
                    execute_step_batch(
                        &mut host,
                        strategy_id,
                        batch,
                        &counters,
                        status,
                        &mut logs,
                        &mut pending_denials,
                    )
                    .await?;
                }
                exec_ev = async { exec_rx.as_mut().unwrap().recv().await }, if exec_rx.is_some() => {
                    let Some(ev) = exec_ev else {
                        exec_rx = None;
                        continue;
                    };
                    if running
                        && !frozen_flag.load(Ordering::Acquire)
                        && check_run_epoch(host.run_epoch, &host.epoch_gate).is_ok()
                        && host.should_deliver_exec_event(&ev)
                    {
                        let mut batch = StepBatch::default();
                        while let Some(denial) = pending_denials.pop_front() {
                            batch.execution_events.push(denial);
                        }
                        batch.execution_events.push(ev);
                        drain_exec_rx(&mut exec_rx, &host, &frozen_flag, &mut batch.execution_events);
                        feed.drain_if_mailbox(&mut batch);
                        execute_step_batch(
                            &mut host,
                            strategy_id,
                            batch,
                            &counters,
                            status,
                            &mut logs,
                            &mut pending_denials,
                        )
                        .await?;
                    }
                }
                _ = async { timer.as_mut().unwrap().tick().await }, if running && timer.is_some() => {
                    let mut batch = StepBatch::default();
                    let now_ms = get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000;
                    batch.timer_now_ms = Some(now_ms);
                    while let Some(denial) = pending_denials.pop_front() {
                        batch.execution_events.push(denial);
                    }
                    drain_exec_rx(&mut exec_rx, &host, &frozen_flag, &mut batch.execution_events);
                    feed.drain_if_mailbox(&mut batch);
                    execute_step_batch(
                        &mut host,
                        strategy_id,
                        batch,
                        &counters,
                        status,
                        &mut logs,
                        &mut pending_denials,
                    )
                    .await?;
                }
                ready = feed.wait_and_drain(), if running => {
                    let Some(mut batch) = ready else {
                        return Ok(None);
                    };
                    if batch.is_empty() {
                        continue;
                    }
                    while let Some(denial) = pending_denials.pop_front() {
                        batch.execution_events.push(denial);
                    }
                    drain_exec_rx(&mut exec_rx, &host, &frozen_flag, &mut batch.execution_events);
                    execute_step_batch(
                        &mut host,
                        strategy_id,
                        batch,
                        &counters,
                        status,
                        &mut logs,
                        &mut pending_denials,
                    )
                    .await?;
                }
            }
        }
    }
    .await;

    frozen_flag.store(true, Ordering::Release);

    let reply = match loop_result {
        Ok(r) => r,
        Err(e) => {
            detach_live(&backend, attached_live_strategy, strategy_id);
            let _ = host.terminate().await;
            return Err(e);
        }
    };

    let (stop_logs, stopped) = host.stop().await;
    detach_live(&backend, attached_live_strategy, strategy_id);
    publish_strategy_status(status, &mut logs, stop_logs, |current| {
        apply_bridge_drops(current, &telemetry);
        apply_run_counters(current, &counters);
    });
    stop_outcome(reply, stopped)
}

fn drain_exec_rx(
    exec_rx: &mut Option<mpsc::UnboundedReceiver<StrategyExecutionEvent>>,
    host: &AsyncHost,
    frozen_flag: &AtomicBool,
    out: &mut Vec<StrategyExecutionEvent>,
) {
    let Some(rx) = exec_rx.as_mut() else {
        return;
    };
    while let Ok(ev) = rx.try_recv() {
        if !frozen_flag.load(Ordering::Acquire)
            && check_run_epoch(host.run_epoch, &host.epoch_gate).is_ok()
            && host.should_deliver_exec_event(&ev)
        {
            out.push(ev);
        }
    }
}

fn dispatch_and_collect_denials(
    host: &AsyncHost,
    strategy_id: StrategyId,
    actions: &[WireTradeAction],
    pending_denials: &mut VecDeque<StrategyExecutionEvent>,
) {
    if actions.is_empty() {
        return;
    }
    let denials = host.dispatch_trades(actions);
    if host.execution_callbacks && !denials.is_empty() {
        let ts_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
        for (cloid, inst_id, err) in denials {
            pending_denials.push_back(synthetic_order_denied(
                strategy_id,
                inst_id,
                &cloid,
                &err,
                ts_ns,
            ));
        }
    }
}

async fn execute_step_batch(
    host: &mut AsyncHost,
    strategy_id: StrategyId,
    batch: StepBatch,
    counters: &RunCounters,
    status: &watch::Sender<StrategyStatus>,
    logs: &mut VecDeque<String>,
    pending_denials: &mut VecDeque<StrategyExecutionEvent>,
) -> io::Result<()> {
    let q_cnt = batch.quotes.len() as u64;
    let t_cnt = batch.trades.len() as u64;
    let b_cnt = batch.book_deltas.len() as u64;
    let bar_cnt = batch.bars.len() as u64;
    for q in &batch.quotes {
        host.last_quotes.insert(q.instrument_id, *q);
    }

    let (trades, step_logs) = host.callback(WireRequest::StepBatch(Box::new(batch))).await?;

    // Lock-free atomic counter updates — never lock `watch::Sender` on silent ticks!
    if q_cnt > 0 {
        counters.quotes_processed.fetch_add(q_cnt, Ordering::Relaxed);
    }
    if t_cnt > 0 {
        counters.trades_processed.fetch_add(t_cnt, Ordering::Relaxed);
    }
    if b_cnt > 0 {
        counters
            .book_updates_processed
            .fetch_add(b_cnt, Ordering::Relaxed);
    }
    if bar_cnt > 0 {
        counters.bars_processed.fetch_add(bar_cnt, Ordering::Relaxed);
    }
    if !step_logs.is_empty() {
        publish_strategy_status(status, logs, step_logs, |current| {
            current.last_error = None;
        });
    }

    dispatch_and_collect_denials(host, strategy_id, &trades, pending_denials);
    Ok(())
}

pub(super) fn detach_live(backend: &SupervisorBackend, attached: bool, strategy_id: StrategyId) {
    if attached && let Ok(slot) = backend.live_slot() {
        let _ = slot.ctx.remove_strategy(&strategy_id);
    }
}

enum StartupOutcome {
    Ready(
        Box<AsyncHost>,
        MarketFeedStream,
        Option<mpsc::UnboundedReceiver<StrategyExecutionEvent>>,
        Vec<WireTradeAction>,
        Vec<String>,
        Option<u64>,
    ),
    Stop(Option<ControlReply>),
}

pub(super) enum MarketFeedStream {
    Mailbox {
        mailbox: Arc<MarketMailbox>,
    },
    Fixture {
        events: VecDeque<BridgeMarketEvent>,
        group_size: usize,
        in_group: usize,
        next_due: Instant,
    },
}

impl MarketFeedStream {
    fn on_resume(&mut self) {
        match self {
            Self::Mailbox { mailbox } => mailbox.clear(),
            Self::Fixture { next_due, .. } => *next_due = Instant::now(),
        }
    }

    fn drain_if_mailbox(&self, batch: &mut StepBatch) {
        if let Self::Mailbox { mailbox } = self {
            let _ = mailbox.drain_into_batch(batch);
        }
    }

    async fn wait_and_drain(&mut self) -> Option<StepBatch> {
        match self {
            Self::Mailbox { mailbox } => {
                let mut batch = StepBatch::default();
                if mailbox.drain_into_batch(&mut batch) {
                    return Some(batch);
                }
                mailbox.notified().await;
                let _ = mailbox.drain_into_batch(&mut batch);
                Some(batch)
            }
            Self::Fixture {
                events,
                group_size,
                in_group,
                next_due,
            } => {
                if events.is_empty() {
                    std::future::pending::<()>().await;
                }
                if *in_group == 0 {
                    tokio::time::sleep_until(*next_due).await;
                }
                let ev = events.pop_front()?;
                *in_group += 1;
                if *in_group >= *group_size {
                    *in_group = 0;
                    *next_due = Instant::now() + FIXTURE_INTERVAL;
                }
                let mut batch = StepBatch::default();
                match ev {
                    BridgeMarketEvent::Quote(q) => {
                        batch.book_snapshots.push(BookSnapshot {
                            instrument_id: q.instrument_id,
                            bids: vec![(q.bid_price.as_f64(), q.bid_size.as_f64())],
                            asks: vec![(q.ask_price.as_f64(), q.ask_size.as_f64())],
                            ts_ms: q.ts_event.as_u64() / 1_000_000,
                        });
                        batch.quotes.push(q);
                    }
                    BridgeMarketEvent::Trade(t) => batch.trades.push(t),
                    BridgeMarketEvent::BookDeltas(d) => batch.book_deltas.push(*d),
                    BridgeMarketEvent::Bar(b) => batch.bars.push(b),
                }
                Some(batch)
            }
        }
    }
}
