use super::{
    FIXTURE_INTERVAL,
    async_host::AsyncHost,
    driver::{ReadyStrategy, spawn_strategy},
    registry::{
        Control, ControlAction, ControlReply, RunCounters, SupervisorBackend, apply_bridge_drops,
        apply_run_counters, check_run_epoch, error, stop_outcome,
    },
};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::BarType,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};
use velo_command::{
    binding::RolePlan,
    strategy::{
        BookSnapshot, StrategyExecutionEvent, StrategyMarketCallbacks, StrategyState,
        StrategyStatus,
    },
    strategy_step::{Session, StepBatch, StepRequest, StrategyTradeAction, build_bar_type_table},
};
use velo_engine_core::{
    backtest_strategy_core::{bounded_message, publish_strategy_status, synthetic_order_denied},
    bridge::{
        BridgeLiveWaiters, BridgeMarketEvent, BridgeSubscriptions, BridgeTelemetry, MarketMailbox,
        VeloStrategyBridge,
    },
    role_gate::RoleGate,
    strategy_staging::StagedStrategy,
};
use velod::paper_sim::{offline_paper_fixture_ticks, parse_candle_bar_type};

#[expect(clippy::too_many_arguments)]
pub(super) async fn supervise_async(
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
    pre_handshake: Option<ReadyStrategy>,
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<Option<ControlReply>> {
    let primary_id = instruments[0].id();
    let extra_instruments: Vec<_> = instruments.iter().skip(1).map(Instrument::id).collect();
    let all_instrument_ids: Vec<_> = instruments.iter().map(Instrument::id).collect();
    let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
    let mut attached = false;

    let startup = {
        let start = async {
            let handshake = match pre_handshake {
                Some(h) => h,
                None => {
                    spawn_strategy(
                        staged.source.path(),
                        staged.indicators.as_ref().map(|d| d.path()),
                        backend.pending_trade_limit(),
                    )
                    .await?
                }
            };
            let (callbacks, indicators, param_schema, initial_params) = (
                handshake.callbacks,
                handshake.indicators.clone(),
                handshake.param_schema.clone(),
                handshake.initial_params.clone(),
            );
            let mut host = AsyncHost::from_handshake(
                handshake,
                strategy_id,
                instruments.clone(),
                backend.clone(),
                run_epoch,
                Arc::clone(&epoch_gate),
            );
            status.send_modify(|c| {
                c.param_version = 1;
                c.params = initial_params.clone();
                c.param_schema = param_schema;
                c.run_epoch = run_epoch;
            });
            let init = async {
                let role_map: BTreeMap<String, InstrumentId> = roles.iter().cloned().collect();
                let plan = RolePlan::compile(&indicators, &role_map)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
                let (
                    session,
                    bound_bar_type,
                    indicator_bars,
                    bar_type_table,
                    live_subs,
                    subscribed,
                    mailbox_ids,
                ) = if let Some(plan) = plan {
                    if bar_type.is_some() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "Role strategies declare bars per role, not via --candle",
                        ));
                    }
                    let ordered: Vec<InstrumentAny> = plan
                        .session
                        .instrument_table
                        .iter()
                        .map(|id| {
                            instruments
                                .iter()
                                .find(|i| i.id() == *id)
                                .cloned()
                                .ok_or_else(|| {
                                    io::Error::other(format!("missing bound instrument {id}"))
                                })
                        })
                        .collect::<io::Result<_>>()?;
                    let mut gate = RoleGate::new(plan, ordered.clone());
                    gate.bind_generation(run_epoch, Arc::clone(&epoch_gate));
                    if let SupervisorBackend::Live { .. } = &backend {
                        let slot = backend
                            .live_slot()
                            .map_err(|e| io::Error::other(e.message))?;
                        if let Some(mg) = slot.ctx.market_gate.clone() {
                            gate.live_with_clock(move || {
                                let s = mg.state();
                                (s.ready, s.generation, s.opened_ns)
                            });
                        } else {
                            gate.live_with_clock(|| (true, 1, 0));
                        }
                    }
                    let session = gate.plan.session.clone();
                    let indicator_bars = gate.plan.bars.clone();
                    let bar_type_table: Vec<BarType> = indicator_bars.values().copied().collect();
                    let subs =
                        gate.bridge_subscriptions(callbacks.mark_funding, callbacks.timer_ms);
                    let sub_flags = StrategyMarketCallbacks {
                        quote: subs.quotes,
                        trade: subs.trades,
                        book_deltas: subs.book_deltas,
                        bar: !bar_type_table.is_empty(),
                        mark_funding: callbacks.mark_funding,
                        timer_ms: callbacks.timer_ms,
                    };
                    let ids = session.instrument_table.clone();
                    host.instruments = ordered;
                    host.role_gate = Some(gate);
                    status.send_modify(|c| c.candle_interval = None);
                    (
                        session,
                        None,
                        indicator_bars,
                        bar_type_table,
                        subs,
                        sub_flags,
                        ids,
                    )
                } else {
                    if indicators.inputs.bar && bar_type.is_none() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "Strategy bar indicator has no timeframe; pass `candle <interval>`",
                        ));
                    }
                    let mut indicator_bars = BTreeMap::new();
                    for tf in indicators.timeframes {
                        let bt = parse_candle_bar_type(primary_id, &tf)
                            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))?;
                        indicator_bars.insert(tf, bt);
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
                        status.send_modify(|c| c.candle_interval = None);
                    }
                    let bound_bar_type = subscribed.bar.then_some(bar_type).flatten();
                    let bar_type_table = build_bar_type_table(bound_bar_type, &indicator_bars);
                    let session_sub = StrategyMarketCallbacks {
                        bar: !bar_type_table.is_empty(),
                        ..subscribed
                    };
                    let session = Session::single(primary_id, session_sub);
                    let subs = BridgeSubscriptions {
                        instrument_id: primary_id,
                        extra_instruments,
                        quotes: subscribed.quote
                            || subscribed.trade
                            || subscribed.bar
                            || subscribed.timer_ms.is_some(),
                        trades: subscribed.trade,
                        book_deltas: subscribed.book_deltas,
                        bar_types: bar_type_table.clone(),
                        mark_funding: subscribed.mark_funding,
                        timer_ms: subscribed.timer_ms,
                        role_gate: None,
                    };
                    (
                        session,
                        bound_bar_type,
                        indicator_bars,
                        bar_type_table,
                        subs,
                        subscribed,
                        all_instrument_ids.clone(),
                    )
                };
                let all_bars = bar_type_table.clone();
                let (startup_trades, startup_logs) = host
                    .callback(StepRequest::Start {
                        session,
                        bar_type: bound_bar_type,
                        indicator_bars,
                        bar_type_table,
                        initial_params,
                    })
                    .await?;
                let stream = match &backend {
                    SupervisorBackend::Live { .. } => {
                        let slot = backend
                            .live_slot()
                            .map_err(|e| io::Error::other(e.message))?;
                        let mailbox = MarketMailbox::strict_ordered(
                            mailbox_ids,
                            epoch_gate.clone(),
                            run_epoch,
                            slot.ctx.state_version(),
                            host.execution_callbacks,
                        );
                        let bridge = VeloStrategyBridge::new_live(
                            strategy_id,
                            live_subs,
                            Arc::clone(&mailbox),
                            None,
                            BridgeLiveWaiters::new(),
                            slot.ctx.risk_gate(),
                            telemetry.clone(),
                        );
                        if check_run_epoch(run_epoch, &epoch_gate).is_err() {
                            return Ok(None);
                        }
                        slot.ctx
                            .attach_strategy(bridge)
                            .map_err(|e| io::Error::other(e.message))?;
                        attached = true;
                        MarketFeedStream::Mailbox { mailbox }
                    }
                    SupervisorBackend::OfflinePaperFixture => {
                        let events: VecDeque<_> =
                            offline_paper_fixture_ticks(primary_id, &all_bars)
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
                        MarketFeedStream::Fixture {
                            events,
                            group_size: group_size.max(1),
                            in_group: 0,
                            next_due: Instant::now(),
                        }
                    }
                    _ => return Err(io::Error::other("Invalid backend for async supervisor")),
                };
                Ok::<_, io::Error>(Some((
                    stream,
                    startup_trades,
                    startup_logs,
                    subscribed.timer_ms,
                )))
            }
            .await;
            match init {
                Ok(Some((stream, trades, logs, timer_ms))) => Ok(StartupOutcome::Ready(
                    Box::new(host),
                    stream,
                    trades,
                    logs,
                    timer_ms,
                )),
                Ok(None) => {
                    let _ = host.terminate().await;
                    Ok(StartupOutcome::Stop(None))
                }
                Err(e) => {
                    let _ = host.terminate().await;
                    Err(e)
                }
            }
        };
        tokio::pin!(start);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break StartupOutcome::Stop(None),
                control = commands.recv() => match control {
                    None => break StartupOutcome::Stop(None),
                    Some(Control::Lifecycle { action: ControlAction::Stop, reply }) if !reply.is_closed() => break StartupOutcome::Stop(Some(reply)),
                    Some(Control::Lifecycle { action: ControlAction::Stop, .. }) => {}
                    Some(Control::Lifecycle { reply, .. } | Control::UpdateParams { reply, .. }) => {
                        let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                    }
                },
                result = &mut start => break result?,
            }
        }
    };

    let (host, feed, startup_trades, startup_logs, timer_ms) = match startup {
        StartupOutcome::Ready(h, f, t, l, ms) => (*h, f, t, l, ms),
        StartupOutcome::Stop(reply) => {
            detach_live(&backend, attached, strategy_id);
            return stop_outcome(reply, Ok(()));
        }
    };
    let mut lp = LiveLoop {
        host,
        strategy_id,
        feed,
        telemetry,
        counters,
        status,
        logs: VecDeque::new(),
        pending_denials: VecDeque::new(),
    };
    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
        detach_live(&backend, attached, strategy_id);
        let _ = lp.host.terminate().await;
        return stop_outcome(None, Ok(()));
    }

    publish_strategy_status(lp.status, &mut lp.logs, startup_logs, |c| {
        c.state = StrategyState::Running
    });
    lp.dispatch_trades(&startup_trades);
    let mut timer = timer_ms.map(|ms| {
        let mut iv = tokio::time::interval(Duration::from_millis(ms.max(1)));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        iv
    });

    let ingress = match &lp.feed {
        MarketFeedStream::Mailbox { mailbox } => Some(mailbox.clone()),
        MarketFeedStream::Fixture { .. } => None,
    };
    // Poll the timer alongside the callback future, including while the
    // strategy worker is busy. The fixture has no ordered ingress.
    let mut ordered_timer = ingress.as_ref().and_then(|_| timer.take());
    let publish_timers = async {
        if let (Some(mailbox), Some(interval)) = (&ingress, &mut ordered_timer) {
            loop {
                interval.tick().await;
                let now = get_atomic_clock_realtime().get_time_ns().as_millis();
                if mailbox.push_timer(now) {
                    return;
                }
            }
        }
        std::future::pending::<()>().await
    };
    let callbacks = async {
        loop {
            let running = lp.status.borrow().state == StrategyState::Running;
            check_run_epoch(run_epoch, &epoch_gate).map_err(|_| {
                io::Error::other("Strategy input overflow, stale frame or revoked generation")
            })?;
            let has_denials =
                running && lp.host.execution_callbacks && !lp.pending_denials.is_empty();
            tokio::select! {
                biased;
                _ = &mut stopping => return Ok(None),
                control = commands.recv() => {
                    let Some(control) = control else { return Ok(None) };
                    if let Some(reply) = lp.handle_control(control).await? {
                        return Ok(Some(reply));
                    }
                }
                exit = &mut lp.host.driver.exit => {
                    return Err(io::Error::other(format!("Strategy thread exited unexpectedly ({exit:?})")));
                }
                _ = std::future::ready(()), if has_denials => {
                    lp.flush_batch(StepBatch::default(), false).await?;
                }
                _ = tick_timer(&mut timer), if running && timer.is_some() => {
                    let now_ms = get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000;
                    lp.flush_batch(StepBatch {
                        timer_now_ms: Some(now_ms),
                        ..StepBatch::default()
                    }, false).await?;
                }
                ready = lp.feed.wait_and_drain(), if running => {
                    let Some(batch) = ready else { return Ok(None) };
                    check_run_epoch(run_epoch, &epoch_gate)
                        .map_err(|_| io::Error::other("Strategy mailbox expired"))?;
                    if !batch.is_empty() {
                        lp.flush_batch(batch, true).await?;
                    }
                }
            }
        }
    };
    let overload = async {
        match &ingress {
            Some(mailbox) => mailbox.wait_for_overload().await,
            None => std::future::pending::<()>().await,
        }
    };
    let loop_result: io::Result<Option<ControlReply>> = tokio::select! {
        biased;
        _ = overload => Err(io::Error::other("Strategy mailbox overflow or expired frame")),
        _ = publish_timers => Err(io::Error::other("Strategy timer delivery failed")),
        outcome = callbacks => outcome,
    };

    let reply = match loop_result {
        Ok(r) => r,
        Err(e) => {
            let _ = epoch_gate.compare_exchange(
                run_epoch,
                run_epoch.wrapping_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            let pending = if attached && let Ok(slot) = backend.live_slot() {
                slot.ctx
                    .cancel_strategy_orders_on_fault(strategy_id, run_epoch)
            } else {
                0
            };
            detach_live(&backend, attached, strategy_id);
            let _ = lp.host.terminate().await;
            return if pending == 0 {
                Err(e)
            } else {
                Err(io::Error::other(format!(
                    "Strategy {strategy_id} generation {run_epoch}: {pending} order(s) awaiting terminal confirmation at fault; {e}"
                )))
            };
        }
    };
    let (stop_logs, stopped) = lp.host.stop().await;
    detach_live(&backend, attached, strategy_id);
    publish_strategy_status(lp.status, &mut lp.logs, stop_logs, |c| {
        apply_bridge_drops(c, &lp.telemetry);
        apply_run_counters(c, &lp.counters);
    });
    stop_outcome(reply, stopped)
}

struct LiveLoop<'a> {
    host: AsyncHost,
    strategy_id: StrategyId,
    feed: MarketFeedStream,
    telemetry: BridgeTelemetry,
    counters: Arc<RunCounters>,
    status: &'a watch::Sender<StrategyStatus>,
    logs: VecDeque<String>,
    pending_denials: VecDeque<StrategyExecutionEvent>,
}

impl LiveLoop<'_> {
    async fn handle_control(&mut self, control: Control) -> io::Result<Option<ControlReply>> {
        let state = self.status.borrow().state;
        match control {
            Control::Lifecycle { action, reply } => {
                if reply.is_closed() {
                    return Ok(None);
                }
                let next = match action {
                    ControlAction::Pause if state == StrategyState::Running => {
                        if let MarketFeedStream::Mailbox { mailbox } = &self.feed {
                            mailbox.set_paused(true);
                        }
                        StrategyState::Paused
                    }
                    ControlAction::Resume if state == StrategyState::Paused => {
                        self.feed.on_resume();
                        StrategyState::Running
                    }
                    ControlAction::Stop => {
                        return Ok(Some(reply));
                    }
                    _ => {
                        let _ = reply.send(Err(error(
                            "invalid_strategy_state",
                            "This control does not apply to the current strategy state",
                        )));
                        return Ok(None);
                    }
                };
                self.status.send_modify(|c| {
                    c.state = next;
                    apply_bridge_drops(c, &self.telemetry);
                    apply_run_counters(c, &self.counters);
                });
                let _ = reply.send(Ok(self.status.borrow().clone()));
            }
            Control::UpdateParams {
                updates,
                expected_version,
                reply,
            } => {
                if reply.is_closed() {
                    return Ok(None);
                }
                if !matches!(state, StrategyState::Running | StrategyState::Paused) {
                    let _ = reply.send(Err(error(
                        "invalid_strategy_state",
                        "Parameters can only be updated while running or paused",
                    )));
                    return Ok(None);
                }
                // Parameters take effect after the previously queued frames only.
                if state == StrategyState::Running
                    && let MarketFeedStream::Mailbox { mailbox } = &self.feed
                {
                    let mailbox = mailbox.clone();
                    for _ in 0..mailbox.depth() {
                        let mut batch = StepBatch::default();
                        if !mailbox.drain_into_batch(&mut batch) {
                            return Err(io::Error::other("Expired strategy frame"));
                        }
                        self.flush_batch(batch, true).await?;
                    }
                }
                match self.host.update_params(updates, expected_version).await {
                    Ok(Ok((version, params, param_logs))) => {
                        publish_strategy_status(self.status, &mut self.logs, param_logs, |c| {
                            c.param_version = version;
                            c.params = params;
                            apply_bridge_drops(c, &self.telemetry);
                            apply_run_counters(c, &self.counters);
                        });
                        let _ = reply.send(Ok(self.status.borrow().clone()));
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
        Ok(None)
    }

    fn dispatch_trades(&mut self, actions: &[StrategyTradeAction]) {
        if actions.is_empty() {
            return;
        }
        let denials = self.host.dispatch_trades(actions);
        if self.host.execution_callbacks && !denials.is_empty() {
            let ts_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
            for (cloid, inst_id, err) in denials {
                self.pending_denials.push_back(synthetic_order_denied(
                    self.strategy_id,
                    inst_id,
                    &cloid,
                    &err,
                    ts_ns,
                ));
            }
        }
    }

    async fn flush_batch(&mut self, mut batch: StepBatch, from_feed: bool) -> io::Result<()> {
        batch
            .execution_events
            .retain(|ev| self.host.should_deliver_exec_event(ev));
        let state_version = match &self.feed {
            MarketFeedStream::Mailbox { mailbox } if from_feed => mailbox.frame_version(),
            _ => None,
        };
        batch
            .execution_events
            .extend(self.pending_denials.drain(..));
        if let Some(gate) = &self.host.role_gate {
            let reconn = gate.reconnect();
            let drop_ephemeral = !reconn.is_empty() || !gate.is_live_connected();
            batch.gaps.extend(reconn);
            batch
                .quotes
                .retain(|q| gate.accept_live(q.ts_init.as_u64()));
            batch
                .trades
                .retain(|t| gate.accept_live(t.ts_init.as_u64()));
            batch
                .book_deltas
                .retain(|d| gate.accept_live(d.ts_init.as_u64()));
            batch.bars.retain(|b| gate.accept_live(b.ts_init.as_u64()));
            if drop_ephemeral {
                batch.book_snapshots.clear();
                batch.mark_funding.clear();
            }
        }
        let (q_cnt, t_cnt, b_cnt, bar_cnt) = (
            batch.quotes.len() as u64,
            batch.trades.len() as u64,
            batch.book_deltas.len() as u64,
            batch.bars.len() as u64,
        );
        for q in &batch.quotes {
            self.host.last_quotes.insert(q.instrument_id, *q);
        }
        let (trades, step_logs) = self.host.callback_step_batch(&batch, state_version).await?;
        if let Some(gate) = &self.host.role_gate {
            for &gap in &batch.gaps {
                gate.gap(gap);
            }
            for d in &batch.book_deltas {
                gate.book(d);
            }
            for q in &batch.quotes {
                gate.quote(q);
            }
            for t in &batch.trades {
                gate.trade(t);
            }
            for b in &batch.bars {
                gate.bar(b);
            }
        }
        if q_cnt > 0 {
            self.counters
                .quotes_processed
                .fetch_add(q_cnt, Ordering::Relaxed);
        }
        if t_cnt > 0 {
            self.counters
                .trades_processed
                .fetch_add(t_cnt, Ordering::Relaxed);
        }
        if b_cnt > 0 {
            self.counters
                .book_updates_processed
                .fetch_add(b_cnt, Ordering::Relaxed);
        }
        if bar_cnt > 0 {
            self.counters
                .bars_processed
                .fetch_add(bar_cnt, Ordering::Relaxed);
        }
        if !step_logs.is_empty() {
            publish_strategy_status(self.status, &mut self.logs, step_logs, |c| {
                c.last_error = None
            });
        }
        self.dispatch_trades(&trades);
        Ok(())
    }
}

async fn tick_timer(timer: &mut Option<tokio::time::Interval>) {
    timer.as_mut().unwrap().tick().await;
}
fn detach_live(backend: &SupervisorBackend, attached: bool, strategy_id: StrategyId) {
    if attached && let Ok(slot) = backend.live_slot() {
        let _ = slot.ctx.remove_strategy(&strategy_id);
    }
}

enum StartupOutcome {
    Ready(
        Box<AsyncHost>,
        MarketFeedStream,
        Vec<StrategyTradeAction>,
        Vec<String>,
        Option<u64>,
    ),
    Stop(Option<ControlReply>),
}

enum MarketFeedStream {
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
