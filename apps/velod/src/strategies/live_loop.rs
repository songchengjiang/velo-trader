use super::{
    FIXTURE_INTERVAL,
    async_host::AsyncHost,
    driver::{ReadyStrategy, spawn_strategy_for_run},
    registry::{
        Control, ControlAction, ControlReply, ParamReply, RunCounters, RunInterrupt,
        SupervisorBackend, apply_bridge_drops, apply_run_counters, check_run_epoch, error,
        stop_outcome,
    },
};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::BarType,
    enums::AggregationSource,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};
use velo_command::{
    manifest::BarSource,
    strategy::{
        BookSnapshot, StrategyExecutionEvent, StrategyMarketCallbacks, StrategyState,
        StrategyStatus,
    },
    strategy_step::{InputGap, StepBatch, StepRequest, StrategyTradeAction},
};
use velo_engine_core::{
    bridge::{
        BridgeMarketEvent, BridgeTelemetry, CompiledSession, MailboxDriver, MarketMailbox,
        SessionConfig, SessionDelivery, VeloStrategyBridge,
    },
    role_gate::PendingProgress,
    strategy_staging::StagedStrategy,
    strategy_status::{bounded_message, publish_strategy_status, synthetic_order_denied},
};
use velod::paper_sim::{offline_paper_fixture_ticks, parse_candle_bar_type_with_source};

fn indicator_bar(
    id: InstrumentId,
    timeframe: &str,
    source: BarSource,
    main: Option<BarType>,
) -> io::Result<BarType> {
    let input = parse_candle_bar_type_with_source(id, timeframe, source)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))?;
    // An indicator specifying the main period shares its selected price.
    Ok(main
        .filter(|bt| {
            bt.instrument_id() == id
                && bt.spec().step == input.spec().step
                && bt.spec().aggregation == input.spec().aggregation
        })
        .unwrap_or(input))
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn supervise_async(
    staged: StagedStrategy,
    instruments: Vec<InstrumentAny>,
    roles: Vec<(String, InstrumentId)>,
    bar_type: Option<BarType>,
    bar_source: BarSource,
    backend: SupervisorBackend,
    run: &RunInterrupt,
    telemetry: BridgeTelemetry,
    counters: Arc<RunCounters>,
    pre_handshake: Option<ReadyStrategy>,
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<Option<ControlReply>> {
    let (run_id, run_epoch, epoch_gate) = (&run.id, run.generation, run.gate.clone());
    let primary_id = instruments[0].id();
    let strategy_id = run.strategy_id();
    let mut attached = false;
    let startup = {
        let start = async {
            let handshake = match pre_handshake {
                Some(h) => h,
                None => {
                    spawn_strategy_for_run(
                        staged.source.path(),
                        staged.indicators.as_ref().map(|d| d.path()),
                        backend.pending_trade_limit(),
                        run_id,
                        run.stop.clone(),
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
                instruments,
                backend.clone(),
                run_epoch,
                Arc::clone(&epoch_gate),
                telemetry.metrics.clone(),
            );
            status.send_modify(|c| {
                c.param_version = 1;
                c.params = initial_params.clone();
                c.param_schema = param_schema;
                c.run_epoch = run_epoch;
            });
            let init = async {
                let CompiledSession {
                    session,
                    bar_type: bound_bar_type,
                    indicator_bars,
                    subscriptions: mut live_subs,
                    subscribed,
                } = SessionConfig {
                    delivery: SessionDelivery::Mailbox,
                    roles,
                    callbacks,
                    indicators: &indicators,
                    execution_callbacks: host.execution_callbacks,
                    bar_type,
                }
                .compile(
                    &mut host.instruments,
                    |plan| {
                        if bar_source == BarSource::Internal {
                            plan.map_bars(|bt| {
                                Ok(BarType::new(
                                    bt.instrument_id(),
                                    bt.spec(),
                                    AggregationSource::Internal,
                                ))
                            })
                            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
                        }
                        Ok(())
                    },
                    |id, main| {
                        if indicators.inputs.bar && main.is_none() {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "Strategy bar indicator has no timeframe; pass `candle <interval>`",
                            ));
                        }
                        let mut bars = BTreeMap::new();
                        for tf in &indicators.timeframes {
                            bars.insert(tf.clone(), indicator_bar(id, tf, bar_source, main)?);
                        }
                        Ok((main, bars))
                    },
                )?;
                if let Some(gate) = &mut live_subs.role_gate {
                    gate.bind_generation(run_epoch, Arc::clone(&epoch_gate));
                    if let SupervisorBackend::Live { .. } = &backend {
                        let slot = backend
                            .live_slot()
                            .map_err(|e| io::Error::other(e.message))?;
                        if let Some(mg) = slot.ctx.venue.market_gate.clone() {
                            gate.live_with_clock(move || {
                                let s = mg.state();
                                (s.ready, s.generation, s.opened_ns)
                            });
                        } else {
                            gate.live_with_clock(|| (true, 1, 0));
                        }
                    }
                    host.role_gate = Some(gate.clone());
                }
                if bound_bar_type.is_none() {
                    status.send_modify(|c| c.candle_interval = None);
                }
                // Pin Form A's feed before the snapshot and on_start. Form B
                // owns the same connection check in its RoleGate.
                if host.role_gate.is_none()
                    && let SupervisorBackend::Live { .. } = &backend
                {
                    host.single_feed = backend
                        .live_slot()
                        .map_err(|e| io::Error::other(e.message))?
                        .ctx
                        .venue
                        .market_gate
                        .map(|gate| (gate.clone(), gate.state()));
                }
                let market =
                    super::execution::initial_market(&backend, &host.instruments, &session)
                        .map_err(|e| io::Error::other(e.message))?;
                let (startup_trades, startup_logs) = host
                    .callback(StepRequest::Start {
                        session,
                        market: Box::new(market),
                        bar_type: bound_bar_type,
                        indicator_bars,
                        bar_type_table: live_subs.bar_types.clone(),
                        initial_params,
                    })
                    .await?;
                let stream = match &backend {
                    SupervisorBackend::Live { .. } => {
                        let slot = backend
                            .live_slot()
                            .map_err(|e| io::Error::other(e.message))?;
                        let mut mailbox = MarketMailbox::strict_ordered(
                            host.instruments.iter().map(Instrument::id).collect(),
                            epoch_gate.clone(),
                            run_epoch,
                            slot.ctx.state_version(),
                            host.execution_callbacks,
                        );
                        if indicators.conflate_quotes {
                            let audit =
                                if slot.ctx.execution.audit_log.path().as_os_str().is_empty() {
                                    let env = backend.environment();
                                    slot.ctx
                                        .execution
                                        .quote_audit
                                        .get_or_try_init(|| async move {
                                            tokio::task::spawn_blocking(move || {
                                                velo_storage::AuditLog::for_environment(env)
                                            })
                                            .await
                                            .map_err(io::Error::other)?
                                            .map_err(io::Error::other)
                                        })
                                        .await?
                                        .clone()
                                } else {
                                    slot.ctx.execution.audit_log.clone()
                                };
                            mailbox.enable_quote_conflation(
                                strategy_id,
                                audit,
                                slot.ctx.venue.market_gate.clone().map(|gate| {
                                    Arc::new(move || {
                                        let state = gate.state();
                                        state.ready.then_some(state.generation)
                                    })
                                        as Arc<dyn Fn() -> Option<u64> + Send + Sync>
                                }),
                            )?;
                        }
                        let bridge = VeloStrategyBridge::new(
                            strategy_id,
                            live_subs.with_quote_depth(),
                            MailboxDriver::new(Arc::clone(&mailbox)),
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
                        // The three-second fixture never reaches an internal
                        // candle boundary. Its canned bars are external only.
                        let mut fixture_bars = live_subs.bar_types;
                        fixture_bars.retain(BarType::is_externally_aggregated);
                        let events: VecDeque<_> =
                            offline_paper_fixture_ticks(primary_id, &fixture_bars)
                                .into_iter()
                                .filter(|ev| match ev {
                                    BridgeMarketEvent::Quote(_) => subscribed.quote,
                                    BridgeMarketEvent::Trade(_) => subscribed.trade,
                                    BridgeMarketEvent::BookDeltas(_) => subscribed.book_deltas,
                                    BridgeMarketEvent::Bar(_) => true,
                                })
                                .collect();
                        let group_size = (subscribed.quote as usize)
                            + (subscribed.trade as usize)
                            + (subscribed.book_deltas as usize)
                            + fixture_bars.len();
                        MarketFeedStream::Fixture {
                            events,
                            group_size: group_size.max(1),
                            in_group: 0,
                            next_due: Instant::now(),
                        }
                    }
                    _ => return Err(io::Error::other("Invalid backend for async supervisor")),
                };
                Ok::<_, io::Error>(Some((stream, startup_trades, startup_logs, subscribed)))
            }
            .await;
            match init {
                Ok(Some((stream, trades, logs, subscribed))) => Ok(StartupOutcome::Ready(
                    Box::new(host),
                    stream,
                    trades,
                    logs,
                    subscribed,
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
                _ = run.wake.notified() => break StartupOutcome::Stop(None),
                _ = &mut stopping => break StartupOutcome::Stop(None),
                control = commands.recv() => match control {
                    None => break StartupOutcome::Stop(None),
                    Some(Control::Lifecycle { action: ControlAction::Stop, reply }) if !reply.is_closed() => break StartupOutcome::Stop(Some(reply)),
                    Some(Control::Lifecycle { action: ControlAction::Stop, .. }) => {}
                    Some(Control::Lifecycle { reply, .. } | Control::UpdateParams { reply: ParamReply{reply,..}, .. }) => {
                        let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                    }
                },
                result = &mut start => break result?,
            }
        }
    };

    let (host, feed, startup_trades, startup_logs, subscribed) = match startup {
        StartupOutcome::Ready(h, f, t, l, subs) => (*h, f, t, l, subs),
        StartupOutcome::Stop(reply) => {
            detach_live(&backend, attached, strategy_id);
            return stop_outcome(reply, Ok(()));
        }
    };
    let mut lp = LiveLoop {
        host,
        processes_quotes: subscribed.quote,
        strategy_id,
        feed,
        telemetry,
        counters,
        status,
        logs: VecDeque::new(),
        pending_denials: VecDeque::new(),
        changes: VecDeque::new(),
    };
    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
        detach_live(&backend, attached, strategy_id);
        let _ = lp.host.terminate().await;
        return stop_outcome(None, Ok(()));
    }

    publish_strategy_status(lp.status, &mut lp.logs, startup_logs, |c| {
        c.state = StrategyState::Running
    });
    run.record_status(&lp.status.borrow());
    lp.dispatch_trades(&startup_trades);
    let mut timer = subscribed.timer_ms.map(|ms| {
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
                    if let Some(reply) = lp.handle_control(control, run) {
                        return Ok(Some(reply));
                    }
                }
                exit = &mut lp.host.driver.exit => {
                    return Err(io::Error::other(format!("Strategy thread exited unexpectedly ({exit:?})")));
                }
                _ = std::future::ready(()), if lp.change_ready() => {
                    lp.apply_change(run).await?;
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
        // The account sweep owns cancellation. Drop the in-flight callback
        // (and its query reply channel) without issuing a second fault sweep.
        _ = run.wake.notified() => {
            detach_live(&backend, attached, strategy_id);
            return Ok(None);
        }
        _ = overload => Err(io::Error::other("Strategy mailbox overflow or expired frame")),
        _ = publish_timers => Err(io::Error::other("Strategy timer delivery failed")),
        outcome = callbacks => outcome,
    };

    // Wake callers before the possibly slow graceful stop. On abort/drop
    // the registry also maps a closed oneshot to control_unavailable.
    commands.close();
    lp.changes.clear();
    drop(commands);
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
    let (stop_logs, stopped) = tokio::select! {
        biased;
        _ = run.wake.notified() => (Vec::new(), Ok(())),
        result = lp.host.stop() => result,
    };
    detach_live(&backend, attached, strategy_id);
    publish_strategy_status(lp.status, &mut lp.logs, stop_logs, |c| {
        apply_bridge_drops(c, &lp.telemetry);
        apply_run_counters(c, &lp.counters);
    });
    stop_outcome(reply, stopped)
}

fn filter_single_feed(
    batch: &mut StepBatch,
    id: InstrumentId,
    frame: &mut velo_venues::OrderGateState,
    state: velo_venues::OrderGateState,
) {
    let changed = frame.generation != state.generation;
    *frame = state;
    if changed {
        batch
            .gaps
            .extend([(id, InputGap::Quote), (id, InputGap::BookDeltas)]);
    }
    retain_current_feed(batch, changed || !state.ready, |ts| {
        state.ready && ts >= state.opened_ns
    });
}

fn retain_current_feed(batch: &mut StepBatch, reset: bool, accept: impl Fn(u64) -> bool) {
    let before = batch.quotes.len() + batch.book_deltas.len();
    batch.quotes.retain(|q| accept(q.ts_init.as_u64()));
    batch.book_deltas.retain(|d| accept(d.ts_init.as_u64()));
    batch.trades.retain(|t| accept(t.ts_init.as_u64()));
    batch.bars.retain(|b| accept(b.ts_init.as_u64()));
    // Never reinstall an old L2 snapshot after dropping its paired input.
    if reset || before != batch.quotes.len() + batch.book_deltas.len() {
        batch.book_snapshots.clear();
    } else {
        // Cache may pair the next quote with a book from before reconnect.
        // A rejected snapshot leaves the quote's own top of book as fallback.
        batch
            .book_snapshots
            .retain(|book| accept(book.ts_ms.saturating_mul(1_000_000)));
    }
    if reset {
        batch.mark_funding.clear();
    }
}

// Only the live mailbox carries socket timestamps. Count one sample per input
// batch, using the oldest receive time when the batch contains multiple ticks.
fn receive_lag(
    batch: &StepBatch,
    metrics: &velo_engine_core::strategy_metrics::RunMetrics,
    now_ns: u64,
) -> Option<Duration> {
    let elapsed = |received: u64| {
        now_ns
            .checked_sub(received)
            .filter(|_| received != 0)
            .map(Duration::from_nanos)
    };
    let quote = batch
        .quotes
        .iter()
        .filter_map(|q| elapsed(q.ts_init.as_u64()))
        .max();
    let book = batch
        .book_deltas
        .iter()
        .filter_map(|b| elapsed(b.ts_init.as_u64()))
        .max();
    if let Some(lag) = quote {
        metrics.quote_receive_to_step.record(lag);
    }
    if let Some(lag) = book {
        metrics.book_receive_to_step.record(lag);
    }
    quote.max(book)
}

// Bound deferred controls independently of the 4096 data slots and the
// eight-slot control channel, including during an arbitrarily long pause.
const MAX_PARAM_CHANGES: usize = 8;

struct ParamChange {
    after: u64,
    state_version: u64,
    updates: BTreeMap<String, serde_json::Value>,
    expected_version: Option<u64>,
    reply: ParamReply,
}

struct LiveLoop<'a> {
    host: AsyncHost,
    processes_quotes: bool,
    strategy_id: StrategyId,
    feed: MarketFeedStream,
    telemetry: BridgeTelemetry,
    counters: Arc<RunCounters>,
    status: &'a watch::Sender<StrategyStatus>,
    logs: VecDeque<String>,
    pending_denials: VecDeque<StrategyExecutionEvent>,
    changes: VecDeque<ParamChange>,
}

impl LiveLoop<'_> {
    fn handle_control(&mut self, control: Control, run: &RunInterrupt) -> Option<ControlReply> {
        let state = self.status.borrow().state;
        match control {
            Control::Lifecycle { action, reply } => {
                if reply.is_closed() {
                    return None;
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
                        return Some(reply);
                    }
                    _ => {
                        let _ = reply.send(Err(error(
                            "invalid_strategy_state",
                            "This control does not apply to the current strategy state",
                        )));
                        return None;
                    }
                };
                self.status.send_modify(|c| {
                    c.state = next;
                    apply_bridge_drops(c, &self.telemetry);
                    apply_run_counters(c, &self.counters);
                });
                run.record_status(&self.status.borrow());
                let _ = reply.send(Ok(self.status.borrow().clone()));
            }
            Control::UpdateParams {
                updates,
                expected_version,
                reply,
            } => {
                if reply.is_closed() {
                    return None;
                }
                if !matches!(state, StrategyState::Running | StrategyState::Paused) {
                    reply.send(Err(error(
                        "invalid_strategy_state",
                        "Parameters can only be updated while running or paused",
                    )));
                    return None;
                }
                self.changes.retain(|change| !change.reply.is_closed());
                if self.changes.len() == MAX_PARAM_CHANGES {
                    reply.send(Err(error(
                        "strategy_control_unavailable",
                        "Too many pending parameter changes",
                    )));
                    return None;
                }
                let (after, state_version) = match &self.feed {
                    MarketFeedStream::Mailbox { mailbox } => mailbox.param_barrier(),
                    MarketFeedStream::Fixture { .. } => (0, 0),
                };
                self.changes.push_back(ParamChange {
                    after,
                    state_version,
                    updates,
                    expected_version,
                    reply,
                });
            }
        }
        None
    }

    fn change_ready(&self) -> bool {
        self.changes.front().is_some_and(|change| match &self.feed {
            MarketFeedStream::Mailbox { mailbox } => mailbox.reached_barrier(change.after),
            MarketFeedStream::Fixture { .. } => true,
        })
    }

    async fn apply_change(&mut self, run: &RunInterrupt) -> io::Result<()> {
        let ParamChange {
            state_version,
            updates,
            expected_version,
            reply,
            ..
        } = self.changes.pop_front().unwrap();
        // No yield between checking the peer/deadline and enqueueing the worker request.
        if !reply.begin() {
            return Ok(());
        }
        match self
            .host
            .update_params(updates, expected_version, state_version)
            .await
        {
            Ok(Ok((version, params, param_logs))) => {
                publish_strategy_status(self.status, &mut self.logs, param_logs, |c| {
                    c.param_version = version;
                    c.params = params;
                    apply_bridge_drops(c, &self.telemetry);
                    apply_run_counters(c, &self.counters);
                });
                run.record_status(&self.status.borrow());
                reply.send(Ok(self.status.borrow().clone()));
            }
            Ok(Err(cmd_err)) => {
                reply.send(Err(cmd_err));
            }
            Err(io_err) => {
                reply.send(Err(error(
                    "strategy_control_failed",
                    bounded_message(&io_err.to_string()),
                )));
                return Err(io_err);
            }
        }
        Ok(())
    }

    fn dispatch_trades(&mut self, actions: &[StrategyTradeAction]) {
        if actions.is_empty() {
            return;
        }
        let denials = self.host.dispatch_trades(actions);
        if self.host.execution_callbacks && !denials.is_empty() {
            let ts_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
            for (cloid, inst_id, err) in denials {
                let denial = synthetic_order_denied(self.strategy_id, inst_id, &cloid, &err, ts_ns);
                match &self.feed {
                    MarketFeedStream::Mailbox { mailbox } => mailbox.push_execution(denial),
                    MarketFeedStream::Fixture { .. } => self.pending_denials.push_back(denial),
                }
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
            retain_current_feed(&mut batch, drop_ephemeral, |ts| gate.accept_live(ts));
        } else if let Some((gate, frame)) = &mut self.host.single_feed {
            filter_single_feed(
                &mut batch,
                self.host.instruments[0].id(),
                frame,
                gate.state(),
            );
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
        let metrics = &self.telemetry.metrics;
        let started = std::time::Instant::now();
        let mut received = None;
        if from_feed
            && let MarketFeedStream::Mailbox { mailbox } = &self.feed
            && let Some((lag, depth)) = mailbox.frame_backlog()
        {
            metrics.queue.record(lag);
            metrics.queue_high_water.fetch_max(depth, Ordering::Relaxed);
            if q_cnt + b_cnt > 0 {
                let local_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
                let at = std::time::Instant::now();
                received = receive_lag(&batch, metrics, local_ns).map(|lag| (at, lag));
            }
            if q_cnt + t_cnt + b_cnt + bar_cnt > 0 || !batch.book_snapshots.is_empty() {
                self.host.ingress = started.checked_sub(lag);
            }
        }
        let progress = self
            .host
            .role_gate
            .as_ref()
            .map(|_| PendingProgress::from(&batch));
        let reply = self.host.callback_step_batch(batch, state_version).await;
        metrics.callback.record(started.elapsed());
        let (trades, step_logs) = reply?;
        if let Some((at, lag)) = received {
            metrics
                .receive_to_step_done
                .record(lag.saturating_add(at.elapsed()));
        }
        if let (Some(gate), Some(progress)) = (&self.host.role_gate, progress) {
            gate.commit(progress);
        }
        // Quotes delivered solely to refresh ctx.query are not strategy inputs.
        if self.processes_quotes && q_cnt > 0 {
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
        self.host.ingress = None;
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
        StrategyMarketCallbacks,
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

#[cfg(test)]
mod market_tests {
    use super::*;
    use velo_command::strategy_step::build_bar_type_table;

    #[test]
    fn parameter_barrier_preserves_paused_bars_and_stop_preempts_backlog() {
        use crate::{local::new_shared_live_state, strategies::VeloStrategySupervisor};
        use nautilus_common::msgbus::{publish_bar, switchboard::get_bars_topic};
        use nautilus_model::{
            data::Bar,
            identifiers::{TraderId, Venue},
            types::{Money, Price, Quantity},
        };
        use tokio::time::timeout;
        use velo_command::{command::StratCmd, protocol::Environment};
        use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};

        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("strategies")).unwrap();
        std::fs::write(
            dir.path().join("strategies/barrier.ts"),
            r#"
            export default {
                params: { size: { type: "integer", default: 1, min: 1, max: 3 } },
                on_bar(ctx) { ctx.log("bar " + ctx.params.size); }
            };
        "#,
        )
        .unwrap();
        let exercise = |ctx: velod::live_host::LiveNodeContext| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Paper,
                state: new_shared_live_state(ctx, true, None),
            });
            let start = StratCmd::Start {
                name: "barrier".into(),
                symbol: Some("BTC".into()),
                bind: vec![],
                candle: Some("1m".into()),
                bar_source: Some(BarSource::External),
                params: vec![],
            };
            let target = supervisor
                .handle(&start, None, Some(dir.path()))
                .await
                .unwrap()
                .remove(0)
                .run_id;
            let mut status = supervisor.runs.borrow().entries[0].status.clone();
            let limit = Duration::from_secs(5);
            timeout(
                limit,
                status.wait_for(|s| s.state == StrategyState::Running),
            )
            .await??;
            let bt = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
            let publish = |n: u64| {
                let px = Price::from("50000.0");
                let ts = (n * 60_000_000_000).into();
                publish_bar(
                    get_bars_topic(bt),
                    &Bar::new(bt, px, px, px, px, Quantity::from("0.001"), ts, ts),
                );
            };
            supervisor
                .handle(
                    &StratCmd::Pause {
                        target: target.clone(),
                    },
                    None,
                    None,
                )
                .await
                .unwrap();
            publish(1);
            let params = ["size=2".parse().unwrap()];
            let mut set = Box::pin(supervisor.set_params(&target, &params, Some(1)));
            assert!(futures::poll!(&mut set).is_pending());
            // A second control proves that the first was received. No sleeps
            // or scheduling assumptions about when the supervisor ran.
            let tx = supervisor.runs.borrow().entries[0].commands.clone();
            assert!(
                crate::strategies::registry::send_control(tx, ControlAction::Pause)
                    .await
                    .is_err()
            );
            assert!(futures::poll!(&mut set).is_pending());
            publish(2);
            supervisor
                .handle(
                    &StratCmd::Resume {
                        target: target.clone(),
                    },
                    None,
                    None,
                )
                .await
                .unwrap();
            let changed = timeout(limit, set).await?.unwrap();
            assert_eq!(changed.param_version, 2);
            assert_eq!(changed.recent_logs, ["bar 1"]);
            timeout(limit, status.wait_for(|s| s.recent_logs.len() == 2)).await??;
            assert_eq!(status.borrow().recent_logs, ["bar 1", "bar 2"]);

            // Both requests reach the real control channel on this LocalSet
            // before any of the queued callbacks can run.
            for i in 3..1027 {
                publish(i);
            }
            let params = ["size=3".parse().unwrap()];
            let stop = StratCmd::Stop {
                target: target.clone(),
            };
            let (set, stopped) = timeout(limit, async {
                tokio::join!(biased;
                    supervisor.set_params(&target, &params, Some(2)),
                    supervisor.handle(&stop, None, None))
            })
            .await?;
            assert_eq!(set.unwrap_err().code, "strategy_control_unavailable");
            let stopped = stopped.unwrap().remove(0);
            assert_eq!(stopped.param_version, 2);
            assert_eq!(stopped.bars_processed, 2);
            Ok(())
        };
        tokio::task::LocalSet::new().block_on(&rt, async {
            let host = LiveNodeHost::build_paper(
                TraderId::from("PAPER-RUN-001"),
                Venue::from("HYPERLIQUID"),
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            host.run_hosted(exercise).await.unwrap();
        });
    }

    #[test]
    fn live_bar_selection_distinguishes_prices_and_shares_indicator_periods() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let parse = |period, source| parse_candle_bar_type_with_source(id, period, source);
        for (period, source, expected) in [
            ("1m", BarSource::Auto, "LAST-EXTERNAL"),
            ("1m:last", BarSource::External, "LAST-EXTERNAL"),
            ("1m", BarSource::Internal, "LAST-INTERNAL"),
            ("1m:bid", BarSource::Auto, "BID-INTERNAL"),
            ("1m:ask", BarSource::Internal, "ASK-INTERNAL"),
            ("1m:mid", BarSource::Auto, "MID-INTERNAL"),
        ] {
            let main = parse(period, source).unwrap();
            assert_eq!(main.to_string(), format!("{id}-1-MINUTE-{expected}"));
            let input = indicator_bar(id, "1m", source, Some(main)).unwrap();
            let table = build_bar_type_table(Some(main), &BTreeMap::from([("1m".into(), input)]));
            assert_eq!(table, [main]);
        }
        assert!(
            indicator_bar(id, "5m", BarSource::Internal, None)
                .unwrap()
                .is_internally_aggregated()
        );
        assert!(parse("1m:mid", BarSource::External).is_err());
        assert!(parse("1m:mark", BarSource::Auto).is_err());
        assert!(parse("1m:mid:bid", BarSource::Internal).is_err());
    }

    #[test]
    fn receive_metrics_use_local_times_and_skip_missing_or_future_stamps() {
        use nautilus_model::data::{OrderBookDelta, OrderBookDeltas};
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let metrics = velo_engine_core::strategy_metrics::RunMetrics::default();
        let mut batch = StepBatch::default();
        let mut q = super::super::execution::offline_paper_fixture_default_quote(id);
        for t in [0_u64, 60_000] {
            q.ts_init = t.into();
            batch.quotes.push(q);
        }
        assert_eq!(receive_lag(&batch, &metrics, 50_000), None);
        for t in [45_000_u64, 40_000] {
            q.ts_init = t.into();
            batch.quotes.push(q);
        }
        let clear = OrderBookDelta::clear(id, 1, 500.into(), 30_000.into());
        batch
            .book_deltas
            .push(OrderBookDeltas::new(id, vec![clear]));
        assert_eq!(
            receive_lag(&batch, &metrics, 50_000),
            Some(Duration::from_micros(20))
        );
        let m = metrics.snapshot();
        assert_eq!(m.latency["quote_receive_to_step"].count, 1);
        assert_eq!(m.latency["quote_receive_to_step"].max_us, 10);
        assert_eq!(m.latency["book_receive_to_step"].max_us, 20);
    }

    #[test]
    fn single_market_reconnect_drops_queued_quotes_and_clears_the_view_once() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let q = super::super::execution::offline_paper_fixture_default_quote(id);
        let gate = velo_venues::OrderGateState {
            generation: 2,
            opened_ns: q.ts_init.as_u64() + 1,
            ready: true,
        };
        let mut frame = velo_venues::OrderGateState {
            generation: 1,
            ..gate
        };
        let mut batch = StepBatch {
            quotes: vec![q],
            book_snapshots: vec![BookSnapshot {
                instrument_id: id,
                bids: vec![(1., 1.)],
                asks: vec![],
                ts_ms: 1,
            }],
            timer_now_ms: Some(1),
            ..Default::default()
        };
        filter_single_feed(&mut batch, id, &mut frame, gate);
        assert_eq!(frame.generation, 2);
        assert!(batch.quotes.is_empty() && batch.book_snapshots.is_empty());
        assert_eq!(
            batch.gaps,
            [(id, InputGap::Quote), (id, InputGap::BookDeltas)]
        );
        assert_eq!(batch.timer_now_ms, Some(1));
        batch.gaps.clear();
        let mut current = q;
        current.ts_init = gate.opened_ns.into();
        batch.quotes.extend([q, current]);
        filter_single_feed(&mut batch, id, &mut frame, gate);
        assert_eq!(batch.quotes, [current]);
        assert!(batch.gaps.is_empty());

        // A later batch only contains a new quote, but Cache still holds
        // pre-reconnect L2 until the first fresh depth update arrives.
        let mut book = BookSnapshot {
            instrument_id: id,
            bids: vec![(1., 1.)],
            asks: vec![],
            ts_ms: q.ts_event.as_millis(),
        };
        batch.book_snapshots.push(book.clone());
        filter_single_feed(&mut batch, id, &mut frame, gate);
        assert_eq!(batch.quotes, [current]);
        assert!(batch.book_snapshots.is_empty());
        book.ts_ms = gate.opened_ns.div_ceil(1_000_000);
        batch.book_snapshots.push(book.clone());
        filter_single_feed(&mut batch, id, &mut frame, gate);
        assert_eq!(batch.book_snapshots, [book]);
    }
}
