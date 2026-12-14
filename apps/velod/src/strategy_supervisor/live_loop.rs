use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    io,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use nautilus_model::{
    data::BarType,
    identifiers::StrategyId,
    instruments::{Instrument, InstrumentAny},
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, timeout_at},
};
use velo_command::{
    protocol::StrategyCommandExecution,
    strategy::{
        StrategyExecutionEvent, StrategyMarketCallbacks, StrategyState, StrategyStatus,
        StrategyTradeResult,
    },
    strategy_wire::{WireRequest, build_bar_type_table},
};
use velo_engine_core::{
    backtest_strategy_core::{bounded_message, publish_strategy_status},
    strategy_staging::StagedStrategy,
};
use velod::{
    bridge::{
        BridgeLiveWaiters, BridgeMarketEvent, BridgeSubscriptions, BridgeTelemetry,
        InstanceEventFilter, StrategyInstanceIdentity, VeloStrategyBridge,
    },
    live_host::ActiveStrategyInstance,
    paper_sim::{offline_paper_fixture_ticks, parse_candle_bar_type},
};

use super::{
    CONTROL_TIMEOUT, FIXTURE_INTERVAL, LIVE_BAR_CHANNEL_CAPACITY, LIVE_MARKET_CHANNEL_CAPACITY,
    async_host::{AsyncHost, TradeTasks},
    process::{WireHostHandshake, spawn_and_handshake},
    registry::{
        Control, ControlAction, ControlReply, SupervisorBackend, apply_bridge_drops,
        check_run_epoch, error, stale_run_epoch_error, stop_outcome,
    },
};

#[expect(clippy::too_many_arguments)]
pub(super) async fn supervise_async(
    executable: PathBuf,
    staged: StagedStrategy,
    instrument: InstrumentAny,
    bar_type: Option<BarType>,
    backend: SupervisorBackend,
    run_id: String,
    run_epoch: u64,
    epoch_gate: Arc<AtomicU64>,
    telemetry: BridgeTelemetry,
    pre_handshake: Option<WireHostHandshake>,
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<Option<ControlReply>> {
    let instrument_id = instrument.id();
    let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
    let frozen_flag = Arc::new(AtomicBool::new(false));
    let live_owner_epoch = backend
        .live_slot()
        .map(|slot| slot.ctx.owner_epoch())
        .unwrap_or(1);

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
            let registered_commands = handshake.commands.clone();
            let mut host = AsyncHost::from_handshake(
                handshake,
                strategy_id,
                live_owner_epoch,
                instrument.clone(),
                backend.clone(),
                run_epoch,
                Arc::clone(&epoch_gate),
            );
            status.send_modify(|current| {
                current.param_version = 1;
                current.params = initial_params;
                current.param_schema = param_schema;
                current.commands = registered_commands;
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
                let bt = match parse_candle_bar_type(instrument_id, &timeframe) {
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
            };
            if !subscribed.bar {
                status.send_modify(|current| current.candle_interval = None);
            }

            let bound_bar_type = subscribed.bar.then_some(bar_type).flatten();
            let bar_type_table = build_bar_type_table(bound_bar_type, &indicator_bars);
            let all_bars = bar_type_table.clone();

            let startup_logs = match host
                .callback(WireRequest::Start {
                    session: velo_command::strategy_wire::Session::single(
                        instrument_id,
                        StrategyMarketCallbacks {
                            bar: !bar_type_table.is_empty(),
                            ..subscribed
                        },
                    ),
                    bar_type: bound_bar_type,
                    indicator_bars,
                    bar_type_table,
                    initial_params: BTreeMap::new(),
                })
                .await
            {
                Ok(logs) => logs,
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
                    let current_owner_epoch = ctx.owner_epoch();
                    host.owner_epoch = current_owner_epoch;
                    let (market_tx, market_rx) = mpsc::channel(LIVE_MARKET_CHANNEL_CAPACITY);
                    let (bar_tx, bar_rx) = if all_bars.is_empty() {
                        (None, None)
                    } else {
                        let (tx, rx) = mpsc::channel(LIVE_BAR_CHANNEL_CAPACITY);
                        (Some(tx), Some(rx))
                    };
                    let (exec_tx, exec_rx) = mpsc::unbounded_channel();
                    let exec_tx_for_ctx = exec_tx.clone();
                    let subs = BridgeSubscriptions {
                        instrument_id,
                        quotes: subscribed.quote,
                        trades: subscribed.trade,
                        book_deltas: subscribed.book_deltas,
                        bar_types: all_bars,
                    };
                    let identity = StrategyInstanceIdentity {
                        owner_strategy_id: strategy_id,
                        owner_epoch: current_owner_epoch,
                        run_epoch,
                    };
                    let mut bridge = VeloStrategyBridge::new_live(
                        strategy_id,
                        subs,
                        market_tx,
                        exec_tx,
                        BridgeLiveWaiters::new(),
                        ctx.risk_gate(),
                        velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                        telemetry.clone(),
                    )
                    .with_instance_filter(InstanceEventFilter {
                        identity: identity.clone(),
                        frozen: Arc::clone(&frozen_flag),
                        stamps: ctx.order_instance_stamps(),
                        smart_orders_allowed: host.smart_orders_allowed,
                    });
                    if let Some(tx) = bar_tx {
                        bridge = bridge.with_live_bar_sender(tx);
                    }
                    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
                        let _ = host.terminate().await;
                        return Ok(StartupOutcome::Stop(None));
                    }
                    ctx.register_strategy_instance(ActiveStrategyInstance {
                        identity,
                        frozen: Arc::clone(&frozen_flag),
                        smart_orders_allowed: host.smart_orders_allowed,
                        exec_tx: execution_callbacks.then_some(exec_tx_for_ctx),
                    });
                    if let Err(e) = ctx.attach_strategy(bridge) {
                        ctx.unregister_strategy_instance(
                            strategy_id,
                            current_owner_epoch,
                            run_epoch,
                        );
                        let _ = host.terminate().await;
                        return Err(io::Error::other(e.message));
                    }
                    attached_live_strategy = true;
                    (
                        MarketFeedStream::Live {
                            market_rx,
                            market_closed: false,
                            bar_rx,
                        },
                        execution_callbacks.then_some(exec_rx),
                    )
                }
                SupervisorBackend::OfflinePaperFixture => {
                    let ticks = offline_paper_fixture_ticks(instrument_id, &all_bars);
                    let filtered: VecDeque<BridgeMarketEvent> = ticks
                        .into_iter()
                        .filter(|ev| match ev {
                            BridgeMarketEvent::AfterGap(_) => false,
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
                startup_logs,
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
                        | Control::FreezeForHandover { reply, .. }
                        | Control::UpdateParams { reply, .. } => {
                            let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                        }
                        Control::InvokeCommand { reply, .. } => {
                            let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                        }
                    }
                }
                result = &mut start => break result?,
            }
        }
    };

    let (mut host, mut feed, mut exec_rx, startup_logs) = match startup {
        StartupOutcome::Ready(host, feed, exec_rx, logs) => (*host, feed, exec_rx, logs),
        StartupOutcome::Stop(reply) => {
            frozen_flag.store(true, Ordering::Release);
            fence_live_smart_orders(&backend, strategy_id, live_owner_epoch, run_epoch);
            cancel_live_smart_orders_on_stop(&backend, strategy_id, live_owner_epoch, run_epoch)
                .await;
            detach_live(
                &backend,
                attached_live_strategy,
                strategy_id,
                live_owner_epoch,
                run_epoch,
            );
            return stop_outcome(reply, Ok(()));
        }
    };

    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
        frozen_flag.store(true, Ordering::Release);
        fence_live_smart_orders(&backend, strategy_id, host.owner_epoch, host.run_epoch);
        cancel_live_smart_orders_on_stop(&backend, strategy_id, host.owner_epoch, host.run_epoch)
            .await;
        detach_live(
            &backend,
            attached_live_strategy,
            strategy_id,
            host.owner_epoch,
            host.run_epoch,
        );
        let _ = host.terminate().await;
        return stop_outcome(None, Ok(()));
    }

    let mut logs = VecDeque::new();
    publish_strategy_status(status, &mut logs, startup_logs, |current| {
        current.state = StrategyState::Running;
    });

    let mut in_flight: TradeTasks = FuturesUnordered::new();

    let loop_result: io::Result<Option<ControlReply>> = async {
        loop {
            let running = status.borrow().state == StrategyState::Running;
            let ready_trade = running && host.ready_trade(&in_flight).is_some();
            let rejected_trade = host.rejected_trade();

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
                                    pause_live_smart_orders(
                                        &backend,
                                        strategy_id,
                                        host.owner_epoch,
                                        host.run_epoch,
                                    );
                                    for pending in &mut host.pending_trades {
                                        if pending.trade.is_ok() {
                                            pending.trade = Err(error("strategy_paused", "Strategy paused before trade dispatch"));
                                        }
                                    }
                                    StrategyState::Paused
                                }
                                ControlAction::Resume if state == StrategyState::Paused => {
                                    let gate_epoch = host.epoch_gate.load(Ordering::Acquire);
                                    if gate_epoch != host.run_epoch {
                                        let run_id = status.borrow().run_id.clone();
                                        let _ = reply.send(Err(error(
                                            "handover_frozen",
                                            format!(
                                                "Strategy run {run_id} is frozen by an incomplete handover (run_epoch={}, current_epoch={gate_epoch}); resolve any pending orders and retry `handover` or run `strat stop`",
                                                host.run_epoch
                                            ),
                                        )));
                                        continue;
                                    }
                                    frozen_flag.store(false, Ordering::Release);
                                    feed.on_resume();
                                    resume_live_smart_orders(
                                        &backend,
                                        strategy_id,
                                        host.owner_epoch,
                                        host.run_epoch,
                                    );
                                    StrategyState::Running
                                }
                                ControlAction::Stop => {
                                    frozen_flag.store(true, Ordering::Release);
                                    fence_live_smart_orders(
                                        &backend,
                                        strategy_id,
                                        host.owner_epoch,
                                        host.run_epoch,
                                    );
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
                            });
                            let _ = reply.send(Ok(status.borrow().clone()));
                        }
                        Control::FreezeForHandover { new_epoch, reply } => {
                            // Synchronously fence the old instance and its smart orders FIRST
                            // before draining any queued trades or in-flight tasks.
                            frozen_flag.store(true, Ordering::Release);
                            host.epoch_gate.store(new_epoch, Ordering::Release);
                            fence_live_smart_orders(
                                &backend,
                                strategy_id,
                                host.owner_epoch,
                                host.run_epoch,
                            );
                            for pending in &mut host.pending_trades {
                                if pending.trade.is_ok() {
                                    pending.trade = Err(stale_run_epoch_error(host.run_epoch, new_epoch));
                                }
                            }
                            status.send_modify(|current| {
                                current.state = StrategyState::Paused;
                                apply_bridge_drops(current, &telemetry);
                            });
                            // Drain any already-rejected pending trades and in-flight tasks before
                            // confirming freeze so late intents settle deterministically with `stale_run_epoch`.
                            while let Some(idx) = host.rejected_trade() {
                                let (id, err) = host.pop_rejected_trade(idx);
                                let output = host
                                    .trade_result(id, StrategyTradeResult::Error { error: err }, false)
                                    .await?;
                                publish_strategy_status(status, &mut logs, output, |_| {});
                            }
                            while let Some(task) = in_flight.next().await {
                                let (id, res) = task.map_err(io::Error::other)?;
                                let output = host.trade_result(id, res, false).await?;
                                publish_strategy_status(status, &mut logs, output, |_| {});
                            }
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
                        Control::InvokeCommand {
                            command,
                            args,
                            allow_trades,
                            reply,
                        } => {
                            if reply.is_closed() { continue; }
                            if !matches!(state, StrategyState::Running | StrategyState::Paused) {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "Custom commands require a running or paused strategy",
                                )));
                                continue;
                            }
                            let effective_allow = allow_trades && state == StrategyState::Running;
                            match host.invoke_command(command.clone(), args, effective_allow).await {
                                Ok(Ok((data, mut cmd_logs, emitted_ids))) => {
                                    // Drain any trades emitted by this custom command through the normal
                                    // trade/risk/run_epoch pipeline so receipts & orders settle cleanly.
                                    if !emitted_ids.is_empty() {
                                        let mut tracked: HashSet<u32> = emitted_ids.into_iter().collect();
                                        let drain_deadline = Instant::now() + CONTROL_TIMEOUT;
                                        while !tracked.is_empty() {
                                            if running {
                                                host.dispatch_ready(strategy_id, &in_flight);
                                            }
                                            if let Some(idx) = host.rejected_trade() {
                                                let (id, err) = host.pop_rejected_trade(idx);
                                                tracked.remove(&id);
                                                let out = host
                                                    .trade_result(
                                                        id,
                                                        StrategyTradeResult::Error { error: err },
                                                        running,
                                                    )
                                                    .await?;
                                                cmd_logs.extend(out);
                                                continue;
                                            }
                                            if in_flight.is_empty() {
                                                break;
                                            }
                                            match timeout_at(drain_deadline, in_flight.next()).await {
                                                Ok(Some(task)) => {
                                                    let (id, res) = task.map_err(io::Error::other)?;
                                                    tracked.remove(&id);
                                                    let out = host.trade_result(id, res, running).await?;
                                                    cmd_logs.extend(out);
                                                }
                                                Ok(None) | Err(_) => break,
                                            }
                                        }
                                    }
                                    publish_strategy_status(status, &mut logs, cmd_logs.clone(), |_| {});
                                    let snap = status.borrow();
                                    let _ = reply.send(Ok(StrategyCommandExecution {
                                        run_id: snap.run_id.clone(),
                                        version: snap.version.clone(),
                                        command,
                                        data,
                                        logs: cmd_logs,
                                    }));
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
                _ = std::future::ready(()), if rejected_trade.is_some() => {
                    let (id, err) = host.pop_rejected_trade(rejected_trade.unwrap());
                    let output = host.trade_result(id, StrategyTradeResult::Error { error: err }, running).await?;
                    publish_strategy_status(status, &mut logs, output, |_| {});
                }
                _ = std::future::ready(()), if ready_trade => {
                    host.dispatch_ready(strategy_id, &in_flight);
                }
                Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                    let (id, res) = result.map_err(io::Error::other)?;
                    let output = host.trade_result(id, res, running).await?;
                    publish_strategy_status(status, &mut logs, output, |_| {});
                }
                exec_ev = async { exec_rx.as_mut().unwrap().recv().await }, if exec_rx.is_some() => {
                    if let Some(ev) = exec_ev
                        && running
                        && !frozen_flag.load(Ordering::Acquire)
                        && check_run_epoch(host.run_epoch, &host.epoch_gate).is_ok()
                        && host.should_deliver_exec_event(&ev)
                    {
                        let output = host
                            .callback(WireRequest::Execution(Box::new(ev)))
                            .await?;
                        publish_strategy_status(status, &mut logs, output, |_| {});
                    }
                }
                mkt_ev = feed.next_market(), if running => {
                    let Some(event) = mkt_ev else {
                        return Ok(None);
                    };
                    let event = if let BridgeMarketEvent::AfterGap(inner) = event {
                        use velo_command::strategy_wire::InputGap;
                        let (instrument_id, source) = match &*inner {
                            BridgeMarketEvent::Quote(q) => (q.instrument_id, InputGap::Quote),
                            BridgeMarketEvent::Trade(t) => (t.instrument_id, InputGap::Trade),
                            BridgeMarketEvent::BookDeltas(d) => (d.instrument_id, InputGap::BookDeltas),
                            _ => return Err(io::Error::other("invalid market gap")),
                        };
                        host.callback(WireRequest::InputGap { instrument_id, source }).await?;
                        *inner
                    } else {
                        event
                    };
                    let req = match &event {
                        BridgeMarketEvent::AfterGap(_) => unreachable!(),
                        BridgeMarketEvent::Quote(q) => {
                            host.last_quote = Some(*q);
                            WireRequest::Quote(*q)
                        }
                        BridgeMarketEvent::Trade(t) => WireRequest::TradeTick(*t),
                        BridgeMarketEvent::BookDeltas(d) => WireRequest::BookDeltas(d.clone()),
                        BridgeMarketEvent::Bar(b) => WireRequest::Bar(*b),
                    };
                    let output = host.callback(req).await?;
                    publish_strategy_status(status, &mut logs, output, |current| {
                        current.last_error = None;
                        match event {
                            BridgeMarketEvent::AfterGap(_) => unreachable!(),
                            BridgeMarketEvent::Quote(_) => current.quotes_processed += 1,
                            BridgeMarketEvent::Trade(_) => current.trades_processed += 1,
                            BridgeMarketEvent::BookDeltas(_) => current.book_updates_processed += 1,
                            BridgeMarketEvent::Bar(_) => current.bars_processed += 1,
                        }
                        apply_bridge_drops(current, &telemetry);
                    });
                }
            }
        }
    }
    .await;

    frozen_flag.store(true, Ordering::Release);
    fence_live_smart_orders(&backend, strategy_id, host.owner_epoch, host.run_epoch);

    let reply = match loop_result {
        Ok(r) => r,
        Err(e) => {
            cancel_live_smart_orders_on_stop(
                &backend,
                strategy_id,
                host.owner_epoch,
                host.run_epoch,
            )
            .await;
            detach_live(
                &backend,
                attached_live_strategy,
                strategy_id,
                host.owner_epoch,
                host.run_epoch,
            );
            let _ = host.terminate().await;
            return Err(e);
        }
    };

    let (stop_logs, stopped) = host.stop(strategy_id, in_flight).await;
    cancel_live_smart_orders_on_stop(&backend, strategy_id, host.owner_epoch, host.run_epoch).await;
    detach_live(
        &backend,
        attached_live_strategy,
        strategy_id,
        host.owner_epoch,
        host.run_epoch,
    );
    publish_strategy_status(status, &mut logs, stop_logs, |current| {
        apply_bridge_drops(current, &telemetry);
    });
    stop_outcome(reply, stopped)
}

fn pause_live_smart_orders(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot()
        && let Some(mgr) = slot.ctx.smart_order_manager()
    {
        mgr.pause_strategy_parents(strategy_id, owner_epoch, run_epoch);
    }
}

fn resume_live_smart_orders(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot()
        && let Some(mgr) = slot.ctx.smart_order_manager()
    {
        mgr.resume_strategy_parents(strategy_id, owner_epoch, run_epoch);
    }
}

pub(super) fn fence_live_smart_orders(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot() {
        slot.ctx
            .set_strategy_instance_frozen(strategy_id, owner_epoch, run_epoch, true);
        if let Some(mgr) = slot.ctx.smart_order_manager() {
            mgr.fence_strategy_parents(strategy_id, owner_epoch, run_epoch);
        }
    }
}

pub(super) async fn cancel_live_smart_orders_on_stop(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot()
        && let Some(mgr) = slot.ctx.smart_order_manager()
    {
        let deadline = Instant::now() + Duration::from_secs(5);
        let _ = mgr
            .cancel_strategy_parents_for_stop_or_handover(
                strategy_id,
                Some((owner_epoch, run_epoch)),
                deadline,
                false,
                false,
            )
            .await;
    }
}

pub(super) fn detach_live(
    backend: &SupervisorBackend,
    attached: bool,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if attached
        && let Ok(slot) = backend.live_slot()
        && slot
            .ctx
            .unregister_strategy_instance(strategy_id, owner_epoch, run_epoch)
    {
        let _ = slot.ctx.remove_strategy(&strategy_id);
    }
}

enum StartupOutcome {
    Ready(
        Box<AsyncHost>,
        MarketFeedStream,
        Option<mpsc::UnboundedReceiver<StrategyExecutionEvent>>,
        Vec<String>,
    ),
    Stop(Option<ControlReply>),
}

pub(super) enum MarketFeedStream {
    Live {
        market_rx: mpsc::Receiver<BridgeMarketEvent>,
        market_closed: bool,
        bar_rx: Option<mpsc::Receiver<nautilus_model::data::Bar>>,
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
        if let Self::Fixture { next_due, .. } = self {
            *next_due = Instant::now();
        }
    }

    pub(super) async fn next_market(&mut self) -> Option<BridgeMarketEvent> {
        match self {
            Self::Live {
                market_rx,
                market_closed,
                bar_rx,
            } => loop {
                match (bar_rx.as_mut(), *market_closed) {
                    (Some(bars), false) => {
                        tokio::select! {
                            biased;
                            bar = bars.recv() => match bar {
                                Some(bar) => return Some(BridgeMarketEvent::Bar(bar)),
                                None => *bar_rx = None,
                            },
                            ev = market_rx.recv() => match ev {
                                Some(ev) => return Some(ev),
                                None => *market_closed = true,
                            },
                        }
                    }
                    (Some(bars), true) => match bars.recv().await {
                        Some(bar) => return Some(BridgeMarketEvent::Bar(bar)),
                        None => {
                            *bar_rx = None;
                            return None;
                        }
                    },
                    (None, false) => match market_rx.recv().await {
                        Some(ev) => return Some(ev),
                        None => {
                            *market_closed = true;
                            return None;
                        }
                    },
                    (None, true) => return None,
                }
            },
            Self::Fixture {
                events,
                group_size,
                in_group,
                next_due,
            } => {
                if events.is_empty() {
                    // Stay pending inside the select arm so Pause/Resume/Stop/Shutdown remain responsive.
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
                Some(ev)
            }
        }
    }
}
