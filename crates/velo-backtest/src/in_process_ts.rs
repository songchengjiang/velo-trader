//! In-process V8 backtest strategy handler for headless `velo bt run` / `velo bt opt`.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    io,
    rc::Rc,
    sync::{Arc, atomic::AtomicBool},
};

use nautilus_common::cache::Cache;
use nautilus_model::{
    data::{BarType, Data},
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use serde_json::Value;
use tokio::sync::watch;
use velo_command::{
    binding::RolePlan,
    strategy::{
        StrategyExecutionEvent, StrategyMarketCallbacks, StrategyQuery, StrategyQueryResult,
        StrategyState, StrategyStatus, coerce_cli_params,
    },
    strategy_step::{
        InputGap, Session, StepBatch, StepStamp, StrategyStepEnvelope, StrategyTradeAction,
        build_bar_type_table,
    },
};
use velo_engine_core::{
    StrategyStepOutcome, TsExecutionDriver,
    backtest_host::{MarketStreams, timeframe},
    backtest_strategy_core::{
        BacktestStrategyCore, MarketResolver, answer_backtest_query_with_resolver, bounded_message,
        rejections_to_order_denied,
    },
    bridge::{
        BacktestCommandRejection, BacktestStepHandler, BacktestStepHandlerFactory,
        BacktestStepInput, BacktestStepOutput, BridgeSubscriptions, BufferedStrategyCommand,
        DEFAULT_BOOK_SNAPSHOT_DEPTH, VeloStrategyBridge, capture_book_snapshot,
    },
    role_gate::RoleGate,
    strategy_staging::StagedStrategy,
};
use velo_ts_runtime::runtime::PreparedStrategy;
use velo_ts_runtime::{
    MarketEvent, RuntimeGuardConfig, SharedChannel, StrategyHostChannel, TsStrategyCore,
    read_source,
};

#[derive(Default)]
struct EmittedTrades {
    actions: Vec<StrategyTradeAction>,
    bytes: velo_ts_runtime::channel::ActionBudget,
}
type SharedTrades = Rc<RefCell<EmittedTrades>>;

struct InProcessChannel {
    cache_rc: Rc<RefCell<Cache>>,
    instruments: Vec<InstrumentAny>,
    market_resolver: Option<MarketResolver>,
    emitted_trades: SharedTrades,
}

impl StrategyHostChannel for InProcessChannel {
    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
        let cache = self.cache_rc.borrow();
        Ok(
            match answer_backtest_query_with_resolver(
                &self.instruments,
                query,
                Some(&cache),
                self.market_resolver.as_deref(),
            ) {
                Ok(data) => StrategyQueryResult::Ok { data },
                Err(error) => StrategyQueryResult::Error { error },
            },
        )
    }

    fn charge_action(&mut self, bytes: usize) -> io::Result<()> {
        self.emitted_trades.borrow_mut().bytes.charge(bytes)
    }
    fn push_trade(&mut self, action: StrategyTradeAction) -> io::Result<()> {
        if let Some(target) = action.trade.target()
            && !self.instruments.iter().any(|inst| inst.id() == target)
        {
            return Err(io::Error::other("unauthorized instrument"));
        }
        let mut trades = self.emitted_trades.borrow_mut();
        if trades.actions.len() >= velo_command::strategy::SIMULATED_PENDING_TRADES {
            return Err(io::Error::other("Strategy pending trade limit exceeded"));
        }
        trades.actions.push(action);
        Ok(())
    }
}

pub struct SyncDirectDriverFactory {
    staged: Arc<StagedStrategy>,
    prepared: Option<PreparedStrategy>,
    strategy_id: StrategyId,
    instruments: Vec<InstrumentAny>,
    roles: Vec<(String, InstrumentId)>,
    bar_type: Option<BarType>,
    indicator_bars: BTreeMap<String, BarType>,
    initial_raw_params: BTreeMap<String, String>,
    market_streams: Option<Arc<MarketStreams>>,
    market_resolver: Option<MarketResolver>,
    guard_config: RuntimeGuardConfig,
    deferred_start_ns: Option<u64>,
    status_tx: watch::Sender<StrategyStatus>,
}

impl SyncDirectDriverFactory {
    pub fn new(
        staged: impl Into<Arc<StagedStrategy>>,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        guard_config: RuntimeGuardConfig,
        status_tx: watch::Sender<StrategyStatus>,
    ) -> Self {
        Self {
            staged: staged.into(),
            prepared: None,
            strategy_id,
            instruments: vec![instrument],
            roles: Vec::new(),
            bar_type,
            indicator_bars,
            initial_raw_params: BTreeMap::new(),
            market_streams: None,
            market_resolver: None,
            deferred_start_ns: None,
            guard_config,
            status_tx,
        }
    }

    pub fn new_multi(
        staged: impl Into<Arc<StagedStrategy>>,
        strategy_id: StrategyId,
        role_bindings: Vec<(String, InstrumentAny)>,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        guard_config: RuntimeGuardConfig,
        status_tx: watch::Sender<StrategyStatus>,
    ) -> Self {
        let mut instruments = Vec::with_capacity(role_bindings.len());
        let mut roles = Vec::with_capacity(role_bindings.len());
        for (role, inst) in role_bindings {
            roles.push((role, inst.id()));
            instruments.push(inst);
        }
        Self {
            staged: staged.into(),
            prepared: None,
            strategy_id,
            instruments,
            roles,
            bar_type,
            indicator_bars,
            initial_raw_params: BTreeMap::new(),
            market_streams: None,
            market_resolver: None,
            deferred_start_ns: None,
            guard_config,
            status_tx,
        }
    }

    #[must_use]
    pub fn with_prepared(mut self, prepared: PreparedStrategy) -> Self {
        self.prepared = Some(prepared);
        self
    }
    #[must_use]
    pub fn with_raw_params(mut self, raw_params: BTreeMap<String, String>) -> Self {
        self.initial_raw_params = raw_params;
        self
    }
    pub fn with_catalog_start(mut self, from_ms: Option<u64>) -> Self {
        self.deferred_start_ns = from_ms.map(|ms| ms * 1_000_000);
        self
    }
    pub fn with_market_resolver(mut self, resolver: Option<MarketResolver>) -> Self {
        self.market_resolver = resolver;
        self
    }

    fn record_fault(status_tx: &watch::Sender<StrategyStatus>, message: &str) {
        status_tx.send_modify(|s| {
            s.state = StrategyState::Faulted;
            s.last_error = Some(bounded_message(message));
        });
    }

    fn build_inner(
        mut self,
        cache_rc: Rc<RefCell<Cache>>,
        stop_flag: Option<Arc<AtomicBool>>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
        if self.guard_config.stop_flag.is_none()
            && let Some(flag) = stop_flag
        {
            self.guard_config.stop_flag = Some(flag);
        }
        if self.instruments.is_empty() {
            return Err(io::Error::other(
                "strategy must bind at least one instrument",
            ));
        }
        let tokio_rt = tokio::runtime::Builder::new_current_thread().build()?;
        let emitted_trades = SharedTrades::default();
        let shared_channel: SharedChannel = Rc::new(RefCell::new(InProcessChannel {
            cache_rc: Rc::clone(&cache_rc),
            instruments: self.instruments.clone(),
            market_resolver: self.market_resolver.clone(),
            emitted_trades: Rc::clone(&emitted_trades),
        }));
        let source_path = self.staged.source.path().to_path_buf();
        let indicators_dir = self
            .staged
            .indicators
            .as_ref()
            .map(|d| d.path().to_path_buf());
        let (mut runtime, callbacks, indicators) = tokio_rt
            .block_on(async {
                let prepared = match self.prepared {
                    Some(module) => module,
                    None => PreparedStrategy::compile(&source_path, &read_source(&source_path)?)?,
                };
                TsStrategyCore::from_prepared(
                    &prepared,
                    Some(shared_channel),
                    indicators_dir,
                    Some(self.guard_config),
                )
                .await
            })
            .map_err(|msg| {
                Self::record_fault(&self.status_tx, &msg);
                io::Error::other(msg)
            })?;

        let declared_schema = runtime.param_schema().clone();
        let (default_params, param_version) = (runtime.params().clone(), runtime.param_version());
        self.status_tx.send_modify(|s| {
            s.param_version = param_version;
            s.params = default_params;
            s.param_schema = declared_schema.clone();
        });
        let initial_params = coerce_cli_params(&declared_schema, &self.initial_raw_params)
            .map_err(|msg| {
                Self::record_fault(&self.status_tx, &msg);
                io::Error::other(msg)
            })?;

        let role_map: BTreeMap<String, InstrumentId> = self.roles.into_iter().collect();
        let plan = RolePlan::compile(&indicators, &role_map).map_err(|msg| {
            Self::record_fault(&self.status_tx, &msg);
            io::Error::other(msg)
        })?;

        let execution_callbacks = runtime.execution_callbacks;
        let (session, bar_type, indicator_bars, subscribed, subscriptions, mut core) = if let Some(
            mut plan,
        ) = plan
        {
            if self.bar_type.is_some() {
                let msg = "Role strategies declare bars per role, not via global bar_type";
                Self::record_fault(&self.status_tx, msg);
                return Err(io::Error::other(msg));
            }
            let ordered_instruments: Vec<InstrumentAny> = plan
                .session
                .instrument_table
                .iter()
                .map(|id| {
                    self.instruments
                        .iter()
                        .find(|i| i.id() == *id)
                        .cloned()
                        .ok_or_else(|| io::Error::other(format!("missing bound instrument {id}")))
                })
                .collect::<io::Result<_>>()?;
            // The live role compiler requires a two-sided book to open.
            // A historical single-price venue validates its own execution
            // reference at admission. Keep every declared role dependency.
            if let Some(streams) = &self.market_streams {
                plan.map_bars(|declared| {
                    let id = declared.instrument_id();
                    let feeds = streams
                        .get(&id)
                        .ok_or_else(|| format!("missing data for {id}"))?;
                    feeds
                        .strategy_bar(id, &timeframe(&declared))
                        .map_err(|e| e.to_string())
                })
                .map_err(io::Error::other)?;
                for (&target, needs) in &mut plan.required {
                    if streams.get(&target).is_some_and(|f| !f.has_quotes()) {
                        needs.feeds.retain(|&(id, input)| {
                            id != target || !matches!(input, InputGap::Quote)
                        });
                    }
                }
            }
            let role_gate = RoleGate::new(plan, ordered_instruments.clone());
            let session = role_gate.plan.session.clone();
            let indicator_bars = role_gate.plan.bars.clone();
            let subscriptions =
                role_gate.bridge_subscriptions(callbacks.mark_funding, callbacks.timer_ms);
            let subscribed = StrategyMarketCallbacks {
                quote: subscriptions.quotes,
                trade: subscriptions.trades,
                book_deltas: subscriptions.book_deltas,
                bar: !subscriptions.bar_types.is_empty(),
                mark_funding: callbacks.mark_funding,
                timer_ms: callbacks.timer_ms,
            };
            let core = BacktestStrategyCore::new_multi(self.strategy_id, ordered_instruments)
                .with_role_gate(Some(role_gate))
                .with_market_resolver(self.market_resolver);
            (
                session,
                None,
                indicator_bars,
                subscribed,
                subscriptions,
                core,
            )
        } else {
            let id = self.instruments[0].id();
            let feeds = self.market_streams.as_ref().and_then(|s| s.get(&id));
            let mut periods = BTreeMap::new();
            if let Some(feeds) = feeds {
                if indicators.inputs.quote && !feeds.has_quotes() {
                    return Err(io::Error::other("missing required indicator input: quote"));
                }
                if indicators.inputs.book_deltas && !feeds.l2 {
                    return Err(io::Error::other(
                        "missing required indicator input: L2 depth",
                    ));
                }
                if indicators.inputs.trade && !feeds.trades {
                    return Err(io::Error::other("missing required indicator input: trades"));
                }
                periods.extend(feeds.bars.iter().map(|bt| (timeframe(bt), *bt)));
            }
            for period in &indicators.timeframes {
                if let Some(feeds) = feeds {
                    let bt = feeds.strategy_bar(id, period).map_err(io::Error::other)?;
                    self.indicator_bars.insert(period.clone(), bt);
                    periods.insert(period.clone(), bt);
                } else if !self.indicator_bars.contains_key(period) {
                    return Err(io::Error::other(format!(
                        "missing required bar input {period}"
                    )));
                }
            }
            if (callbacks.bar || indicators.inputs.bar) && self.bar_type.is_none() {
                match periods.len() {
                    1 => self.bar_type = periods.values().next().copied(),
                    _ if indicators.inputs.bar => {
                        return Err(io::Error::other(
                            "a bar indicator without a timeframe requires exactly one selected bar interval",
                        ));
                    }
                    _ => self.indicator_bars.extend(periods),
                }
            }
            let subscribed = StrategyMarketCallbacks {
                quote: callbacks.quote || indicators.inputs.quote,
                trade: callbacks.trade || indicators.inputs.trade,
                book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
                bar: callbacks.bar || indicators.inputs.bar || !indicators.timeframes.is_empty(),
                mark_funding: callbacks.mark_funding,
                timer_ms: callbacks.timer_ms,
            };
            let session_sub = StrategyMarketCallbacks {
                bar: self.bar_type.is_some() || !self.indicator_bars.is_empty(),
                ..subscribed
            };
            let primary_id = self.instruments[0].id();
            let extra_instruments: Vec<InstrumentId> = self
                .instruments
                .iter()
                .skip(1)
                .map(Instrument::id)
                .collect();
            let session = Session::single(primary_id, session_sub);
            let bar_types = build_bar_type_table(self.bar_type, &self.indicator_bars);
            let subscriptions = BridgeSubscriptions {
                instrument_id: primary_id,
                extra_instruments,
                // Receipts and funding updates run before the next quote
                // and may read the previously delivered book.
                quotes: subscribed.quote || execution_callbacks || subscribed.mark_funding,
                trades: subscribed.trade,
                book_deltas: subscribed.book_deltas,
                bar_types,
                mark_funding: subscribed.mark_funding,
                timer_ms: subscribed.timer_ms,
                role_gate: None,
            };
            let core = BacktestStrategyCore::new_multi(self.strategy_id, self.instruments)
                .with_market_resolver(self.market_resolver);
            (
                session,
                self.bar_type,
                self.indicator_bars,
                subscribed,
                subscriptions,
                core,
            )
        };

        if let Some(streams) = self.market_streams {
            core.configure_market_streams(streams);
        }

        // Only a synchronous, single-market quote stream can read the current
        // cache lazily. Earlier receipts and other inputs need their own frame.
        let quote_book = if subscriptions.role_gate.is_some()
            || subscribed.book_deltas
            || subscribed.mark_funding
            || execution_callbacks
        {
            QuoteBook::Eager
        } else if !subscribed.quote && subscribed.timer_ms.is_none() {
            QuoteBook::AtStop
        } else if subscribed.quote
            && subscriptions.extra_instruments.is_empty()
            && !subscribed.trade
            && !subscribed.bar
        {
            runtime.defer_quote_book(move |quote, depth| {
                capture_book_snapshot(
                    &cache_rc.borrow(),
                    quote.instrument_id,
                    depth.min(DEFAULT_BOOK_SNAPSHOT_DEPTH),
                    None,
                )
            });
            QuoteBook::OnRead
        } else {
            QuoteBook::Eager
        };
        let mut handler = SyncDirectDriver {
            deferred_start_ns: self.deferred_start_ns,
            _staged: self.staged,
            runtime,
            emitted_trades,
            tokio_rt: Rc::new(tokio_rt),
            stamp: StepStamp {
                run_id: session.session_id,
                generation: 1,
                ..StepStamp::default()
            },
            core,
            callbacks: subscribed,
            quote_book,
            execution_callbacks,
            status_tx: self.status_tx,
            finished: false,
        };
        match handler.run_start(session, bar_type, indicator_bars, initial_params) {
            Ok((start_logs, start_cmds)) => {
                let (rp, rv, rs) = (
                    handler.runtime.params().clone(),
                    handler.runtime.param_version(),
                    handler.runtime.param_schema().clone(),
                );
                handler.core.set_startup_commands(start_cmds);
                handler
                    .core
                    .publish_status(&handler.status_tx, start_logs, |s| {
                        s.state = StrategyState::Running;
                        s.param_version = rv;
                        s.params = rp;
                        s.param_schema = rs;
                    });
            }
            Err(err) => {
                let msg = err.to_string();
                handler.finished = true;
                handler
                    .core
                    .publish_status(&handler.status_tx, Vec::new(), |s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                return Err(err);
            }
        }
        Ok((Box::new(handler), subscriptions))
    }
}

impl BacktestStepHandlerFactory for SyncDirectDriverFactory {
    fn configure_market_streams(&mut self, streams: Arc<MarketStreams>) {
        self.market_streams = Some(streams);
    }
    fn build_on_engine_thread(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
        self.build_inner(cache_rc, None)
    }
    fn build_on_engine_thread_with_stop_flag(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
        stop_flag: Arc<AtomicBool>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
        self.build_inner(cache_rc, Some(stop_flag))
    }
    fn abort_startup(self: Box<Self>) {
        self.status_tx.send_modify(|s| {
            if matches!(
                s.state,
                StrategyState::Starting | StrategyState::Running | StrategyState::Paused
            ) {
                s.state = StrategyState::Stopped;
            }
        });
    }
}

enum QuoteBook {
    Eager,
    OnRead,
    AtStop,
}

pub struct SyncDirectDriver {
    deferred_start_ns: Option<u64>,
    _staged: Arc<StagedStrategy>,
    runtime: TsStrategyCore,
    emitted_trades: SharedTrades,
    tokio_rt: Rc<tokio::runtime::Runtime>,
    stamp: StepStamp,
    core: BacktestStrategyCore,
    callbacks: StrategyMarketCallbacks,
    quote_book: QuoteBook,
    execution_callbacks: bool,
    status_tx: watch::Sender<StrategyStatus>,
    finished: bool,
}

impl SyncDirectDriver {
    fn drain_emitted_trades(&self) -> Vec<StrategyTradeAction> {
        let mut pending = self.emitted_trades.borrow_mut();
        pending.bytes.reset();
        std::mem::take(&mut pending.actions)
    }

    fn sync_warmed(&mut self) {
        if self.runtime.has_indicator_deps()
            && let Some(gate) = self.core.role_gate().cloned()
        {
            let warmed = self.tokio_rt.block_on(self.runtime.warmed_indicators());
            gate.warmed(warmed);
        }
    }

    fn plan_emitted(
        &mut self,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        logs: &mut Vec<String>,
    ) -> io::Result<Vec<BufferedStrategyCommand>> {
        let actions = self.drain_emitted_trades();
        self.plan_actions(actions, cache, ts_event_ns, logs)
    }

    fn plan_actions(
        &mut self,
        actions: Vec<StrategyTradeAction>,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        logs: &mut Vec<String>,
    ) -> io::Result<Vec<BufferedStrategyCommand>> {
        if actions.is_empty() {
            return Ok(Vec::new());
        }
        let (mut commands, denials) =
            self.core
                .plan_fire_and_forget_trades(actions, cache, ts_event_ns);
        if self.execution_callbacks && !denials.is_empty() {
            for denial in &denials {
                logs.extend(
                    self.tokio_rt
                        .block_on(self.runtime.invoke_execution(denial))
                        .map_err(io::Error::other)?,
                );
                let follow_up = self.drain_emitted_trades();
                if !follow_up.is_empty() {
                    commands.extend(
                        self.core
                            .plan_fire_and_forget_trades(follow_up, cache, ts_event_ns)
                            .0,
                    );
                }
            }
        }
        Ok(commands)
    }

    fn run_start(
        &mut self,
        session: Session,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        initial_params: BTreeMap<String, Value>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let mut logs = self
            .tokio_rt
            .block_on(self.runtime.initialize_session(
                session,
                bar_type,
                indicator_bars.clone(),
                build_bar_type_table(bar_type, &indicator_bars),
                initial_params,
                self.deferred_start_ns.is_some(),
            ))
            .map_err(io::Error::other)?;
        let commands =
            self.plan_emitted(None, self.deferred_start_ns.unwrap_or_default(), &mut logs)?;
        Ok((logs, commands))
    }

    fn fault_step(
        &mut self,
        commands: Vec<BufferedStrategyCommand>,
        err: io::Error,
    ) -> BacktestStepOutput {
        self.finished = true;
        let msg = err.to_string();
        self.status_tx.send_modify(|s| {
            s.state = StrategyState::Faulted;
            s.last_error = Some(bounded_message(&msg));
        });
        BacktestStepOutput {
            commands,
            faulted: Some(msg),
        }
    }
}

impl TsExecutionDriver for SyncDirectDriver {
    async fn step(&mut self, frame: StrategyStepEnvelope) -> io::Result<StrategyStepOutcome> {
        let stamp = frame.stamp;
        if !stamp.follows(self.stamp) || stamp.param_version != self.runtime.param_version() {
            return Err(io::Error::other("Stale backtest strategy frame"));
        }
        self.stamp = stamp;
        let logs = self
            .runtime
            .process_step_batch(&frame.request, false)
            .await
            .map_err(io::Error::other)?;
        if let Some(gate) = self.core.role_gate() {
            for d in &frame.request.book_deltas {
                gate.book(d);
            }
            for t in &frame.request.trades {
                gate.trade(t);
            }
            for q in &frame.request.quotes {
                gate.quote(q);
            }
            for b in &frame.request.bars {
                gate.bar(b);
            }
            if self.runtime.has_indicator_deps() {
                gate.warmed(self.runtime.warmed_indicators().await);
            }
        }
        Ok(StrategyStepOutcome {
            stamp,
            actions: self.drain_emitted_trades(),
            logs,
        })
    }
}

impl BacktestStepHandler for SyncDirectDriver {
    fn needs_quote_snapshot(&self) -> bool {
        matches!(self.quote_book, QuoteBook::Eager)
    }

    fn warmup(&mut self, data: &Data) -> io::Result<()> {
        let event = match data {
            Data::BookDeltas(d) if self.callbacks.book_deltas => MarketEvent::BookDeltas(d),
            Data::Quote(q) if self.callbacks.quote => MarketEvent::Quote(q),
            Data::Trade(t) if self.callbacks.trade => MarketEvent::Trade(t),
            Data::Bar(b) if self.callbacks.bar => MarketEvent::Bar(b),
            _ => return Ok(()),
        };
        self.tokio_rt
            .block_on(self.runtime.process_market(event, true))
            .map_err(io::Error::other)?;
        if let Some(gate) = self.core.role_gate() {
            match event {
                MarketEvent::BookDeltas(d) => gate.book(d),
                MarketEvent::Quote(q) => gate.quote(q),
                MarketEvent::Trade(t) => gate.trade(t),
                MarketEvent::Bar(b) => gate.bar(b),
            }
        }
        self.sync_warmed();
        Ok(())
    }

    fn open_trading_window(&mut self) -> io::Result<()> {
        if let Some(start_ns) = self.deferred_start_ns.take() {
            let mut logs = self
                .tokio_rt
                .block_on(self.runtime.invoke("on_start", None))
                .map_err(io::Error::other)?;
            let commands = self.plan_emitted(None, start_ns, &mut logs)?;
            self.core.set_startup_commands(commands);
            self.core.publish_status(&self.status_tx, logs, |_| {});
        }
        Ok(())
    }

    fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }
    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        self.core.take_startup_commands()
    }

    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        cache: &Cache,
    ) -> BacktestStepOutput {
        if self.finished {
            return BacktestStepOutput::default();
        }
        let mut all_commands = self.core.take_startup_commands();
        let ts = input.ts_event_ns;
        let mut step_logs = Vec::new();
        let mut events = input.execution_events;
        if self.execution_callbacks {
            events.extend(rejections_to_order_denied(
                self.core.strategy_id(),
                self.core.instrument().id(),
                &input.rejected_commands,
                ts,
            ));
        } else {
            events.clear();
        }
        let cb = self.callbacks;
        let (mut book_inc, mut quote_inc, mut trade_inc, mut bar_inc) = (0, 0, 0, 0);
        // One engine dispatch can carry older receipts, a book/quote pair
        // and a timer. Plan each callback before any later gate or indicator
        // update can authorize its actions. All share the same cache borrow.
        let rt = self.tokio_rt.clone();
        let result = (|| -> io::Result<()> {
            let mut deliver = |request: StepBatch| -> io::Result<()> {
                let seq = self.stamp.seq + 1;
                let stamp = StepStamp {
                    seq,
                    ts_ns: request.event_time_ns().unwrap_or(ts),
                    param_version: self.runtime.param_version(),
                    state_version: seq,
                    ..self.stamp
                };
                let outcome = rt.block_on(VeloStrategyBridge::step(
                    self,
                    StrategyStepEnvelope { stamp, request },
                ))?;
                step_logs.extend(outcome.logs);
                all_commands.extend(self.plan_actions(
                    outcome.actions,
                    Some(cache),
                    ts,
                    &mut step_logs,
                )?);
                Ok(())
            };
            for event in events {
                deliver(StepBatch {
                    execution_events: vec![event],
                    ..Default::default()
                })?;
            }
            if let Some(event) = input.mark_funding.filter(|_| cb.mark_funding) {
                deliver(StepBatch {
                    mark_funding: vec![event],
                    ..Default::default()
                })?;
            }
            let mut snapshot: Vec<_> = input.book_snapshot.into_iter().collect();
            if let Some(book) = input.book_deltas.filter(|_| cb.book_deltas) {
                deliver(StepBatch {
                    book_deltas: vec![*book],
                    book_snapshots: if cb.quote && input.quote.is_some() {
                        snapshot.clone()
                    } else {
                        std::mem::take(&mut snapshot)
                    },
                    ..Default::default()
                })?;
                book_inc = 1;
            }
            if let Some(trade) = input.trade.filter(|_| cb.trade) {
                deliver(StepBatch {
                    trades: vec![trade],
                    book_snapshots: std::mem::take(&mut snapshot),
                    ..Default::default()
                })?;
                trade_inc = 1;
            }
            if let Some(quote) = input.quote.filter(|_| cb.quote) {
                deliver(StepBatch {
                    quotes: vec![quote],
                    book_snapshots: std::mem::take(&mut snapshot),
                    ..Default::default()
                })?;
                quote_inc = 1;
            }
            if let Some(bar) = input.bar.filter(|_| cb.bar) {
                deliver(StepBatch {
                    bars: vec![bar],
                    book_snapshots: std::mem::take(&mut snapshot),
                    ..Default::default()
                })?;
                bar_inc = 1;
            }
            let timer_now_ms = input.timer_now_ms.filter(|_| cb.timer_ms.is_some());
            if timer_now_ms.is_some() || (book_inc == 0 && !snapshot.is_empty()) {
                deliver(StepBatch {
                    timer_now_ms,
                    book_snapshots: snapshot,
                    ..Default::default()
                })?;
            }
            Ok(())
        })();
        if let Err(e) = result {
            return self.fault_step(all_commands, e);
        }
        if !step_logs.is_empty() || book_inc > 0 || quote_inc > 0 || trade_inc > 0 || bar_inc > 0 {
            self.core.publish_status(&self.status_tx, step_logs, |s| {
                s.book_updates_processed += book_inc;
                s.quotes_processed += quote_inc;
                s.trades_processed += trade_inc;
                s.bars_processed += bar_inc;
            });
        }
        BacktestStepOutput {
            commands: all_commands,
            faulted: None,
        }
    }

    fn on_finish(&mut self, trailing_exec_events: Vec<StrategyExecutionEvent>) {
        self.on_finish_with_context(trailing_exec_events, Vec::new());
    }

    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        let _ = self.finish_inner(trailing_exec_events, trailing_rejections, None);
    }

    fn on_finish_with_cache(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
        cache: &Cache,
    ) -> Vec<BufferedStrategyCommand> {
        self.finish_inner(trailing_exec_events, trailing_rejections, Some(cache))
    }
}

impl SyncDirectDriver {
    fn finish_inner(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
        cache: Option<&Cache>,
    ) -> Vec<BufferedStrategyCommand> {
        if self.deferred_start_ns.is_some() {
            self.finished = true;
            self.status_tx
                .send_modify(|s| s.state = StrategyState::Stopped);
            return Vec::new();
        }
        if self.finished || self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
            return Vec::new();
        }
        self.finished = true;
        self.core.clear_startup_commands();
        let fault = |tx: &watch::Sender<StrategyStatus>, msg: &str| {
            tx.send_modify(|s| {
                s.state = StrategyState::Faulted;
                s.last_error = Some(bounded_message(msg));
            });
        };
        if self.execution_callbacks {
            let denials = rejections_to_order_denied(
                self.core.strategy_id(),
                self.core.instrument().id(),
                &trailing_rejections,
                0,
            );
            for ev in trailing_exec_events.iter().chain(denials.iter()) {
                match self.tokio_rt.block_on(self.runtime.invoke_execution(ev)) {
                    Ok(logs) => {
                        let _ = self.drain_emitted_trades();
                        self.core.publish_status(&self.status_tx, logs, |_| {});
                    }
                    Err(err) => {
                        fault(&self.status_tx, &err);
                        return Vec::new();
                    }
                }
            }
        }
        // A strategy without a per-quote consumer can still read the final
        // book in on_stop, even if its last trade/bar was many frames ago.
        if matches!(self.quote_book, QuoteBook::AtStop)
            && let Some(cache) = cache
        {
            let id = self.core.instrument().id();
            if let Some(quote) = cache.quote(&id)
                && let Some(book) =
                    capture_book_snapshot(cache, id, DEFAULT_BOOK_SNAPSHOT_DEPTH, Some(quote))
            {
                self.runtime.update_book_snapshot(book);
            }
        }
        match self.tokio_rt.block_on(self.runtime.invoke("on_stop", None)) {
            Ok(mut stop_logs) => {
                let stop_cmds = self
                    .plan_emitted(cache, 0, &mut stop_logs)
                    .unwrap_or_default();
                self.core.publish_status(&self.status_tx, stop_logs, |_| {});
                if self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
                    let msg = self
                        .runtime
                        .guard_fault()
                        .map_or("Strategy faulted during on_stop", |f| f.message());
                    fault(&self.status_tx, msg);
                    return stop_cmds;
                }
                self.status_tx.send_modify(|s| {
                    if matches!(
                        s.state,
                        StrategyState::Starting | StrategyState::Running | StrategyState::Paused
                    ) {
                        s.state = StrategyState::Stopped;
                    }
                });
                stop_cmds
            }
            Err(err) => {
                let msg = self
                    .runtime
                    .guard_fault()
                    .map_or(err, |f| f.message().to_owned());
                fault(&self.status_tx, &msg);
                Vec::new()
            }
        }
    }
}
