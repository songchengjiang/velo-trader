// SPDX-License-Identifier: LGPL-3.0-or-later
//! In-process V8 backtest strategy handler for headless `velo strat bt run` / `velo strat bt opt`.

use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    io,
    rc::Rc,
    sync::{Arc, atomic::AtomicBool},
};

use crate::execution::driver::{
    BacktestStepHandler, BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
    CommandOrigin, DeferredCancel, DenialChain, ReceiptContext,
};
use crate::execution::strategy::{
    BacktestStrategyCore, MarketResolver, answer_backtest_query_with_resolver,
    rejections_to_order_denied,
};
use crate::replay::{MarketStreams, timeframe};
use nautilus_common::cache::Cache;
use nautilus_model::{
    data::{BarType, Data},
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use serde_json::Value;
use tokio::sync::watch;
use velo_command::strategy::{
    StrategyIndicatorSubscriptions, StrategyMarketCallbacks, StrategyQueryResult, StrategyState,
    StrategyStatus, coerce_cli_params,
};
use velo_engine_core::execution::{BufferedStrategyCommand, CommandRejection};
use velo_engine_core::{
    StrategyStepOutcome, TsExecutionDriver,
    bridge::{
        BridgeSubscriptions, CompiledSession, DEFAULT_BOOK_SNAPSHOT_DEPTH, SessionConfig,
        SessionDelivery, VeloStrategyBridge, capture_book_snapshot,
    },
    strategy_staging::StagedStrategy,
    strategy_status::bounded_message,
};
use velo_strategy_step::{
    InputGap, RolePlan, Session, StepBatch, StepStamp, StrategyExecutionEvent, StrategyQuery,
    StrategyStepEnvelope, StrategyTrade, StrategyTradeAction,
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
    decision: Option<(
        velo_command::strategy_log::DecisionLogMode,
        u64,
        velo_strategy_step::DecisionSink,
    )>,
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

fn resolve_role_feeds(plan: &mut RolePlan, streams: Option<&MarketStreams>) -> io::Result<()> {
    // The live role compiler requires a two-sided book to open.
    // A historical single-price venue validates its own execution
    // reference at admission. Keep every declared role dependency.
    if let Some(streams) = streams {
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
                needs
                    .feeds
                    .retain(|&(id, input)| id != target || !matches!(input, InputGap::Quote));
            }
        }
    }

    Ok(())
}

fn resolve_single_bars(
    streams: Option<&MarketStreams>,
    id: InstrumentId,
    mut main: Option<BarType>,
    mut indicator_bars: BTreeMap<String, BarType>,
    indicators: &StrategyIndicatorSubscriptions,
    on_bar: bool,
) -> io::Result<(Option<BarType>, BTreeMap<String, BarType>)> {
    let feeds = streams.and_then(|s| s.get(&id));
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
            indicator_bars.insert(period.clone(), bt);
            periods.insert(period.clone(), bt);
        } else if !indicator_bars.contains_key(period) {
            return Err(io::Error::other(format!(
                "missing required bar input {period}"
            )));
        }
    }
    if (on_bar || indicators.inputs.bar) && main.is_none() {
        match periods.len() {
            1 => main = periods.values().next().copied(),
            _ if indicators.inputs.bar => {
                return Err(io::Error::other(
                    "a bar indicator without a timeframe requires exactly one selected bar interval",
                ));
            }
            _ => indicator_bars.extend(periods),
        }
    }

    Ok((main, indicator_bars))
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
            decision: None,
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
            decision: None,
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
    pub fn with_decision_log(
        mut self,
        mode: velo_command::strategy_log::DecisionLogMode,
        sample: u64,
        sink: velo_strategy_step::DecisionSink,
    ) -> Self {
        self.decision = Some((mode, sample, sink));
        self
    }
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
        let sourcemap = self
            .staged
            .sourcemap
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
                    sourcemap,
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

        let execution_callbacks = runtime.execution_callbacks;
        let streams = self.market_streams.as_deref();
        let CompiledSession {
            session,
            bar_type,
            indicator_bars,
            subscribed,
            subscriptions,
        } = SessionConfig {
            delivery: SessionDelivery::Direct,
            roles: self.roles,
            callbacks,
            indicators: &indicators,
            execution_callbacks,
            bar_type: self.bar_type,
        }
        .compile(
            &mut self.instruments,
            |plan| resolve_role_feeds(plan, streams),
            |id, main| {
                resolve_single_bars(
                    streams,
                    id,
                    main,
                    self.indicator_bars,
                    &indicators,
                    callbacks.bar,
                )
            },
        )
        .inspect_err(|err| Self::record_fault(&self.status_tx, &err.to_string()))?;
        let mut core = BacktestStrategyCore::new_multi(self.strategy_id, self.instruments)
            .with_role_gate(subscriptions.role_gate.clone())
            .with_market_resolver(self.market_resolver);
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
            trace: match self.decision {
                Some((mode, sample, sink)) => {
                    velo_strategy_step::DecisionTrace::configured(mode, sample, Some(sink))?
                }
                None => velo_strategy_step::DecisionTrace::from_env()?,
            },
            deferred_start_ns: self.deferred_start_ns,
            _staged: self.staged,
            runtime,
            emitted_trades,
            awaiting_quote: None,
            receipts: Rc::default(),
            held_origins: VecDeque::new(),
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
        match handler.run_start(
            session,
            bar_type,
            indicator_bars,
            subscriptions.bar_types.clone(),
            initial_params,
        ) {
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

type Receipt = (StrategyExecutionEvent, Option<DenialChain>);
type ReceiptQueue = VecDeque<Receipt>;

fn next_receipt(queue: &mut ReceiptQueue) -> io::Result<Option<Receipt>> {
    let next = queue.pop_front();
    if let Some((_, Some(chain))) = &next {
        chain.charge()?;
    }
    Ok(next)
}

pub struct SyncDirectDriver {
    trace: Option<velo_strategy_step::DecisionTrace>,
    deferred_start_ns: Option<u64>,
    _staged: Arc<StagedStrategy>,
    runtime: TsStrategyCore,
    emitted_trades: SharedTrades,
    awaiting_quote: Option<(InstrumentId, u64, u64)>,
    receipts: Rc<RefCell<ReceiptContext>>,
    held_origins: VecDeque<CommandOrigin>,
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
    fn receipt_queue(
        &mut self,
        rejections: &[CommandRejection],
        executions: Vec<StrategyExecutionEvent>,
        ts: u64,
    ) -> ReceiptQueue {
        let mut events = ReceiptQueue::new();
        if let Some(trace) = &mut self.trace {
            for rejection in rejections {
                for id in &rejection.client_order_ids {
                    trace.denial(id.as_str(), rejection.instrument_id, &rejection.error.code);
                }
            }
            for event in &executions {
                trace.receipt(event);
            }
        }
        if self.execution_callbacks {
            // One origin per rejected command, even when a list produces
            // several callbacks or the first delivery is at shutdown.
            for rejection in rejections {
                let chain = self
                    .receipts
                    .borrow_mut()
                    .rejections
                    .pop_front()
                    .unwrap_or_default();
                let denied = rejections_to_order_denied(
                    self.core.strategy_id(),
                    self.core.instrument().id(),
                    std::slice::from_ref(rejection),
                    ts,
                );
                events.extend(denied.into_iter().map(|event| (event, Some(chain.clone()))));
            }
            events.extend(executions.into_iter().map(|event| (event, None)));
        }
        events
    }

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
        // Startup and shutdown have no market step. Use the same ordered
        // planner and budget as receipt steps, without recursively invoking it.
        let mut queue = ReceiptQueue::new();
        let mut commands = self.plan_actions(
            self.drain_emitted_trades(),
            cache,
            ts_event_ns,
            None,
            &mut queue,
        );
        while let Some((denial, chain)) = next_receipt(&mut queue)? {
            logs.extend(
                self.tokio_rt
                    .block_on(self.runtime.invoke_execution(&denial))
                    .map_err(io::Error::other)?,
            );
            commands.extend(self.plan_actions(
                self.drain_emitted_trades(),
                cache,
                ts_event_ns,
                chain,
                &mut queue,
            ));
        }
        Ok(commands)
    }

    fn hold_actions(&mut self, chain: Option<DenialChain>, ts: u64) {
        let trades = self.emitted_trades.borrow();
        for action in &trades.actions[self.held_origins.len()..] {
            let early_cancel = if matches!(
                action.trade,
                StrategyTrade::CancelAll { .. } | StrategyTrade::CancelAllOwned {}
            ) {
                // Run the regular binding checks before the price-free
                // withdrawal. Keep the action charged until the BBO arrives.
                let (mut commands, _) =
                    self.core
                        .plan_fire_and_forget_trades(vec![action.clone()], None, ts);
                commands.pop().map(|command| {
                    let cancel = Rc::new(DeferredCancel {
                        command,
                        admitted: RefCell::default(),
                    });
                    self.receipts
                        .borrow_mut()
                        .withdrawals
                        .push((cancel.clone(), chain.clone()));
                    cancel
                })
            } else {
                None
            };
            self.held_origins.push_back(CommandOrigin {
                chain: chain.clone(),
                early_cancel,
            });
        }
    }

    fn plan_actions(
        &mut self,
        actions: Vec<StrategyTradeAction>,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        parent: Option<DenialChain>,
        queue: &mut ReceiptQueue,
    ) -> Vec<BufferedStrategyCommand> {
        let mut commands = Vec::new();
        if let Some(trace) = &mut self.trace {
            trace.actions(&actions);
        }
        for action in actions {
            let origin = self
                .held_origins
                .pop_front()
                .unwrap_or_else(|| CommandOrigin {
                    chain: parent.clone(),
                    early_cancel: None,
                });
            if let Some(cancel) = &origin.early_cancel {
                // An empty permit means admission already rejected this
                // cancel. Do not retry it or deliver a second denial.
                if cancel.admitted.borrow().is_some() {
                    commands.push(cancel.command.clone());
                    self.receipts.borrow_mut().commands.push_back(origin);
                }
                continue;
            }
            let startup_cancel = self.execution_callbacks
                && cache.is_none()
                && matches!(
                    action.trade,
                    StrategyTrade::CancelAll { .. } | StrategyTrade::CancelAllOwned {}
                );
            let cancel_id = startup_cancel
                .then(|| nautilus_model::identifiers::ClientOrderId::from(action.cloid.as_str()));
            let (planned, denials) =
                self.core
                    .plan_fire_and_forget_trades(vec![action], cache, ts_event_ns);
            if let Some(trace) = &mut self.trace {
                for denial in &denials {
                    trace.receipt(denial);
                }
            }
            if self.execution_callbacks {
                if let Some(id) = cancel_id
                    && !planned.is_empty()
                {
                    self.receipts.borrow_mut().startup_cancel_ids.push_back(id);
                }
                // One metadata entry per planned command. Lists retain one
                // origin and all denied legs share the same chain counter.
                self.receipts
                    .borrow_mut()
                    .commands
                    .extend(std::iter::repeat_n(origin.clone(), planned.len()));
                if !denials.is_empty() {
                    let chain = origin.chain.unwrap_or_default();
                    queue.extend(
                        denials
                            .into_iter()
                            .map(|event| (event, Some(chain.clone()))),
                    );
                }
            }
            commands.extend(planned);
        }
        commands
    }

    fn run_start(
        &mut self,
        session: Session,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        bar_type_table: Vec<BarType>,
        initial_params: BTreeMap<String, Value>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let mut logs = self
            .tokio_rt
            .block_on(self.runtime.initialize_session(
                session,
                bar_type,
                indicator_bars,
                bar_type_table,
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
            // Keep both the action count and byte budget charged while the
            // native L2 event is waiting for its own paired quote.
            actions: if self.awaiting_quote.is_some() {
                Vec::new()
            } else {
                self.drain_emitted_trades()
            },
            logs,
        })
    }
}

impl BacktestStepHandler for SyncDirectDriver {
    fn step_on_execution(&self, context: &mut Rc<RefCell<ReceiptContext>>) -> bool {
        if self.execution_callbacks {
            *context = self.receipts.clone();
        }
        context.borrow_mut().status_tx = Some(self.status_tx.clone());
        self.execution_callbacks
    }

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
            // A strategy may reach shutdown without a single market step.
            self.stamp.ts_ns = start_ns;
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
        if let Some(trace) = &mut self.trace
            && (input.quote.is_some()
                || input.trade.is_some()
                || input.bar.is_some()
                || (input.book_deltas.is_some() && !self.callbacks.quote))
            && let Err(err) = trace.begin(ts / 1_000_000)
        {
            return self.fault_step(all_commands, err);
        }
        let mut step_logs = Vec::new();
        if self.execution_callbacks {
            let mut context = self.receipts.borrow_mut();
            // The scheduler consumes origins with each returned command batch.
            // A standalone handler may have no scheduler between calls.
            if all_commands.is_empty() {
                context.commands.clear();
            }
            self.awaiting_quote = self.awaiting_quote.or(context.paired_quote.take());
        }
        if let Some(trace) = &mut self.trace {
            if let Some(q) = &input.quote {
                trace.quote(q);
            }
            if let Some(m) = &input.mark_funding {
                trace.mark(m);
            }
        }
        let mut events = self.receipt_queue(&input.rejected_commands, input.execution_events, ts);
        // Fills can re-enter during the L2 half of a frame. Preserve the
        // originating denial chain until the matching BBO prices the action.
        if let Some((id, sequence, at)) = self.awaiting_quote {
            if ts == at && input.quote.is_some_and(|q| q.instrument_id == id) {
                self.awaiting_quote = None;
                all_commands.extend(self.plan_actions(
                    self.drain_emitted_trades(),
                    Some(cache),
                    ts,
                    None,
                    &mut events,
                ));
            } else if ts != at || input.quote.is_some() {
                return self.fault_step(
                    all_commands,
                    io::Error::other(format!("Missing paired quote for {id} sequence {sequence}")),
                );
            }
        }
        let cb = self.callbacks;
        let (mut book_inc, mut quote_inc, mut trade_inc, mut bar_inc) = (0, 0, 0, 0);
        // One engine dispatch can carry older receipts, a book/quote pair
        // and a timer. Plan each callback before any later gate or indicator
        // update can authorize its actions. All share the same cache borrow.
        let rt = self.tokio_rt.clone();
        let result = (|| -> io::Result<()> {
            let mut deliver = |mut market: Option<StepBatch>| -> io::Result<()> {
                // Decisions already in the FIFO precede any planning
                // failures created by their callbacks. Drain before exposing
                // the next market component or advancing the timer.
                loop {
                    let (request, chain) = if let Some((event, chain)) = next_receipt(&mut events)?
                    {
                        (
                            StepBatch {
                                execution_events: vec![event],
                                ..Default::default()
                            },
                            chain,
                        )
                    } else if let Some(request) = market.take() {
                        (request, None)
                    } else {
                        return Ok(());
                    };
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
                    if self.awaiting_quote.is_some() {
                        self.hold_actions(chain, ts);
                    } else {
                        all_commands.extend(self.plan_actions(
                            outcome.actions,
                            Some(cache),
                            ts,
                            chain,
                            &mut events,
                        ));
                    }
                }
            };
            deliver(None)?;
            if let Some(event) = input.mark_funding.filter(|_| cb.mark_funding) {
                deliver(Some(StepBatch {
                    mark_funding: vec![event],
                    ..Default::default()
                }))?;
            }
            let mut snapshot: Vec<_> = input.book_snapshot.into_iter().collect();
            if let Some(book) = input.book_deltas.filter(|_| cb.book_deltas) {
                deliver(Some(StepBatch {
                    book_deltas: vec![*book],
                    book_snapshots: if cb.quote && input.quote.is_some() {
                        snapshot.clone()
                    } else {
                        std::mem::take(&mut snapshot)
                    },
                    ..Default::default()
                }))?;
                book_inc = 1;
            }
            if let Some(trade) = input.trade.filter(|_| cb.trade) {
                deliver(Some(StepBatch {
                    trades: vec![trade],
                    book_snapshots: std::mem::take(&mut snapshot),
                    ..Default::default()
                }))?;
                trade_inc = 1;
            }
            if let Some(quote) = input.quote.filter(|_| cb.quote) {
                deliver(Some(StepBatch {
                    quotes: vec![quote],
                    book_snapshots: std::mem::take(&mut snapshot),
                    ..Default::default()
                }))?;
                quote_inc = 1;
            }
            if let Some(bar) = input.bar.filter(|_| cb.bar) {
                deliver(Some(StepBatch {
                    bars: vec![bar],
                    book_snapshots: std::mem::take(&mut snapshot),
                    ..Default::default()
                }))?;
                bar_inc = 1;
            }
            let timer_now_ms = input.timer_now_ms.filter(|_| cb.timer_ms.is_some());
            if timer_now_ms.is_some() || (book_inc == 0 && !snapshot.is_empty()) {
                deliver(Some(StepBatch {
                    timer_now_ms,
                    book_snapshots: snapshot,
                    ..Default::default()
                }))?;
            }
            Ok(())
        })();
        if let Err(e) = result {
            self.core.publish_status(&self.status_tx, step_logs, |_| {});
            return self.fault_step(all_commands, e);
        }
        if self.emitted_trades.borrow().actions.is_empty() {
            self.awaiting_quote = None;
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
        trailing_rejections: Vec<CommandRejection>,
    ) {
        let _ = self.finish_inner(trailing_exec_events, trailing_rejections, None);
    }

    fn on_finish_with_cache(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<CommandRejection>,
        cache: &Cache,
    ) -> Vec<BufferedStrategyCommand> {
        self.finish_inner(trailing_exec_events, trailing_rejections, Some(cache))
    }
}

impl SyncDirectDriver {
    fn finish_receipts(&mut self, mut events: ReceiptQueue) -> io::Result<()> {
        while let Some((event, _)) = next_receipt(&mut events)? {
            let logs = self
                .tokio_rt
                .block_on(self.runtime.invoke_execution(&event))
                .map_err(io::Error::other)?;
            // Trailing callbacks may observe receipts but cannot place orders.
            let _ = self.drain_emitted_trades();
            self.core.publish_status(&self.status_tx, logs, |_| {});
        }
        Ok(())
    }

    fn finish_inner(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<CommandRejection>,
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
        if self.awaiting_quote.take().is_some() {
            let _ = self.drain_emitted_trades();
            self.held_origins.clear();
        }
        self.core.clear_startup_commands();
        let fault = |tx: &watch::Sender<StrategyStatus>, msg: &str| {
            tx.send_modify(|s| {
                s.state = StrategyState::Faulted;
                s.last_error = Some(bounded_message(msg));
            });
        };
        let events =
            self.receipt_queue(&trailing_rejections, trailing_exec_events, self.stamp.ts_ns);
        if let Err(err) = self.finish_receipts(events).and_then(|()| {
            if let Some(trace) = &mut self.trace {
                trace.finish()?;
            }
            Ok(())
        }) {
            fault(&self.status_tx, &err.to_string());
            return Vec::new();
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
                let stop_cmds = match self.plan_emitted(cache, 0, &mut stop_logs) {
                    Ok(commands) => commands,
                    Err(err) => {
                        self.core.publish_status(&self.status_tx, stop_logs, |_| {});
                        fault(&self.status_tx, &err.to_string());
                        return Vec::new();
                    }
                };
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

#[cfg(test)]
mod receipt_tests {
    use super::*;
    use std::{
        sync::atomic::Ordering,
        time::{Duration, Instant},
    };

    fn write_l2_parquet(path: &std::path::Path, rows: &[(i64, &str, &str)]) {
        use arrow_array::{
            Int64Array, RecordBatch,
            builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
        };
        use arrow_schema::{DataType, Field};
        use parquet::arrow::ArrowWriter;
        use std::fs;
        let times: Vec<i64> = rows.iter().map(|(t, _, _)| 1704083260000 + *t).collect();
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            rows.len() * 2,
        )));
        for &(_, bid, ask) in rows {
            for px in [bid, ask] {
                let sides = levels.values();
                let level = sides.values();
                level
                    .field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(px);
                level
                    .field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value("2.00000");
                level
                    .field_builder::<Int32Builder>(2)
                    .unwrap()
                    .append_value(1);
                level.append(true);
                sides.append(true);
            }
            levels.append(true);
        }
        let batch = RecordBatch::try_from_iter([
            ("time", Arc::new(Int64Array::from(times)) as _),
            ("levels", Arc::new(levels.finish()) as _),
        ])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn job(
        mode: &str,
        source: &str,
        stop: Arc<AtomicBool>,
        workers: &crate::WorkerBudget,
    ) -> (u8, Vec<u8>) {
        run_probe(mode, source, stop, workers, &[], 1, 0)
    }

    fn run_probe(
        mode: &str,
        source: &str,
        stop: Arc<AtomicBool>,
        workers: &crate::WorkerBudget,
        rows: &[(i64, &str, &str)],
        chunk: usize,
        latency: u64,
    ) -> (u8, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        velo_command::test_project::write_test_strategy_project(dir.path().join("probe"), source)
            .unwrap();
        let chunk = chunk.to_string();
        let latency = latency.to_string();
        let mut args = vec![
            mode,
            "--parquet",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/opt_l2.parquet"),
            "--funding-catalog",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/short-funding"),
            "--strategy",
            "probe",
            "--from",
            "1704083260000",
            "--to",
            "1704083290000",
            "--chunk-frames",
            &chunk,
            "--max-order-notional",
            "10",
            "--json",
        ];
        if !rows.is_empty() {
            write_l2_parquet(&dir.path().join("rows.parquet"), rows);
            args[2] = "rows.parquet";
            args.extend(["--submit-latency-ms", &latency]);
        }
        if mode == "opt" {
            args.extend(["--param", "size=1,2,3", "--jobs", "1"]);
        }
        let mut out = Vec::new();
        let code = crate::execute(
            args.into_iter().map(str::to_owned).collect(),
            dir.path(),
            stop,
            &mut out,
            &mut io::sink(),
            workers,
            &mut Default::default(),
        )
        .unwrap();
        (code, out)
    }

    const REST: &[(i64, &str, &str)] = &[
        (0, "100.0", "100.5"),
        (10, "96.5", "97.0"),
        (50, "98.5", "99.0"),
        (100, "99.0", "99.5"),
    ];
    fn replay(script: &str, rows: &[(i64, &str, &str)], latency: u64) -> (u8, Value) {
        let (code, out) = run_probe(
            "run",
            script,
            Arc::default(),
            &crate::WorkerBudget::for_host(1),
            rows,
            1,
            latency,
        );
        (code, serde_json::from_slice(&out).unwrap())
    }

    #[test]
    fn fill_withdraws_pending_orders_before_book_release_and_preserves_later_submits() {
        let same = [
            REST[0],
            (0, "96.5", "97.0"),
            (0, "96.7", "97.2"),
            REST[2],
            REST[3],
        ];
        let script = r#"
            let sent=false;
            function buy(c,price){c.trade.limit({side:"BUY",amount:"0.01000",price})}
            export default {
                on_start(c){buy(c,"98.0")},
                on_quote(c){if(!sent){sent=true;SECOND}},
                on_order_event(c,e){
                    if(e.type==="OrderAccepted") c.log(c.query.orders().map(o=>o.price).join(","));
                    if(e.type==="OrderFilled" && c.query.fills().length===1){CANCEL}
                }
            }"#;
        let single = r#"buy(c,"102.0")"#;
        let list = r#"c.trade.batch({orders:["101.0","102.0"].map(price=>({
            kind:"limit",side:"BUY",amount:"0.01000",price
        }))})"#;
        for rows in [REST, &same[..]] {
            for latency in [9, 10, 11] {
                for (cancel, fills) in [("c.trade.cancelAll({all_owned:true})", 1), ("", 2)] {
                    let src = script.replace("SECOND", single).replace("CANCEL", cancel);
                    let (code, r) = replay(&src, rows, latency);
                    assert_eq!(code, 0, "{r}");
                    assert_eq!(r["summary"]["fill_count"], fills, "{latency} {cancel} {r}");
                    assert_eq!(
                        r["strategies"][0]["recent_logs"].as_array().unwrap().len(),
                        fills,
                        "{r}"
                    );
                }
            }
        }
        for (cancel, fills) in [
            ("", 3),
            ("c.trade.cancelAll({})", 1),
            (
                r#"buy(c,"101.0");c.trade.cancelAll({all_owned:true});buy(c,"100.0")"#,
                2,
            ),
        ] {
            let src = script.replace("SECOND", list).replace("CANCEL", cancel);
            let (code, r) = replay(&src, REST, 10);
            assert_eq!(code, 0, "{r}");
            assert_eq!(r["summary"]["fill_count"], fills, "{r}");
            if fills == 2 {
                assert_eq!(
                    r["strategies"][0]["recent_logs"],
                    serde_json::json!(["98.0", "100.0"]),
                    "{r}"
                );
            }
        }
    }

    #[test]
    fn deferred_cancel_still_counts_toward_the_action_limit() {
        for n in [8, 9] {
            let script = r#"export default {
                on_start(c){c.trade.limit({side:"BUY",amount:"0.01000",price:"98.0"})},
                on_order_event(c,e){
                    if(e.type==="OrderFilled")
                        for(let i=0;i<COUNT;++i)c.trade.cancelAll({all_owned:true});
                }
            }"#
            .replace("COUNT", &n.to_string());
            let (code, r) = replay(&script, REST, 10);
            assert_eq!(code, u8::from(n > 8), "{r}");
            if n > 8 {
                assert!(
                    r["strategies"][0]["last_error"]
                        .as_str()
                        .unwrap()
                        .contains("pending trade limit exceeded"),
                    "{r}"
                );
            }
        }
    }

    #[test]
    fn already_decided_denials_precede_new_planning_or_admission_failures() {
        let script = r#"
            let q=0,d=0;
            function refuse(c,price){c.trade.limit({side:"BUY",amount:"1.00000",price})}
            function bogus(c){c.trade.cancel({order_id:"bogus"})}
            export default {
                on_quote(c){if(++q===START){FIRST}},
                on_order_event(c,e){
                    if(e.type!=="OrderDenied")return;
                    c.log(e.client_order_id.split("-").slice(1).join("-")+"|"+e.reason.split(":")[0]+"|"+e.ts_event);
                    if(++d===1){NEXT}
                    if(TRAP && d===2 && e.reason.includes("order_not_owned"))
                        c.trade.market({side:"BUY",amount:"0.01000",slippage_bps:100});
                }
            }"#;
        let risk = r#"refuse(c,"101.0");refuse(c,"102.0")"#;
        let batch = r#"c.trade.batch({orders:["101.0","102.0"].map(price=>({
            kind:"limit",side:"BUY",amount:"1.00000",price
        }))})"#;
        let r = "risk_order_limit";
        let p = "order_not_owned";
        for (first, next, ids, reasons) in [
            (risk, "bogus(c)", ["1", "2", "3"], [r, r, p]),
            (risk, r#"refuse(c,"103.0")"#, ["1", "2", "3"], [r, r, r]),
            ("bogus(c);bogus(c)", "bogus(c)", ["1", "2", "3"], [p, p, p]),
            (batch, "bogus(c)", ["1-0", "1-1", "2"], [r, r, p]),
        ] {
            for (start, ts) in [("1", "1704083260000"), ("4", "1704083260100")] {
                let src = script
                    .replace("FIRST", first)
                    .replace("NEXT", next)
                    .replace("START", start)
                    .replace("TRAP", if reasons[1] == r { "true" } else { "false" });
                let (code, report) = replay(&src, REST, 0);
                assert_eq!(code, 0, "{report}");
                let expected: Vec<_> = ids
                    .into_iter()
                    .zip(reasons)
                    .map(|(id, reason)| format!("{id}|{reason}|{ts}"))
                    .collect();
                assert_eq!(
                    report["strategies"][0]["recent_logs"],
                    serde_json::json!(expected),
                    "{report}"
                );
                assert_eq!(report["summary"]["fill_count"], 0, "{report}");
            }
        }
    }

    #[test]
    fn denial_chain_budget_survives_book_quote_split_and_intervening_fills() {
        for (price, mixed) in [("90.0", false), ("102.0", false), ("90.0", true)] {
            for n in [32, 33, 34, 1000] {
                let src=r#"
                    let d=0,cid;
                    function bad(c){cid=c.trade.limit({side:"BUY",amount:"1.00000",price:"102.0"})}
                    export default {
                        on_start(c){bad(c);c.trade.limit({side:"BUY",amount:"0.01000",price:"PRICE"})},
                        on_order_event(c,e){
                            if(e.type!=="OrderDenied")return;
                            if(e.client_order_id!==cid || e.ts_event!==1704083260000)
                                throw Error("wrong denial");
                            if(++d>=32)c.log("D"+d);
                            if(d<LIMIT){
                                if(MIX && d%2)cid=c.trade.cancel({order_id:"bogus"});
                                else bad(c);
                            }else c.trade.market({side:"BUY",amount:"0.01000",slippage_bps:100});
                        }
                    }"#.replace("PRICE",price).replace("LIMIT",&n.to_string()).replace("MIX",&mixed.to_string());
                let (code, r) = replay(&src, REST, 0);
                let status = &r["strategies"][0];
                assert_eq!(code, u8::from(n > 32), "{r}");
                assert_eq!(status["recent_logs"], serde_json::json!(["D32"]), "{r}");
                assert_eq!(
                    r["summary"]["fill_count"],
                    u8::from(price == "102.0") + u8::from(n == 32),
                    "{r}"
                );
                if n > 32 {
                    assert_eq!(
                        status["last_error"], "Local rejection callback limit exceeded",
                        "{r}"
                    );
                    assert_eq!(r["summary"]["pending_unsubmitted_commands"], 0, "{r}");
                }
            }
        }
    }

    #[test]
    fn multiple_legs_share_the_denial_budget_of_the_original_action() {
        for n in [32, 33] {
            let src = r#"
                let sent=false,d=0;
                export default {
                    on_quote(c){
                        if(sent)return;
                        sent=true;
                        c.trade.batch({orders:["101.0","102.0"].map(price=>({
                            kind:"limit",side:"BUY",amount:"1.00000",price
                        }))});
                    },
                    on_order_event(c,e){
                        if(e.type!=="OrderDenied")return;
                        if(++d>=32)c.log("D"+d);
                        if(d===2)return;
                        if(d<LIMIT)c.trade.cancel({order_id:"bogus"});
                        else c.trade.market({side:"BUY",amount:"0.01000",slippage_bps:100});
                    }
                }"#
            .replace("LIMIT", &n.to_string());
            let (code, r) = replay(&src, REST, 0);
            assert_eq!(code, u8::from(n > 32), "{r}");
            assert_eq!(
                r["strategies"][0]["recent_logs"],
                serde_json::json!(["D32"]),
                "{r}"
            );
            assert_eq!(r["summary"]["fill_count"], u8::from(n == 32), "{r}");
        }
    }

    #[test]
    fn independent_denial_roots_each_have_a_full_budget() {
        let (code, r) = replay(
            r#"
            let counts=[0,0],ids=[];
            function bad(c,i){ids[i]=c.trade.limit({side:"BUY",amount:"1.00000",price:"102.0"})}
            export default {
                on_start(c){bad(c,0);bad(c,1);c.trade.limit({side:"BUY",amount:"0.01000",price:"90.0"})},
                on_order_event(c,e){
                    if(e.type!=="OrderDenied")return;
                    let i=ids.indexOf(e.client_order_id);
                    if(i<0)throw Error("lost chain");
                    if(++counts[i]<32)bad(c,i);
                    else {c.log("done "+i);c.trade.market({side:"BUY",amount:"0.01000",slippage_bps:100})}
                }
            }"#,
            REST,
            0,
        );
        assert_eq!(code, 0, "{r}");
        assert_eq!(
            r["strategies"][0]["recent_logs"],
            serde_json::json!(["done 0", "done 1"]),
            "{r}"
        );
        assert_eq!(r["summary"]["fill_count"], 2, "{r}");
    }

    #[test]
    fn resting_fill_prices_only_at_its_own_bbo_including_equal_timestamps() {
        let same = [
            REST[0],
            (0, "96.5", "97.0"),
            (0, "96.7", "97.2"),
            REST[2],
            REST[3],
        ];
        let cold = [
            REST[0],
            same[1],
            (50, "100.7", "101.2"),
            (100, "105.5", "106.0"),
        ];
        for (rows, initial, next, fills) in [
            (REST, "98.0", "98.0", 1),
            (&same[..], "98.0", "98.0", 1),
            (&cold[..], "102.0", "101.5", 2),
        ] {
            for quote in ["", "on_quote(){},"] {
                let script=r#"export default {
                    QUOTE
                    on_start(c){ c.trade.limit({side:"BUY",amount:"0.01000",price:"INITIAL"}); },
                    on_order_event(c,e){
                        if(e.type==="OrderAccepted") c.log(c.query.orders().map(o=>o.price)+":"+e.ts_event);
                        if(e.type==="OrderCanceled") c.log("canceled");
                        if(e.type==="OrderFilled" && c.query.fills().length===1)
                            c.trade.market({side:"BUY",amount:"0.01000",slippage_bps:100});
                    }
                }"#.replace("QUOTE",quote).replace("INITIAL",initial);
                let (code, out) = run_probe(
                    "run",
                    &script,
                    Arc::default(),
                    &crate::WorkerBudget::for_host(1),
                    rows,
                    if quote.is_empty() { 1 } else { 16 },
                    0,
                );
                let r: Value = serde_json::from_slice(&out).unwrap();
                assert_eq!(code, 0, "{r}");
                assert_eq!(r["summary"]["fill_count"], fills, "{r}");
                let logs = &r["strategies"][0]["recent_logs"];
                assert_eq!(logs[1], format!("{next}:1704083260050"), "{r}");
                if fills == 1 {
                    assert_eq!(logs[2], "canceled");
                }
            }
        }
    }

    #[test]
    fn repeated_local_denials_keep_event_time_and_are_bounded() {
        for (n, when, count) in [
            (1, "1704083260000@100.5", 1),
            (4, "1704083260100@99.5", 0),
            (0, "", 0),
        ] {
            let script = r#"
                let q=0,deny=0;
                function bad(c){c.trade.limit({side:"BUY",amount:"1.00000",price:"102.0"})}
                export default {
                    on_quote(c){if(++q===START)bad(c)},
                    on_order_event(c,e){
                        if(e.type==="OrderDenied"){
                            c.log(e.ts_event+"@"+c.query.quote().ask_price);
                            if(++deny===1 || LOOP)bad(c);
                            else c.trade.market({side:"BUY",amount:"0.01000",slippage_bps:100});
                        }
                    }
                }
            "#
            .replace("START", &n.max(1).to_string())
            .replace("LOOP", if n == 0 { "true" } else { "false" });
            let (code, out) = run_probe(
                "run",
                &script,
                Arc::default(),
                &crate::WorkerBudget::for_host(1),
                REST,
                1,
                0,
            );
            let r: Value = serde_json::from_slice(&out).unwrap();
            let status = &r["strategies"][0];
            if n == 0 {
                assert_ne!(code, 0, "{r}");
                assert_eq!(
                    status["last_error"],
                    "Local rejection callback limit exceeded"
                );
            } else {
                assert_eq!(code, 0, "{r}");
                assert_eq!(status["recent_logs"], serde_json::json!([when, when]));
                assert_eq!(r["summary"]["fill_count"], count);
            }
        }
    }

    #[test]
    fn ordered_receipts_observe_each_fill_and_schedule_follow_up_only_once() {
        let (code, out) = job(
            "run",
            r#"
            let sent = false;
            export default {
                on_quote(ctx) {
                    if (sent) return;
                    sent = true;
                    for (const amount of ["1.00000", "0.01000", "0.01000"]) {
                        ctx.trade.market({ side: "BUY", amount, slippage_bps: 300 });
                    }
                },
                on_order_event(ctx, ev) {
                    if (ev.type === "OrderDenied") ctx.log("denied");
                    if (ev.type !== "OrderFilled") return;
                    const fills = ctx.query.fills().length;
                    ctx.log("fill " + fills);
                    if (fills === 1) ctx.trade.market({ side: "BUY", amount: "0.01000", slippage_bps: 100 });
                }
            };
        "#,
            Arc::default(),
            &crate::WorkerBudget::for_host(1),
        );
        let report: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(code, 0, "{report}");
        assert_eq!(
            report["strategies"][0]["recent_logs"],
            serde_json::json!(["denied", "fill 1", "fill 2", "fill 3"]),
            "{report}"
        );
    }

    #[test]
    fn receipt_only_strategy_prices_its_follow_up_with_the_paired_quote() {
        let (code, out) = job(
            "run",
            r#"
            export default {
                on_start(ctx) {
                    ctx.trade.limit({ side: "BUY", amount: "0.01000", price: "102.0" });
                },
                on_order_event(ctx, ev) {
                    if (ev.type !== "OrderFilled") return;
                    if (ctx.query.fills().length === 1) {
                        ctx.trade.market({ side: "BUY", amount: "0.01000", slippage_bps: 100 });
                    }
                }
            };
        "#,
            Arc::default(),
            &crate::WorkerBudget::for_host(1),
        );
        let report: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(code, 0, "{report}");
        assert_eq!(report["summary"]["fill_count"], 2, "{report}");
        assert_eq!(report["strategies"][0]["quotes_processed"], 0);
    }

    #[test]
    fn canceled_opt_releases_engine_lane_and_publishes_no_rankings() {
        let workers = crate::WorkerBudget::for_host(1);
        let before = workers.memory.free();
        let lane = crate::budget::lane_bytes(1, 1, false);
        let stop = Arc::new(AtomicBool::new(false));
        std::thread::scope(|scope| {
            let task = scope.spawn(|| {
                job(
                    "opt",
                    r#"
                export default {
                    params: { size: { type: "integer", default: 1, min: 1, max: 3 } },
                    on_quote() { while (true) {} }
                };
            "#,
                    stop.clone(),
                    &workers,
                )
            });
            // Wait for actual trial admission, not a sleep or a pre-set flag.
            let until = Instant::now() + Duration::from_secs(10);
            while before - workers.memory.free() < lane {
                assert!(!task.is_finished() && Instant::now() < until);
                std::thread::yield_now();
            }
            stop.store(true, Ordering::Release);
            let (code, out) = task.join().unwrap();
            assert_eq!(code, 130);
            assert!(out.is_empty());
            assert!(before - workers.memory.free() < lane); // decoded window may stay cached
        });
    }
}
