//! In-process V8 backtest strategy handler for headless `velo bt run` / `velo bt opt`.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    io,
    rc::Rc,
    sync::{Arc, atomic::AtomicBool},
};

use crate::execution::driver::{
    BacktestStepHandler, BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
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
use velo_command::{
    binding::RolePlan,
    strategy::{
        StrategyExecutionEvent, StrategyIndicatorSubscriptions, StrategyMarketCallbacks,
        StrategyQuery, StrategyQueryResult, StrategyState, StrategyStatus, coerce_cli_params,
    },
    strategy_step::{
        InputGap, Session, StepBatch, StepStamp, StrategyStepEnvelope, StrategyTradeAction,
    },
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
            deferred_start_ns: self.deferred_start_ns,
            _staged: self.staged,
            runtime,
            emitted_trades,
            awaiting_quote: None,
            denial_callbacks: 0,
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

pub struct SyncDirectDriver {
    deferred_start_ns: Option<u64>,
    _staged: Arc<StagedStrategy>,
    runtime: TsStrategyCore,
    emitted_trades: SharedTrades,
    awaiting_quote: Option<(InstrumentId, u64, u64)>,
    denial_callbacks: usize,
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

    // Charge each synthetic event, including fan-out from multi-leg
    // orders and denials raised by planning a denial callback's commands.
    fn charge_denials(&mut self, count: usize) -> io::Result<()> {
        self.denial_callbacks = self.denial_callbacks.saturating_add(count);
        if self.denial_callbacks > crate::execution::driver::MAX_DENIAL_CALLBACKS {
            return Err(io::Error::other("Local rejection callback limit exceeded"));
        }
        Ok(())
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
        if self.execution_callbacks {
            self.charge_denials(denials.len())?;
            let mut pending = std::collections::VecDeque::from(denials);
            while let Some(denial) = pending.pop_front() {
                logs.extend(
                    self.tokio_rt
                        .block_on(self.runtime.invoke_execution(&denial))
                        .map_err(io::Error::other)?,
                );
                let follow_up = self.drain_emitted_trades();
                if !follow_up.is_empty() {
                    let (planned, rejected) =
                        self.core
                            .plan_fire_and_forget_trades(follow_up, cache, ts_event_ns);
                    self.charge_denials(rejected.len())?;
                    commands.extend(planned);
                    pending.extend(rejected);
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
    fn step_on_execution(&mut self, paired_quote: Option<(InstrumentId, u64, u64)>) -> bool {
        if self.execution_callbacks && self.awaiting_quote.is_none() {
            self.awaiting_quote = paired_quote;
        }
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
        // Fills can re-enter during the L2 half of a frame. Run the callback
        // against the current Cache immediately, but never price its actions
        // with the previous BBO. Plan them before this frame's quote callback.
        if input.rejected_commands.is_empty() {
            self.denial_callbacks = 0;
        } else if self.execution_callbacks
            && let Err(err) = self.charge_denials(
                input
                    .rejected_commands
                    .iter()
                    .map(|r| r.client_order_ids.len())
                    .sum(),
            )
        {
            return self.fault_step(all_commands, err);
        }
        if let Some((id, sequence, at)) = self.awaiting_quote {
            if ts == at && input.quote.is_some_and(|q| q.instrument_id == id) {
                self.awaiting_quote = None;
                match self.plan_emitted(Some(cache), ts, &mut step_logs) {
                    Ok(commands) => all_commands.extend(commands),
                    Err(err) => return self.fault_step(all_commands, err),
                }
            } else if ts != at || input.quote.is_some() {
                return self.fault_step(
                    all_commands,
                    io::Error::other(format!("Missing paired quote for {id} sequence {sequence}")),
                );
            }
        }
        // The replay port delivers a native report immediately. Any local
        // admission failures already pending when it arrived precede it.
        let events = if !self.execution_callbacks {
            Vec::new()
        } else if input.rejected_commands.is_empty() {
            input.execution_events
        } else {
            let mut ordered = rejections_to_order_denied(
                self.core.strategy_id(),
                self.core.instrument().id(),
                &input.rejected_commands,
                ts,
            );
            ordered.extend(input.execution_events);
            ordered
        };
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
        }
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
            for ev in denials.iter().chain(&trailing_exec_events) {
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
        run_probe(mode, source, stop, workers, &[], 1)
    }

    fn run_probe(
        mode: &str,
        source: &str,
        stop: Arc<AtomicBool>,
        workers: &crate::WorkerBudget,
        rows: &[(i64, &str, &str)],
        chunk: usize,
    ) -> (u8, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("probe.ts"), source).unwrap();
        let chunk = chunk.to_string();
        let mut args = vec![
            mode,
            "--parquet",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../apps/cli/tests/fixtures/opt_l2.parquet"
            ),
            "--funding-catalog",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/short-funding"),
            "--strategy",
            "probe.ts",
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
            args.extend(["--submit-latency-ms", "0"]);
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
                );
                let r: Value = serde_json::from_slice(&out).unwrap();
                assert_eq!(code, 0, "{r}");
                assert_eq!(r["summary"]["fill_count"], fills, "{r}");
                let logs = &r["strategies"][0]["recent_logs"];
                assert_eq!(logs[1], format!("{next}:1704083260050000000"), "{r}");
                if fills == 1 {
                    assert_eq!(logs[2], "canceled");
                }
            }
        }
    }

    #[test]
    fn repeated_local_denials_keep_event_time_and_are_bounded() {
        for (n, when, count) in [
            (1, "1704083260000000000@100.5", 1),
            (4, "1704083260100000000@99.5", 0),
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
        let lane = crate::budget::lane_bytes(1, 1);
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
