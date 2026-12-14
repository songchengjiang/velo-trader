//! In-process V8 backtest strategy handler for headless `velo-runner run`.
//!
//! Runs zero-IPC, zero-serialization V8 strategy callbacks directly on `BacktestEngine`'s
//! dedicated OS thread:
//! - `InProcessChannel` implements `StrategyHostChannel` by directly borrowing
//!   `Rc<RefCell<Cache>>` (**zero `unsafe`**) and delegating to
//!   `velo_engine_core::backtest_strategy_core::answer_backtest_query`.
//! - `InProcessBacktestStepHandlerFactory` performs a single V8 initialization directly on
//!   the engine thread (`build_on_engine_thread_with_stop_flag`), eliminating double V8 startup.
//! - `InProcessBacktestStepHandler` composes `BacktestStrategyCore`, `StrategyRuntime` with
//!   `guard.rs` (64 MiB OOM soft interrupt + generational watchdog + external `stop_flag`),
//!   and a single-threaded Tokio runtime dropped on the same engine thread to obey V8
//!   `Isolate` thread affinity.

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
    identifiers::StrategyId,
    instruments::{Instrument, InstrumentAny},
};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::watch;
use velo_command::{
    strategy::{
        SIMULATED_PENDING_TRADES, StrategyExecutionEvent, StrategyMarketCallbacks,
        StrategyParamSpec, StrategyParamType, StrategyQuery, StrategyQueryResult, StrategyState,
        StrategyStatus, StrategyTrade, StrategyTradeResult,
    },
    strategy_wire::{Session, build_bar_type_table},
};
use velo_engine_core::{
    backtest_host::SharedReplaySmartOrders,
    backtest_strategy_core::{
        BacktestCallbackOutcome, BacktestStrategyCore, answer_backtest_query_with_smart_orders,
        bounded_message,
    },
    bridge::{
        BacktestCommandRejection, BacktestStepHandler, BacktestStepHandlerFactory,
        BacktestStepInput, BacktestStepOutput, BridgeSubscriptions, BufferedStrategyCommand,
    },
    strategy_staging::StagedStrategy,
};
use velo_ts_runtime::{
    MarketEvent, RuntimeGuardConfig, SharedChannel, StrategyHostChannel, StrategyRuntime,
    read_source,
};

// The completion source owns the original session ID. Request numbering
// starts at one again for every new strategy instance.
#[derive(Default)]
struct SessionTrades {
    session_id: u64,
    trades: RefCell<Vec<(u32, Option<u32>, StrategyTrade)>>,
}
type QueuedTradeList = Rc<SessionTrades>;

type SharedStrategySmartOrders = Rc<RefCell<Option<(SharedReplaySmartOrders, u64, u64)>>>;

struct InProcessChannel {
    cache_rc: Rc<RefCell<Cache>>,
    strategy_id: StrategyId,
    instrument: InstrumentAny,
    smart_orders: SharedStrategySmartOrders,
    emitted_trades: QueuedTradeList,
    next_id: u32,
    pending_trade_limit: usize,
}

impl InProcessChannel {
    fn new(
        cache_rc: Rc<RefCell<Cache>>,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        smart_orders: SharedStrategySmartOrders,
        emitted_trades: QueuedTradeList,
        pending_trade_limit: usize,
    ) -> Self {
        Self {
            cache_rc,
            strategy_id,
            instrument,
            smart_orders,
            emitted_trades,
            next_id: 1,
            pending_trade_limit,
        }
    }

    fn allocate_id(&mut self) -> io::Result<u32> {
        let id = self.next_id;
        self.next_id = id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("Strategy request ID exhausted"))?;
        Ok(id)
    }
}

impl StrategyHostChannel for InProcessChannel {
    fn pending_trade_limit(&self) -> usize {
        self.pending_trade_limit
    }

    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
        let cache = self.cache_rc.borrow();
        let smart_orders_slot = self.smart_orders.borrow();
        let so_ctx = smart_orders_slot
            .as_ref()
            .map(|(so, owner_epoch, run_epoch)| (so, self.strategy_id, *owner_epoch, *run_epoch));
        let result = match answer_backtest_query_with_smart_orders(
            &self.instrument,
            query,
            Some(&cache),
            so_ctx,
        ) {
            Ok(data) => StrategyQueryResult::Ok { data },
            Err(error) => StrategyQueryResult::Error { error },
        };
        Ok(result)
    }

    fn trade(&mut self, trade: StrategyTrade, after: Option<u32>) -> io::Result<u32> {
        trade
            .check_target(self.instrument.id())
            .map_err(|e| io::Error::other(e.message))?;
        let id = self.allocate_id()?;
        self.emitted_trades
            .trades
            .borrow_mut()
            .push((id, after, trade));
        Ok(id)
    }
}

/// Coerces raw CLI `--param KEY=VALUE` strings against a strategy's declared parameter schema.
pub fn coerce_cli_params(
    schema: &BTreeMap<String, StrategyParamSpec>,
    raw_params: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Value>, String> {
    let mut coerced = BTreeMap::new();
    for (key, raw) in raw_params {
        let spec = schema
            .get(key)
            .ok_or_else(|| format!("Unknown strategy parameter '{key}'"))?;
        let value = match spec.param_type {
            StrategyParamType::Number => {
                if raw.trim() != raw || raw.is_empty() {
                    return Err(format!(
                        "Parameter '{key}' must be a finite number, got {raw:?}"
                    ));
                }
                let parsed = raw
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .ok_or_else(|| {
                        format!("Parameter '{key}' must be a finite number, got {raw:?}")
                    })?;
                let normalized = if parsed == 0.0 { 0.0 } else { parsed };
                let num = serde_json::Number::from_f64(normalized).ok_or_else(|| {
                    format!("Parameter '{key}' must be a finite number, got {raw:?}")
                })?;
                Value::Number(num)
            }
            StrategyParamType::Integer => {
                if raw.trim() != raw || raw.is_empty() {
                    return Err(format!("Parameter '{key}' must be an integer, got {raw:?}"));
                }
                let parsed = raw
                    .parse::<i64>()
                    .map_err(|_| format!("Parameter '{key}' must be an integer, got {raw:?}"))?;
                Value::Number(parsed.into())
            }
            StrategyParamType::Decimal => {
                if raw.trim() != raw || raw.is_empty() || raw.starts_with('+') {
                    return Err(format!(
                        "Parameter '{key}' must be a valid decimal string, got {raw:?}"
                    ));
                }
                Decimal::from_str_exact(raw).map_err(|err| {
                    format!("Parameter '{key}' must be a valid decimal string, got {raw:?}: {err}")
                })?;
                Value::String(raw.clone())
            }
            StrategyParamType::Boolean => match raw.as_str() {
                "true" => Value::Bool(true),
                "false" => Value::Bool(false),
                _ => {
                    return Err(format!(
                        "Parameter '{key}' must be 'true' or 'false', got {raw:?}"
                    ));
                }
            },
            StrategyParamType::String => Value::String(raw.clone()),
        };
        coerced.insert(key.clone(), value);
    }
    Ok(coerced)
}

/// `Send` single-init factory moved onto `BacktestEngine`'s dedicated OS thread to construct
/// [`InProcessBacktestStepHandler`] and its [`BridgeSubscriptions`] with a single V8 startup.
pub struct InProcessBacktestStepHandlerFactory {
    staged: StagedStrategy,
    strategy_id: StrategyId,
    instrument: InstrumentAny,
    bar_type: Option<BarType>,
    indicator_bars: BTreeMap<String, BarType>,
    initial_raw_params: BTreeMap<String, String>,
    catalog_bars: BTreeMap<String, BarType>,
    pending_trade_limit: usize,
    guard_config: RuntimeGuardConfig,
    deferred_start_ns: Option<u64>,
    status_tx: watch::Sender<StrategyStatus>,
}

impl InProcessBacktestStepHandlerFactory {
    pub fn new(
        staged: StagedStrategy,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        guard_config: RuntimeGuardConfig,
        status_tx: watch::Sender<StrategyStatus>,
    ) -> Self {
        Self {
            staged,
            strategy_id,
            instrument,
            bar_type,
            indicator_bars,
            initial_raw_params: BTreeMap::new(),
            catalog_bars: BTreeMap::new(),
            pending_trade_limit: SIMULATED_PENDING_TRADES,
            deferred_start_ns: None,
            guard_config,
            status_tx,
        }
    }

    /// Attaches raw CLI `--param KEY=VALUE` overrides to be coerced and validated against the
    /// strategy's declared parameter schema before `on_start` and before stepping any frames.
    #[must_use]
    pub fn with_raw_params(mut self, raw_params: BTreeMap<String, String>) -> Self {
        self.initial_raw_params = raw_params;
        self
    }

    pub fn with_catalog_bars(mut self, bars: BTreeMap<String, BarType>) -> Self {
        self.catalog_bars = bars;
        self
    }

    pub fn with_catalog_start(mut self, from_ms: Option<u64>) -> Self {
        self.deferred_start_ns = from_ms.map(|ms| ms * 1_000_000);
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

        let tokio_rt = tokio::runtime::Builder::new_current_thread().build()?;
        let mut session = Session::all(self.instrument.id());
        let emitted_trades = Rc::new(SessionTrades {
            session_id: session.session_id,
            ..Default::default()
        });
        let smart_orders: SharedStrategySmartOrders = Rc::new(RefCell::new(None));
        let channel_impl = Rc::new(RefCell::new(InProcessChannel::new(
            Rc::clone(&cache_rc),
            self.strategy_id,
            self.instrument.clone(),
            Rc::clone(&smart_orders),
            Rc::clone(&emitted_trades),
            self.pending_trade_limit,
        )));
        let shared_channel: SharedChannel = channel_impl;

        let source_path = self.staged.source.path().to_path_buf();
        let indicators_dir = self
            .staged
            .indicators
            .as_ref()
            .map(|dir| dir.path().to_path_buf());

        let init_res = tokio_rt.block_on(async {
            let source = read_source(&source_path)?;
            StrategyRuntime::new_with_guard(
                &source_path,
                &source,
                Some(shared_channel),
                indicators_dir,
                Some(self.guard_config),
            )
            .await
        });

        let (runtime, callbacks, indicators) = match init_res {
            Ok(tuple) => tuple,
            Err(message) => {
                Self::record_fault(&self.status_tx, &message);
                return Err(io::Error::other(message));
            }
        };

        let declared_schema = runtime.param_schema().clone();
        let default_params = runtime.params().clone();
        let param_version = runtime.param_version();
        let commands = runtime.commands().to_vec();
        self.status_tx.send_modify(|s| {
            s.param_version = param_version;
            s.params = default_params;
            s.param_schema = declared_schema.clone();
            s.commands = commands;
        });

        let initial_params = match coerce_cli_params(&declared_schema, &self.initial_raw_params) {
            Ok(coerced) => coerced,
            Err(message) => {
                Self::record_fault(&self.status_tx, &message);
                return Err(io::Error::other(message));
            }
        };

        for period in &indicators.timeframes {
            if let Some(bt) = self.catalog_bars.get(period) {
                self.indicator_bars.insert(period.clone(), *bt);
            } else if !self.indicator_bars.contains_key(period) {
                return Err(io::Error::other(format!(
                    "missing required bar input {period}"
                )));
            }
        }
        if (callbacks.bar || indicators.inputs.bar) && self.bar_type.is_none() {
            if self.catalog_bars.len() != 1 {
                return Err(io::Error::other(
                    "on_bar requires one unambiguous catalog bar interval",
                ));
            }
            self.bar_type = self.catalog_bars.values().next().copied();
        }
        let execution_callbacks = runtime.execution_callbacks;
        let subscribed = StrategyMarketCallbacks {
            quote: callbacks.quote || indicators.inputs.quote,
            trade: callbacks.trade || indicators.inputs.trade,
            book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
            bar: callbacks.bar || indicators.inputs.bar || !indicators.timeframes.is_empty(),
        };
        let instrument_id = self.instrument.id();
        let bar_types = build_bar_type_table(self.bar_type, &self.indicator_bars);

        let mut handler = InProcessBacktestStepHandler {
            deferred_start_ns: self.deferred_start_ns,
            _staged: self.staged,
            runtime,
            emitted_trades,
            smart_orders,
            tokio_rt,
            core: BacktestStrategyCore::new(self.strategy_id, self.instrument),
            callbacks: subscribed,
            execution_callbacks,
            status_tx: self.status_tx,
            finished: false,
        };

        session.subscriptions[0] = StrategyMarketCallbacks {
            bar: self.bar_type.is_some() || !self.indicator_bars.is_empty(),
            ..subscribed
        };
        match handler.run_start(session, self.bar_type, self.indicator_bars, initial_params) {
            Ok((start_logs, start_cmds)) => {
                let resolved_params = handler.runtime.params().clone();
                let resolved_version = handler.runtime.param_version();
                let resolved_schema = handler.runtime.param_schema().clone();
                let resolved_commands = handler.runtime.commands().to_vec();
                handler.core.set_startup_commands(start_cmds);
                handler
                    .core
                    .publish_status(&handler.status_tx, start_logs, |s| {
                        s.state = StrategyState::Running;
                        s.param_version = resolved_version;
                        s.params = resolved_params;
                        s.param_schema = resolved_schema;
                        s.commands = resolved_commands;
                    });
            }
            Err(err) => {
                let message = err.to_string();
                handler.finished = true;
                handler
                    .core
                    .publish_status(&handler.status_tx, Vec::new(), |s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&message));
                    });
                return Err(err);
            }
        }

        let subscriptions = BridgeSubscriptions {
            instrument_id,
            quotes: subscribed.quote || execution_callbacks,
            trades: subscribed.trade,
            book_deltas: true, // Always subscribe L2 deltas so Two-Phase Frame Boundary flushes strictly on frame k+1
            bar_types,
        };
        Ok((Box::new(handler), subscriptions))
    }
}

impl BacktestStepHandlerFactory for InProcessBacktestStepHandlerFactory {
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

/// In-process V8 [`BacktestStepHandler`] living strictly on `BacktestEngine`'s OS thread.
pub struct InProcessBacktestStepHandler {
    deferred_start_ns: Option<u64>,
    _staged: StagedStrategy,
    // Drop order: `runtime` drops on `BacktestEngine`'s OS thread BEFORE `tokio_rt` and `_staged`.
    runtime: StrategyRuntime,
    emitted_trades: QueuedTradeList,
    smart_orders: SharedStrategySmartOrders,
    tokio_rt: tokio::runtime::Runtime,
    core: BacktestStrategyCore,
    callbacks: StrategyMarketCallbacks,
    execution_callbacks: bool,
    status_tx: watch::Sender<StrategyStatus>,
    finished: bool,
}

impl InProcessBacktestStepHandler {
    fn drain_emitted_trades(&self) -> Vec<(u32, Option<u32>, StrategyTrade)> {
        std::mem::take(&mut *self.emitted_trades.trades.borrow_mut())
    }

    fn complete_trade_sync(
        runtime: &mut StrategyRuntime,
        tokio_rt: &tokio::runtime::Runtime,
        emitted_trades: &QueuedTradeList,
        id: u32,
        result: StrategyTradeResult,
    ) -> io::Result<BacktestCallbackOutcome> {
        let logs = tokio_rt
            .block_on(runtime.complete_trade(emitted_trades.session_id, id, &result))
            .map_err(io::Error::other)?;
        let queued_trades = std::mem::take(&mut *emitted_trades.trades.borrow_mut());
        Ok(BacktestCallbackOutcome {
            logs,
            queued_trades,
        })
    }

    fn run_start(
        &mut self,
        session: Session,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        initial_params: BTreeMap<String, Value>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let logs = self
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
        self.collect_startup(logs)
    }

    fn collect_startup(
        &mut self,
        mut logs: Vec<String>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let queued = self.drain_emitted_trades();
        self.core.extend_queued_trades(queued);
        let runtime = &mut self.runtime;
        let tokio_rt = &self.tokio_rt;
        let emitted = &self.emitted_trades;
        let (drain_logs, commands) = self.core.drain_queued_trades(
            None,
            self.deferred_start_ns.unwrap_or_default(),
            &mut |id, result| Self::complete_trade_sync(runtime, tokio_rt, emitted, id, result),
        )?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }

    fn run_market_sync(
        &mut self,
        event: MarketEvent<'_>,
        cache: &Cache,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let mut logs = self
            .tokio_rt
            .block_on(self.runtime.invoke_market(event))
            .map_err(io::Error::other)?;
        let queued = self.drain_emitted_trades();
        self.core.extend_queued_trades(queued);
        let runtime = &mut self.runtime;
        let tokio_rt = &self.tokio_rt;
        let emitted = &self.emitted_trades;
        let (drain_logs, commands) =
            self.core
                .drain_queued_trades(Some(cache), ts_event_ns, &mut |id, result| {
                    Self::complete_trade_sync(runtime, tokio_rt, emitted, id, result)
                })?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }

    fn run_execution_sync(
        &mut self,
        event: &StrategyExecutionEvent,
        cache: Option<&Cache>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let mut logs = self
            .tokio_rt
            .block_on(self.runtime.invoke_execution(event))
            .map_err(io::Error::other)?;
        let queued = self.drain_emitted_trades();
        self.core.extend_queued_trades(queued);
        let runtime = &mut self.runtime;
        let tokio_rt = &self.tokio_rt;
        let emitted = &self.emitted_trades;
        let (drain_logs, commands) =
            self.core
                .drain_queued_trades(cache, ts_event_ns, &mut |id, result| {
                    Self::complete_trade_sync(runtime, tokio_rt, emitted, id, result)
                })?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }

    fn fault_step(
        &mut self,
        all_commands: Vec<BufferedStrategyCommand>,
        err: io::Error,
    ) -> BacktestStepOutput {
        self.finished = true;
        let msg = err.to_string();
        self.status_tx.send_modify(|s| {
            s.state = StrategyState::Faulted;
            s.last_error = Some(bounded_message(&msg));
        });
        BacktestStepOutput {
            commands: all_commands,
            faulted: Some(msg),
        }
    }
}

impl BacktestStepHandler for InProcessBacktestStepHandler {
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
        Ok(())
    }

    fn open_trading_window(&mut self) -> io::Result<()> {
        if self.deferred_start_ns.is_some() {
            let logs = self
                .tokio_rt
                .block_on(self.runtime.invoke("on_start", None))
                .map_err(io::Error::other)?;
            let (logs, commands) = self.collect_startup(logs)?;
            self.core.set_startup_commands(commands);
            self.core.publish_status(&self.status_tx, logs, |_| {});
            self.deferred_start_ns = None;
        }
        Ok(())
    }

    fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }

    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        self.core.take_startup_commands()
    }

    fn attach_replay_smart_orders(
        &mut self,
        smart_orders: SharedReplaySmartOrders,
        owner_epoch: u64,
        run_epoch: u64,
    ) {
        *self.smart_orders.borrow_mut() = Some((smart_orders, owner_epoch, run_epoch));
    }

    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        cache: &Cache,
    ) -> BacktestStepOutput {
        if self.finished {
            return BacktestStepOutput::default();
        }
        self.core
            .observe_outcomes(&input.rejected_commands, &input.execution_events);
        self.core
            .observe_smart_order_outcomes(&input.smart_order_outcomes);

        let mut all_commands = self.core.take_startup_commands();

        // 0. Settle any in-flight historical trades from REAL risk + simulated matching outcomes
        //    BEFORE delivering new market events or unblocking `after`-dependent trades.
        let settle_res = {
            let runtime = &mut self.runtime;
            let tokio_rt = &self.tokio_rt;
            let emitted = &self.emitted_trades;
            self.core.settle_completed_in_flight(
                Some(cache),
                input.ts_event_ns,
                &mut |id, result| Self::complete_trade_sync(runtime, tokio_rt, emitted, id, result),
            )
        };
        match settle_res {
            Ok((logs, cmds)) => {
                self.core.publish_status(&self.status_tx, logs, |_| {});
                all_commands.extend(cmds);
            }
            Err(e) => return self.fault_step(all_commands, e),
        }

        // 1. Deliver execution events (fills / position changes from Phase A) FIRST
        if self.execution_callbacks {
            for ev in &input.execution_events {
                match self.run_execution_sync(ev, Some(cache), input.ts_event_ns) {
                    Ok((logs, cmds)) => {
                        self.core.publish_status(&self.status_tx, logs, |_| {});
                        all_commands.extend(cmds);
                    }
                    Err(e) => return self.fault_step(all_commands, e),
                }
            }
        }

        // 2. Deliver L2 BookDeltas if subscribed
        if self.callbacks.book_deltas
            && let Some(deltas) = input.book_deltas.as_deref()
        {
            match self.run_market_sync(MarketEvent::BookDeltas(deltas), cache, input.ts_event_ns) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.book_updates_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 3. Deliver QuoteTick if subscribed
        if self.callbacks.quote
            && let Some(quote) = input.quote.as_ref()
        {
            match self.run_market_sync(MarketEvent::Quote(quote), cache, input.ts_event_ns) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.quotes_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 4. Deliver TradeTick if subscribed
        if self.callbacks.trade
            && let Some(trade) = input.trade.as_ref()
        {
            match self.run_market_sync(MarketEvent::Trade(trade), cache, input.ts_event_ns) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.trades_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 5. Deliver Bar if subscribed
        if self.callbacks.bar
            && let Some(bar) = input.bar.as_ref()
        {
            match self.run_market_sync(MarketEvent::Bar(bar), cache, input.ts_event_ns) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.bars_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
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
        if self.deferred_start_ns.is_some() {
            self.finished = true;
            self.status_tx
                .send_modify(|s| s.state = StrategyState::Stopped);
            return;
        }
        // Never invoke JS (`on_stop` or trade receipts) after OOM, timeout, cancellation, or fault.
        if self.finished || self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
            return;
        }
        self.finished = true;
        self.core.clear_startup_commands();
        self.core
            .observe_outcomes(&trailing_rejections, &trailing_exec_events);

        let settle_res = {
            let runtime = &mut self.runtime;
            let tokio_rt = &self.tokio_rt;
            let emitted = &self.emitted_trades;
            self.core
                .settle_completed_in_flight(None, 0, &mut |id, result| {
                    Self::complete_trade_sync(runtime, tokio_rt, emitted, id, result)
                })
        };
        match settle_res {
            Ok((logs, _)) => {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
            Err(err) => {
                let msg = self
                    .runtime
                    .guard_fault()
                    .map_or_else(|| err.to_string(), |f| f.message().to_owned());
                self.status_tx.send_modify(|s| {
                    s.state = StrategyState::Faulted;
                    s.last_error = Some(bounded_message(&msg));
                });
                return;
            }
        }
        if self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
            let msg = self
                .runtime
                .guard_fault()
                .map_or("Strategy faulted during finish", |f| f.message());
            self.status_tx.send_modify(|s| {
                s.state = StrategyState::Faulted;
                s.last_error = Some(bounded_message(msg));
            });
            return;
        }

        let fail_res = {
            let runtime = &mut self.runtime;
            let tokio_rt = &self.tokio_rt;
            let emitted = &self.emitted_trades;
            self.core.fail_unsettled_on_finish(&mut |id, result| {
                Self::complete_trade_sync(runtime, tokio_rt, emitted, id, result)
            })
        };
        match fail_res {
            Ok(logs) => {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
            Err(err) => {
                let msg = self
                    .runtime
                    .guard_fault()
                    .map_or_else(|| err.to_string(), |f| f.message().to_owned());
                self.status_tx.send_modify(|s| {
                    s.state = StrategyState::Faulted;
                    s.last_error = Some(bounded_message(&msg));
                });
                return;
            }
        }
        if self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
            let msg = self
                .runtime
                .guard_fault()
                .map_or("Strategy faulted during finish", |f| f.message());
            self.status_tx.send_modify(|s| {
                s.state = StrategyState::Faulted;
                s.last_error = Some(bounded_message(msg));
            });
            return;
        }

        if self.execution_callbacks {
            for ev in &trailing_exec_events {
                match self.run_execution_sync(ev, None, 0) {
                    Ok((logs, _)) => {
                        self.core.publish_status(&self.status_tx, logs, |_| {});
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded_message(&msg));
                        });
                        return;
                    }
                }
            }
        }

        // Run `on_stop` cleanly when the isolate is healthy.
        match self.tokio_rt.block_on(self.runtime.invoke("on_stop", None)) {
            Ok(stop_logs) => {
                self.core.publish_status(&self.status_tx, stop_logs, |_| {});
                if self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
                    let msg = self
                        .runtime
                        .guard_fault()
                        .map_or("Strategy faulted during on_stop", |f| f.message());
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(msg));
                    });
                    return;
                }

                // Drain and settle any cancellations/trades emitted by `on_stop` (or trailing
                // execution hooks) via the historical finish settlement path without submitting
                // new venue orders past the final frame.
                let stop_queued = self.drain_emitted_trades();
                self.core.extend_queued_trades(stop_queued);
                let stop_settle_res = {
                    let runtime = &mut self.runtime;
                    let tokio_rt = &self.tokio_rt;
                    let emitted = &self.emitted_trades;
                    self.core.fail_unsettled_on_finish(&mut |id, result| {
                        Self::complete_trade_sync(runtime, tokio_rt, emitted, id, result)
                    })
                };
                match stop_settle_res {
                    Ok(logs) => {
                        self.core.publish_status(&self.status_tx, logs, |_| {});
                    }
                    Err(err) => {
                        let msg = self
                            .runtime
                            .guard_fault()
                            .map_or_else(|| err.to_string(), |f| f.message().to_owned());
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded_message(&msg));
                        });
                        return;
                    }
                }
                if self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
                    let msg = self
                        .runtime
                        .guard_fault()
                        .map_or("Strategy faulted during on_stop settlement", |f| {
                            f.message()
                        });
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(msg));
                    });
                    return;
                }

                self.status_tx.send_modify(|s| {
                    if matches!(
                        s.state,
                        StrategyState::Starting | StrategyState::Running | StrategyState::Paused
                    ) {
                        s.state = StrategyState::Stopped;
                    }
                });
            }
            Err(err) => {
                let msg = self
                    .runtime
                    .guard_fault()
                    .map_or(err, |f| f.message().to_owned());
                self.status_tx.send_modify(|s| {
                    s.state = StrategyState::Faulted;
                    s.last_error = Some(bounded_message(&msg));
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use velo_replay::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder};

    #[test]
    fn in_process_old_completion_cannot_settle_reused_trade_id() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let instrument = HyperliquidL2ParquetDecoder::default_btc_perp()
            .unwrap()
            .instrument()
            .clone();
        let start = |session_id| {
            let mut session = Session::all(instrument.id());
            session.session_id = session_id;
            let queue = Rc::new(SessionTrades {
                session_id,
                ..Default::default()
            });
            let channel: SharedChannel = Rc::new(RefCell::new(InProcessChannel::new(
                Rc::default(),
                StrategyId::from("VELO-RESTART-101"),
                instrument.clone(),
                Rc::default(),
                queue.clone(),
                8,
            )));
            let (mut runtime, _, _) = rt
                .block_on(StrategyRuntime::new(
                    std::path::Path::new("session.ts"),
                    r#"export default {on_start(ctx) {
                    ctx.trade.market({side:"BUY",amount:"1"}).then(data=>ctx.log("receipt:"+data));
                }}"#,
                    Some(channel),
                    None,
                ))
                .unwrap();
            rt.block_on(runtime.start_session(
                session,
                None,
                BTreeMap::new(),
                vec![],
                BTreeMap::new(),
            ))
            .unwrap();
            let pending = queue.trades.take();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].0, 1);
            (runtime, queue)
        };
        let (previous, old) = start(1);
        drop(previous);
        let (mut current, new) = start(2);
        let settle = |runtime: &mut StrategyRuntime, queue: &QueuedTradeList, n: i32| {
            InProcessBacktestStepHandler::complete_trade_sync(
                runtime,
                &rt,
                queue,
                1,
                StrategyTradeResult::Ok {
                    data: n.into(),
                    dependency_succeeded: true,
                },
            )
        };
        assert!(settle(&mut current, &old, 42).is_err());
        assert_eq!(settle(&mut current, &new, 43).unwrap().logs, ["receipt:43"]);
    }
}
