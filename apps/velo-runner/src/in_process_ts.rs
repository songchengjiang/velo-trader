//! In-process V8 backtest strategy handler for headless `velo-runner run`.
//!
//! Runs zero-IPC, zero-serialization V8 strategy callbacks directly on `BacktestEngine`'s
//! dedicated OS thread:
//! - `InProcessChannel` implements `StrategyHostChannel` by directly borrowing
//!   `Rc<RefCell<Cache>>` (**zero `unsafe`**) and buffering Fire-and-Forget
//!   [`WireTradeAction`]s emitted via `op_strategy_trade_bin`.
//! - `InProcessBacktestStepHandlerFactory` performs a single V8 initialization directly on
//!   the engine thread (`build_on_engine_thread_with_stop_flag`), supporting both single-
//!   and multi-instrument role bindings (`--bind ROLE=SYM,...`).
//! - `InProcessBacktestStepHandler` composes `BacktestStrategyCore`, `StrategyRuntime` with
//!   `guard.rs` (64 MiB OOM soft interrupt + generational watchdog + external `stop_flag`),
//!   and a single-threaded Tokio runtime dropped on the same engine thread.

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
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::watch;
use velo_command::{
    strategy::{
        StrategyExecutionEvent, StrategyMarketCallbacks, StrategyParamSpec, StrategyParamType,
        StrategyQuery, StrategyQueryResult, StrategyState, StrategyStatus,
    },
    strategy_wire::{Session, WireTradeAction, build_bar_type_table},
};
use velo_engine_core::{
    backtest_strategy_core::{
        BacktestStrategyCore, answer_backtest_query_multi, bounded_message,
        rejections_to_order_denied,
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

type EmittedTrades = Rc<RefCell<Vec<WireTradeAction>>>;

struct InProcessChannel {
    cache_rc: Rc<RefCell<Cache>>,
    instruments: Vec<InstrumentAny>,
    emitted_trades: EmittedTrades,
}

impl InProcessChannel {
    fn new(
        cache_rc: Rc<RefCell<Cache>>,
        instruments: Vec<InstrumentAny>,
        emitted_trades: EmittedTrades,
    ) -> Self {
        Self {
            cache_rc,
            instruments,
            emitted_trades,
        }
    }
}

impl StrategyHostChannel for InProcessChannel {
    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
        let cache = self.cache_rc.borrow();
        let result = match answer_backtest_query_multi(&self.instruments, query, Some(&cache)) {
            Ok(data) => StrategyQueryResult::Ok { data },
            Err(error) => StrategyQueryResult::Error { error },
        };
        Ok(result)
    }

    fn push_trade(&mut self, action: WireTradeAction) -> io::Result<()> {
        if let Some(target) = action.trade.target()
            && !self.instruments.iter().any(|inst| inst.id() == target)
        {
            return Err(io::Error::other("unauthorized instrument"));
        }
        self.emitted_trades.borrow_mut().push(action);
        Ok(())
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
    instruments: Vec<InstrumentAny>,
    roles: Vec<(String, InstrumentId)>,
    bar_type: Option<BarType>,
    indicator_bars: BTreeMap<String, BarType>,
    initial_raw_params: BTreeMap<String, String>,
    catalog_bars: BTreeMap<String, BarType>,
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
            instruments: vec![instrument],
            roles: Vec::new(),
            bar_type,
            indicator_bars,
            initial_raw_params: BTreeMap::new(),
            catalog_bars: BTreeMap::new(),
            deferred_start_ns: None,
            guard_config,
            status_tx,
        }
    }

    pub fn new_multi(
        staged: StagedStrategy,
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
            staged,
            strategy_id,
            instruments,
            roles,
            bar_type,
            indicator_bars,
            initial_raw_params: BTreeMap::new(),
            catalog_bars: BTreeMap::new(),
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
        if self.instruments.is_empty() {
            return Err(io::Error::other(
                "strategy must bind at least one instrument",
            ));
        }

        let tokio_rt = tokio::runtime::Builder::new_current_thread().build()?;
        let emitted_trades: EmittedTrades = Rc::new(RefCell::new(Vec::new()));
        let channel_impl = Rc::new(RefCell::new(InProcessChannel::new(
            Rc::clone(&cache_rc),
            self.instruments.clone(),
            Rc::clone(&emitted_trades),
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
        self.status_tx.send_modify(|s| {
            s.param_version = param_version;
            s.params = default_params;
            s.param_schema = declared_schema.clone();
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
        let session = if self.roles.is_empty() && self.instruments.len() == 1 {
            Session::single(primary_id, session_sub)
        } else {
            let subs = vec![session_sub; self.roles.len()];
            Session::multi(self.roles, subs)
        };
        let bar_types = build_bar_type_table(self.bar_type, &self.indicator_bars);

        let mut handler = InProcessBacktestStepHandler {
            deferred_start_ns: self.deferred_start_ns,
            _staged: self.staged,
            runtime,
            emitted_trades,
            tokio_rt,
            core: BacktestStrategyCore::new_multi(self.strategy_id, self.instruments),
            callbacks: subscribed,
            execution_callbacks,
            status_tx: self.status_tx,
            finished: false,
        };

        match handler.run_start(session, self.bar_type, self.indicator_bars, initial_params) {
            Ok((start_logs, start_cmds)) => {
                let resolved_params = handler.runtime.params().clone();
                let resolved_version = handler.runtime.param_version();
                let resolved_schema = handler.runtime.param_schema().clone();
                handler.core.set_startup_commands(start_cmds);
                handler
                    .core
                    .publish_status(&handler.status_tx, start_logs, |s| {
                        s.state = StrategyState::Running;
                        s.param_version = resolved_version;
                        s.params = resolved_params;
                        s.param_schema = resolved_schema;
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
            instrument_id: primary_id,
            extra_instruments,
            quotes: subscribed.quote || execution_callbacks,
            trades: subscribed.trade,
            book_deltas: true, // Always subscribe L2 deltas so Two-Phase Frame Boundary flushes strictly on frame k+1
            bar_types,
            mark_funding: subscribed.mark_funding,
            timer_ms: subscribed.timer_ms,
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
    emitted_trades: EmittedTrades,
    tokio_rt: tokio::runtime::Runtime,
    core: BacktestStrategyCore,
    callbacks: StrategyMarketCallbacks,
    execution_callbacks: bool,
    status_tx: watch::Sender<StrategyStatus>,
    finished: bool,
}

impl InProcessBacktestStepHandler {
    fn drain_emitted_trades(&self) -> Vec<WireTradeAction> {
        std::mem::take(&mut *self.emitted_trades.borrow_mut())
    }

    fn plan_emitted(
        &mut self,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        logs: &mut Vec<String>,
    ) -> io::Result<Vec<BufferedStrategyCommand>> {
        let actions = self.drain_emitted_trades();
        if actions.is_empty() {
            return Ok(Vec::new());
        }
        let (mut commands, denials) =
            self.core
                .plan_fire_and_forget_trades(actions, cache, ts_event_ns);
        if self.execution_callbacks && !denials.is_empty() {
            for denial in &denials {
                let denial_logs = self
                    .tokio_rt
                    .block_on(self.runtime.invoke_execution(denial))
                    .map_err(io::Error::other)?;
                logs.extend(denial_logs);
            }
            // Plan any follow-up commands emitted in response to synthetic denials (depth=1).
            let follow_up = self.drain_emitted_trades();
            if !follow_up.is_empty() {
                let (follow_cmds, _) =
                    self.core
                        .plan_fire_and_forget_trades(follow_up, cache, ts_event_ns);
                commands.extend(follow_cmds);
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
        let mut step_logs = Vec::new();
        let mut book_inc = 0_u64;
        let mut quote_inc = 0_u64;
        let mut trade_inc = 0_u64;
        let mut bar_inc = 0_u64;

        // 0. Refresh local L2 snapshot before callbacks so synchronous `ctx.book()` sees current depth.
        if let Some(snapshot) = input.book_snapshot {
            self.runtime.update_book_snapshot(snapshot);
        }

        // 1. Deliver execution events + synthetic OrderDenied from risk/submission rejections FIRST.
        if self.execution_callbacks {
            let denials = rejections_to_order_denied(
                self.core.strategy_id(),
                self.core.instrument().id(),
                &input.rejected_commands,
                input.ts_event_ns,
            );
            for ev in input.execution_events.iter().chain(denials.iter()) {
                match self
                    .tokio_rt
                    .block_on(self.runtime.invoke_execution(ev))
                    .map_err(io::Error::other)
                {
                    Ok(mut logs) => {
                        match self.plan_emitted(Some(cache), input.ts_event_ns, &mut logs) {
                            Ok(cmds) => all_commands.extend(cmds),
                            Err(e) => return self.fault_step(all_commands, e),
                        }
                        step_logs.extend(logs);
                    }
                    Err(e) => return self.fault_step(all_commands, e),
                }
            }
        }

        // 2. Deterministic backtest timer tick (if subscribed and due).
        if self.callbacks.timer_ms.is_some()
            && let Some(now_ms) = input.timer_now_ms
        {
            match self
                .tokio_rt
                .block_on(self.runtime.invoke_timer(now_ms))
                .map_err(io::Error::other)
            {
                Ok(mut logs) => {
                    match self.plan_emitted(Some(cache), input.ts_event_ns, &mut logs) {
                        Ok(cmds) => all_commands.extend(cmds),
                        Err(e) => return self.fault_step(all_commands, e),
                    }
                    step_logs.extend(logs);
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 3. Mark price / funding rate update (if subscribed).
        if self.callbacks.mark_funding
            && let Some(ev) = input.mark_funding.as_ref()
        {
            match self
                .tokio_rt
                .block_on(self.runtime.invoke_mark_funding(ev))
                .map_err(io::Error::other)
            {
                Ok(mut logs) => {
                    match self.plan_emitted(Some(cache), input.ts_event_ns, &mut logs) {
                        Ok(cmds) => all_commands.extend(cmds),
                        Err(e) => return self.fault_step(all_commands, e),
                    }
                    step_logs.extend(logs);
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 4. L2 BookDeltas
        if self.callbacks.book_deltas
            && let Some(deltas) = input.book_deltas.as_deref()
        {
            match self
                .tokio_rt
                .block_on(self.runtime.invoke_market(MarketEvent::BookDeltas(deltas)))
                .map_err(io::Error::other)
            {
                Ok(mut logs) => {
                    match self.plan_emitted(Some(cache), input.ts_event_ns, &mut logs) {
                        Ok(cmds) => all_commands.extend(cmds),
                        Err(e) => return self.fault_step(all_commands, e),
                    }
                    step_logs.extend(logs);
                    book_inc += 1;
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 5. QuoteTick
        if self.callbacks.quote
            && let Some(quote) = input.quote.as_ref()
        {
            match self
                .tokio_rt
                .block_on(self.runtime.invoke_market(MarketEvent::Quote(quote)))
                .map_err(io::Error::other)
            {
                Ok(mut logs) => {
                    match self.plan_emitted(Some(cache), input.ts_event_ns, &mut logs) {
                        Ok(cmds) => all_commands.extend(cmds),
                        Err(e) => return self.fault_step(all_commands, e),
                    }
                    step_logs.extend(logs);
                    quote_inc += 1;
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 6. TradeTick
        if self.callbacks.trade
            && let Some(trade) = input.trade.as_ref()
        {
            match self
                .tokio_rt
                .block_on(self.runtime.invoke_market(MarketEvent::Trade(trade)))
                .map_err(io::Error::other)
            {
                Ok(mut logs) => {
                    match self.plan_emitted(Some(cache), input.ts_event_ns, &mut logs) {
                        Ok(cmds) => all_commands.extend(cmds),
                        Err(e) => return self.fault_step(all_commands, e),
                    }
                    step_logs.extend(logs);
                    trade_inc += 1;
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
        }

        // 7. Bar
        if self.callbacks.bar
            && let Some(bar) = input.bar.as_ref()
        {
            match self
                .tokio_rt
                .block_on(self.runtime.invoke_market(MarketEvent::Bar(bar)))
                .map_err(io::Error::other)
            {
                Ok(mut logs) => {
                    match self.plan_emitted(Some(cache), input.ts_event_ns, &mut logs) {
                        Ok(cmds) => all_commands.extend(cmds),
                        Err(e) => return self.fault_step(all_commands, e),
                    }
                    step_logs.extend(logs);
                    bar_inc += 1;
                }
                Err(e) => return self.fault_step(all_commands, e),
            }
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
        if self.deferred_start_ns.is_some() {
            self.finished = true;
            self.status_tx
                .send_modify(|s| s.state = StrategyState::Stopped);
            return;
        }
        // Never invoke JS after OOM, timeout, cancellation, or fault.
        if self.finished || self.runtime.is_oom() || self.runtime.guard_fault().is_some() {
            return;
        }
        self.finished = true;
        self.core.clear_startup_commands();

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
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded_message(&err));
                        });
                        return;
                    }
                }
            }
        }

        match self.tokio_rt.block_on(self.runtime.invoke("on_stop", None)) {
            Ok(stop_logs) => {
                let _ = self.drain_emitted_trades();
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
