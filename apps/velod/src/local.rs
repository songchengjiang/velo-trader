use std::{future::Future, io, sync::Arc, time::Duration};

use engine_dylib::hyperliquid::{OrderGate, OrderGuard, TestnetMarketCatalog, request_quote_for};
use nautilus_model::{
    enums::{OrderSide, OrderStatus},
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::{
    sync::{Semaphore, watch},
    time::timeout,
};
use velo_command::{
    dsl::{Action, ActionKind, CompiledCommand, RequiredCapability, Unit},
    ipc::{FrameError, LocalConnection, LocalListener, read_frame, write_frame},
    protocol::{
        AttachedProtectionState, CommandError, CommandResult, Environment, ExchangeResult,
        InstrumentInfo, InstrumentPage, LimitResult, MarketEstimate, MarketProduct, PendingOrders,
        RecoveryStatus, Reply, Request, ScaleOrderOutcome,
    },
    strategy::{StrategyQuery, StrategyTrade},
};

#[cfg(test)]
use crate::market_data::MarketData;
use crate::{
    execution::{AccountQuery, close},
    live::{LiveExecution, order_denial},
    market_data::{MarketFeed, MarketQuotes, StrategyFeeds},
    replay::{ReplayBinding, ReplayJobs, execution::SimVenue},
    reporting::{Report, Reports},
    strategy::StrategyManager,
};

const MAX_CONNECTIONS: usize = 32;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const INSTRUMENTS_PER_PAGE: u32 = 50;

#[derive(Clone)]
pub(crate) struct StrategyQueries {
    environment: Environment,
    quotes: MarketQuotes,
    execution: Option<Arc<LiveExecution>>,
    markets: Option<Arc<TestnetMarketCatalog>>,
    replay: Option<ReplayBinding>,
}

struct ReplayDispatch<'a> {
    instrument: &'a InstrumentAny,
    execution: Option<&'a SimVenue>,
    owner: Option<StrategyId>,
}

impl StrategyQueries {
    #[cfg(test)]
    pub(crate) fn new(
        environment: Environment,
        market_data: Option<MarketData>,
        execution: Option<Arc<LiveExecution>>,
        markets: Option<Arc<TestnetMarketCatalog>>,
    ) -> Self {
        Self {
            environment,
            quotes: MarketQuotes::new(market_data),
            execution,
            markets,
            replay: None,
        }
    }

    pub(crate) fn market_feeds(&self) -> Arc<StrategyFeeds> {
        self.quotes.feeds()
    }

    pub(crate) fn is_replay(&self) -> bool {
        self.environment == Environment::Replay
    }

    pub(crate) fn pending_trade_limit(&self) -> usize {
        use velo_command::strategy::{LIVE_PENDING_TRADES, SIMULATED_PENDING_TRADES};
        match self.environment {
            Environment::Mainnet | Environment::Testnet => LIVE_PENDING_TRADES,
            Environment::Paper | Environment::Replay | Environment::Backtest => {
                SIMULATED_PENDING_TRADES
            }
        }
    }

    pub(crate) fn with_replay(mut self, binding: ReplayBinding) -> Self {
        self.quotes = binding.quotes.clone();
        self.replay = Some(binding);
        self
    }

    fn replay_scope(&self, owner: Option<StrategyId>) -> Option<ReplayDispatch<'_>> {
        self.replay.as_ref().map(|binding| ReplayDispatch {
            instrument: &binding.instrument,
            execution: Some(&binding.execution),
            owner,
        })
    }

    pub(crate) async fn execution_events(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
        instrument_id: InstrumentId,
    ) -> Option<tokio::sync::mpsc::Receiver<velo_command::strategy::StrategyExecutionEvent>> {
        if let Some(binding) = &self.replay {
            return Some(binding.execution.subscribe(strategy_id));
        }
        let live = self.execution.as_ref()?;
        Some(
            live.subscribe_strategy_execution(strategy_id, instrument_id)
                .await,
        )
    }

    pub(crate) fn order_gates(&self) -> Option<[OrderGate; 2]> {
        self.execution.as_ref().map(|live| live.order_gates())
    }

    pub(crate) fn trade_guard(
        &self,
        trade: &StrategyTrade,
        market: Option<&OrderGate>,
    ) -> Result<Option<OrderGuard>, CommandError> {
        let Some(live) = self
            .execution
            .as_ref()
            .filter(|_| self.environment != Environment::Paper)
        else {
            return Ok(None);
        };
        if trade.creates_order() {
            live.order_guard(market).map(Some)
        } else {
            live.cancel_guard().map(Some)
        }
    }

    #[cfg(test)]
    pub(crate) async fn trade(
        &self,
        bound: InstrumentId,
        run_id: &str,
        trade: StrategyTrade,
    ) -> Result<Value, CommandError> {
        self.trade_with_guard(bound, run_id, trade, None)
            .await
            .map(|(data, _)| data)
    }

    pub(crate) async fn trade_with_guard(
        &self,
        bound: InstrumentId,
        run_id: &str,
        trade: StrategyTrade,
        guard: Option<OrderGuard>,
    ) -> Result<(Value, bool), CommandError> {
        let paper = self.environment == Environment::Paper;
        let simulated = paper || self.is_replay();
        if !simulated && self.execution.is_none() {
            return Err(crate::command::unconfigured_account(
                self.environment,
                "trade",
            ));
        }
        let (kind, expression) = trade_expression(trade)?;
        let result = crate::command::compile_result(&expression)?;
        if result.command.action.kind() != kind
            || result.command.condition.is_some()
            || !result.command.dependencies.is_empty()
            || result.command.edge
            || result.command.instrument.is_some()
        {
            return Err(CommandError::new(
                "invalid_argument",
                "Invalid strategy trade intent",
            ));
        }

        let request = Request {
            expression: format!("strategy {run_id}: {expression}"),
            instrument: Some(bound.to_string()),
            workdir: None,
        };
        let result = dispatch_compiled(
            request,
            result,
            self.environment,
            &self.quotes,
            self.execution.as_deref().filter(|_| !simulated),
            self.markets.as_deref(),
            guard,
            self.replay_scope(Some(StrategyId::new(run_id))),
        )
        .await?;
        let dependency_succeeded = paper || result.exchange.as_ref().is_some_and(confirmed_trade);

        #[derive(serde::Serialize)]
        struct TradeResult {
            simulated: bool,
            exchange: Option<ExchangeResult>,
            limit: Option<LimitResult>,
            market_estimate: Option<MarketEstimate>,
        }

        let mut data = serde_json::to_value(TradeResult {
            simulated,
            exchange: result.exchange,
            limit: result.limit,
            market_estimate: result.market_estimate,
        })
        .map_err(|error| {
            CommandError::new("strategy_trade_serialization_failed", error.to_string())
        })?;
        normalize_strategy_data(&mut data, None);
        Ok((data, dependency_succeeded))
    }

    pub(crate) async fn execute(
        &self,
        bound: InstrumentId,
        query: StrategyQuery,
    ) -> Result<Value, CommandError> {
        let on_bound = |instrument: Option<String>| instrument.or_else(|| Some(bound.to_string()));
        let mut order_id = None;
        let (mut start_ms, mut end_ms) = (None, None);
        let mut page = None;
        let (target, instrument) = match query {
            StrategyQuery::Quote { instrument } => ("quote", on_bound(instrument)),
            StrategyQuery::Instrument { instrument } => ("instrument", on_bound(instrument)),
            StrategyQuery::Instruments { page: requested } => {
                page = requested;
                ("instruments", None)
            }
            StrategyQuery::Balance { instrument } => ("balance", instrument),
            StrategyQuery::Positions { instrument } => ("positions", instrument),
            StrategyQuery::Orders { instrument } => ("orders", instrument),
            StrategyQuery::Order { id, instrument } => {
                validate_order_id(&id)?;
                order_id = Some(id);
                ("order", instrument)
            }
            StrategyQuery::History { instrument } => ("history", instrument),
            StrategyQuery::Fills {
                instrument,
                from_ms,
                to_ms,
            } => {
                (start_ms, end_ms) = (from_ms, to_ms);
                ("fills", instrument)
            }
            StrategyQuery::Funding {
                instrument,
                from_ms,
                to_ms,
            } => {
                (start_ms, end_ms) = (from_ms, to_ms);
                ("funding", on_bound(instrument))
            }
            StrategyQuery::Leverage { instrument } => ("leverage", on_bound(instrument)),
            StrategyQuery::Twap { instrument } => ("twap", on_bound(instrument)),
            StrategyQuery::Status => ("status", None),
            StrategyQuery::Pending => ("pending", None),
            StrategyQuery::Risk => ("risk", None),
        };
        validate_query_range(start_ms, end_ms)?;

        let request = Request {
            expression: format!("query {target}"),
            instrument,
            workdir: None,
        };
        let result = CommandResult {
            command: CompiledCommand {
                action: Action::Query {
                    target: target.into(),
                    instrument: None,
                    order_id,
                    start_ms,
                    end_ms,
                    page,
                },
                instrument: None,
                condition: None,
                dependencies: Vec::new(),
                required_capabilities: vec![RequiredCapability::Read],
                edge: false,
                reduce_only: false,
            },
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: None,
        };
        let result = dispatch_compiled(
            request,
            result,
            self.environment,
            &self.quotes,
            self.execution.as_deref(),
            self.markets.as_deref(),
            None,
            self.replay_scope(None),
        )
        .await?;

        let serialization_error = |error: serde_json::Error| {
            CommandError::new("strategy_query_serialization_failed", error.to_string())
        };
        let mut data = if let Some(exchange) = result.exchange {
            serde_json::to_value(exchange)
                .map_err(serialization_error)?
                .as_object_mut()
                .and_then(|value| value.remove("data"))
                .ok_or_else(|| {
                    CommandError::new(
                        "strategy_query_serialization_failed",
                        "Query payload is missing",
                    )
                })?
        } else if let Some(quote) = result.quote {
            serde_json::to_value(quote).map_err(serialization_error)?
        } else {
            return Err(crate::command::unconfigured_account(
                self.environment,
                "query the account",
            ));
        };
        normalize_strategy_data(&mut data, None);
        Ok(data)
    }
}

fn confirmed_trade(exchange: &ExchangeResult) -> bool {
    fn accepted(status: OrderStatus) -> bool {
        !matches!(
            status,
            OrderStatus::Denied | OrderStatus::Rejected | OrderStatus::Voided
        )
    }

    match exchange {
        ExchangeResult::Order(order) => accepted(order.order_status),
        ExchangeResult::CancelBatch(batch) => {
            batch.rejected == 0 && batch.unknown == 0 && batch.not_sent == 0
        }
        ExchangeResult::Scale(scale) => scale.orders.iter().all(|leg| {
            matches!(&leg.outcome, ScaleOrderOutcome::Accepted(order) if accepted(order.order_status))
        }),
        ExchangeResult::Protection(legs) => legs.iter().all(|leg| {
            leg.error.is_none() && leg.order.as_ref().is_some_and(|order| accepted(order.order_status))
        }),
        ExchangeResult::ProtectedEntry(entry) => {
            entry.entry_error.is_none()
                && entry.entry.as_ref().is_some_and(|order| accepted(order.order_status))
                && entry.legs.iter().all(|leg| {
                    matches!(leg.state, AttachedProtectionState::WaitingForFill | AttachedProtectionState::Working | AttachedProtectionState::Finished)
                        && leg.error.is_none()
                })
        }
        ExchangeResult::CloseBatch(batch) => {
            batch.omitted == 0 && batch.items.iter().all(|item| !item.outcome.is_incomplete())
        }
        _ => true,
    }
}

fn trade_expression(trade: StrategyTrade) -> Result<(ActionKind, String), CommandError> {
    let side_text = |side| match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    };
    let (kind, mut expression, reduce_only) = match trade {
        StrategyTrade::Market {
            side,
            amount,
            slippage_bps,
            sl,
            tp,
            reduce_only,
        } => {
            let mut expression = format!("market {} {}", side_text(side), trade_number(&amount)?);
            let slippage = slippage_bps.map(|bps| format!("{bps}bps"));
            append_trade_options(
                &mut expression,
                &[
                    ("slippage", slippage.as_deref()),
                    ("sl", sl.as_deref()),
                    ("tp", tp.as_deref()),
                ],
            )?;
            (ActionKind::Market, expression, reduce_only)
        }
        StrategyTrade::Limit {
            side,
            amount,
            price,
            tif,
            sl,
            tp,
            reduce_only,
        } => {
            let mut expression = format!(
                "limit {} {} at {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&price)?
            );
            if let Some(tif) = tif {
                expression.push_str(" tif ");
                expression.push_str(tif.as_str());
            }
            append_trade_options(
                &mut expression,
                &[("sl", sl.as_deref()), ("tp", tp.as_deref())],
            )?;
            (ActionKind::Limit, expression, reduce_only)
        }
        StrategyTrade::Stop {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        } => {
            let mut expression = format!("stop {}", side_text(side));
            append_trade_options(
                &mut expression,
                &[
                    ("", amount.as_deref()),
                    ("at", Some(&trigger)),
                    ("limit", limit_price.as_deref()),
                ],
            )?;
            (ActionKind::Stop, expression, reduce_only)
        }
        StrategyTrade::Take {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        } => {
            let mut expression = format!(
                "take {} {} at {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&trigger)?
            );
            append_trade_options(&mut expression, &[("limit", limit_price.as_deref())])?;
            (ActionKind::Take, expression, reduce_only)
        }
        StrategyTrade::Scale {
            side,
            amount,
            slices,
            from,
            to,
            cubic,
            reduce_only,
        } => {
            let mut expression = format!(
                "scale {} {} into {slices} from {} to {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&from)?,
                trade_number(&to)?
            );
            append_trade_options(&mut expression, &[("cubic", cubic.as_deref())])?;
            (ActionKind::Scale, expression, reduce_only)
        }
        StrategyTrade::Twap {
            side,
            amount,
            minutes,
            randomize,
            reduce_only,
        } => {
            let mut expression = format!(
                "twap {} {} over {minutes}",
                side_text(side),
                trade_number(&amount)?
            );
            if randomize {
                expression.push_str(" randomize");
            }
            (ActionKind::Twap, expression, reduce_only)
        }
        StrategyTrade::Trailing {
            side,
            amount,
            distance,
            activation_price,
            reduce_only,
        } => {
            let mut expression = format!(
                "trailing {} {} by {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&distance)?
            );
            append_trade_options(
                &mut expression,
                &[("activate", activation_price.as_deref())],
            )?;
            (ActionKind::Trailing, expression, reduce_only)
        }
        StrategyTrade::Cancel { order_id } => {
            validate_order_id(&order_id)?;
            (ActionKind::Cancel, format!("cancel {order_id}"), false)
        }
        StrategyTrade::Amend {
            order_id,
            price,
            amount,
        } => {
            validate_order_id(&order_id)?;
            let mut expression = format!("amend {order_id}");
            append_trade_options(
                &mut expression,
                &[("at", price.as_deref()), ("size", amount.as_deref())],
            )?;
            (ActionKind::Amend, expression, false)
        }
        StrategyTrade::CancelAll {} => (ActionKind::Cancel, "cancel all".to_owned(), false),
        StrategyTrade::CancelTwap { twap_id } => {
            if twap_id.len() > 20
                || !twap_id.bytes().all(|byte| byte.is_ascii_digit())
                || !twap_id.parse::<u64>().is_ok_and(|id| id > 0)
            {
                return Err(CommandError::new(
                    "invalid_argument",
                    "Expected a positive TWAP ID",
                ));
            }
            (ActionKind::Cancel, format!("cancel twap {twap_id}"), false)
        }
        StrategyTrade::Close { amount } => {
            let mut expression = "close".to_owned();
            append_trade_options(&mut expression, &[("", amount.as_deref())])?;
            (ActionKind::Close, expression, false)
        }
        StrategyTrade::Protect { amount, sl, tp } => {
            let mut expression = "protect".to_owned();
            append_trade_options(
                &mut expression,
                &[
                    ("", amount.as_deref()),
                    ("sl", Some(&sl)),
                    ("tp", Some(&tp)),
                ],
            )?;
            (ActionKind::Protect, expression, false)
        }
    };
    if reduce_only {
        expression.push_str(" reduce");
    }
    Ok((kind, expression))
}

fn append_trade_options(
    expression: &mut String,
    options: &[(&str, Option<&str>)],
) -> Result<(), CommandError> {
    for &(name, value) in options {
        if let Some(value) = value {
            expression.push(' ');
            if !name.is_empty() {
                expression.push_str(name);
                expression.push(' ');
            }
            expression.push_str(trade_number(value)?);
        }
    }
    Ok(())
}

fn trade_number(value: &str) -> Result<&str, CommandError> {
    let decimal = value
        .strip_suffix(['$', '%'])
        .or_else(|| value.strip_suffix("bps"))
        .unwrap_or(value);
    if value.len() > 40
        || !decimal
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
        || Decimal::from_str_exact(decimal).is_err()
    {
        return Err(CommandError::new(
            "invalid_argument",
            "Expected a single decimal trade argument",
        ));
    }
    Ok(value)
}

fn validate_order_id(id: &str) -> Result<(), CommandError> {
    let numeric = id.bytes().all(|byte| byte.is_ascii_digit()) && id.parse::<u64>().is_ok();
    let hexadecimal = id
        .strip_prefix("0x")
        .is_some_and(|hex| hex.len() == 32 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()));
    if id.len() > 34 || (!numeric && !hexadecimal) {
        return Err(CommandError::new(
            "invalid_argument",
            "Expected a venue order ID or a 0x-prefixed 32-digit hexadecimal client order ID",
        ));
    }
    Ok(())
}

fn validate_query_range(start_ms: Option<u64>, end_ms: Option<u64>) -> Result<(), CommandError> {
    let message = match (start_ms, end_ms) {
        (Some(0), _) | (_, Some(0)) => "Expected a positive Unix timestamp in milliseconds",
        (None, Some(_)) => "Specify from_ms before to_ms",
        (Some(start), Some(end)) if start > end => {
            "The end timestamp must be at or after the start timestamp"
        }
        _ => return Ok(()),
    };
    Err(CommandError::new("invalid_argument", message))
}

fn normalize_strategy_data(value: &mut Value, field: Option<&str>) {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

    match value {
        Value::Array(items) => {
            for item in items {
                normalize_strategy_data(item, None);
            }
        }
        Value::Object(fields) => {
            for (field, value) in fields {
                normalize_strategy_data(value, Some(field));
            }
        }
        Value::Number(number)
            if matches!(
                field,
                Some(
                    "ts_event"
                        | "ts_init"
                        | "ts_last"
                        | "ts_accepted"
                        | "ts_triggered"
                        | "expire_time"
                        | "oid"
                        | "twap_id"
                        | "order_id"
                )
            ) || number
                .as_u64()
                .is_some_and(|value| value > MAX_SAFE_INTEGER)
                || number
                    .as_i64()
                    .is_some_and(|value| value.unsigned_abs() > MAX_SAFE_INTEGER) =>
        {
            *value = Value::String(number.to_string());
        }
        _ => {}
    }
}

pub async fn run(
    mut listener: LocalListener,
    environment: Environment,
    shutdown: impl Future<Output = io::Result<()>>,
    market_data: Option<MarketFeed>,
    execution: Option<Arc<LiveExecution>>,
    markets: Option<Arc<TestnetMarketCatalog>>,
    reports: Reports,
    replay: Option<Arc<ReplayJobs>>,
) -> io::Result<()> {
    let network = crate::hyperliquid_network(environment);
    if execution
        .as_ref()
        .is_some_and(|live| Some(live.execution.network()) != network)
        || markets
            .as_ref()
            .is_some_and(|catalog| Some(catalog.network()) != network)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Hyperliquid network does not match the command endpoint",
        ));
    }
    let available = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let (market_data, strategy_events) = match market_data {
        Some(feed) => (Some(feed.latest), Some(feed.strategy_events)),
        None => (None, None),
    };
    let commands = StrategyQueries {
        environment,
        quotes: MarketQuotes::with_strategy_source(market_data, strategy_events.as_deref()),
        execution,
        markets: markets.clone(),
        replay: None,
    };
    let strategies = Arc::new(StrategyManager::new(
        environment,
        strategy_events,
        markets,
        commands.clone(),
        replay.clone(),
    ));
    let (accepting, stop_accepting) = watch::channel(());
    tokio::pin!(shutdown);
    let result = loop {
        tokio::select! {
            result = &mut shutdown => break result,
            connection = listener.accept() => {
                let stream = match connection {
                    Ok(stream) => stream,
                    Err(error) => break Err(error),
                };
                if let Ok(permit) = available.clone().try_acquire_owned() {
                    let commands = commands.clone();
                    let reports = reports.clone();
                    let strategies = strategies.clone();
                    let replay = replay.clone();
                    let stop_accepting = stop_accepting.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        serve(
                            stream,
                            &commands,
                            &reports,
                            &strategies,
                            replay.as_deref(),
                            stop_accepting,
                        )
                        .await;
                    });
                }
            }
        }
    };
    drop(listener);
    drop(accepting);
    if let Some(replay) = replay {
        replay.shutdown();
    }
    strategies.shutdown().await;
    let _drained = available
        .acquire_many(MAX_CONNECTIONS as u32)
        .await
        .map_err(io::Error::other)?;
    result
}

async fn serve(
    mut stream: LocalConnection,
    commands: &StrategyQueries,
    reports: &Reports,
    strategies: &StrategyManager,
    replay: Option<&ReplayJobs>,
    mut stop_accepting: watch::Receiver<()>,
) {
    let environment = commands.environment;
    let execution = commands.execution.as_deref();
    let markets = commands.markets.as_deref();
    let request = tokio::select! {
        biased;
        _ = stop_accepting.changed() => return,
        request = timeout(FRAME_TIMEOUT, read_frame(&mut stream)) => request,
    };
    let reply = match request {
        Ok(Ok(Some(request))) => {
            match dispatch_request(
                request,
                environment,
                &commands.quotes,
                execution,
                markets,
                Some(strategies),
                replay,
            )
            .await
            {
                Ok(result) => {
                    let simulated = if environment == Environment::Replay {
                        result.command.action.creates_order()
                            || matches!(
                                result.command.action,
                                Action::Cancel { .. } | Action::CancelAll
                            )
                    } else {
                        match &result.exchange {
                            Some(ExchangeResult::StrategyRuns(_)) => {
                                environment == Environment::Paper
                            }
                            _ => {
                                execution.is_none()
                                    && (environment != Environment::Mainnet || markets.is_none())
                            }
                        }
                    };
                    Reply::CommandResult { simulated, result }
                }
                Err(error) => Reply::CommandError { error },
            }
        }
        Ok(Err(error)) => Reply::CommandError {
            error: frame_error(error),
        },
        Ok(Ok(None)) | Err(_) => return,
    };
    let sent = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
    reports.send(Report::Command(reply));
    if matches!(sent, Ok(Err(FrameError::InvalidLength { .. }))) {
        let reply = Reply::CommandError {
            error: CommandError::new(
                "response_too_large",
                "The result exceeds the CLI response size limit. Check the velod output.",
            ),
        };
        let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
    }
}

#[cfg(test)]
async fn dispatch(
    request: Request,
    environment: Environment,
    market_data: Option<&MarketData>,
    execution: Option<&LiveExecution>,
    markets: Option<&TestnetMarketCatalog>,
) -> Result<CommandResult, CommandError> {
    let quotes = MarketQuotes::new(market_data.cloned());
    dispatch_request(
        request,
        environment,
        &quotes,
        execution,
        markets,
        None,
        None,
    )
    .await
}

async fn dispatch_request(
    request: Request,
    environment: Environment,
    quotes: &MarketQuotes,
    execution: Option<&LiveExecution>,
    markets: Option<&TestnetMarketCatalog>,
    strategies: Option<&StrategyManager>,
    replay: Option<&ReplayJobs>,
) -> Result<CommandResult, CommandError> {
    let mut result = crate::command::compile_result(&request.expression)?;
    if let Action::Replay { command } = &result.command.action {
        let replay = replay.ok_or_else(|| {
            CommandError::new(
                "replay_environment_required",
                "Connect to velod --environment replay to use replay commands",
            )
        })?;
        let status = replay.handle(command).await?;
        result.exchange = Some(ExchangeResult::ReplayStatus(status));
        return Ok(result);
    }
    if let Action::Strategy { command } = &result.command.action
        && let Some(strategies) = strategies
    {
        if result.command.edge || result.command.condition.is_some() {
            return Err(CommandError::new(
                "unsupported_strategy_control",
                "Strategy controls require a local command without conditions",
            ));
        }
        result.exchange = Some(ExchangeResult::StrategyRuns(
            strategies
                .handle(
                    command,
                    result.command.instrument.as_deref(),
                    request.instrument.as_deref(),
                    request.workdir.as_deref(),
                )
                .await?,
        ));
        return Ok(result);
    }
    let binding = replay.and_then(ReplayJobs::binding);
    let scope = replay.map(|replay| ReplayDispatch {
        instrument: replay.instrument(),
        execution: binding.as_ref().map(|binding| binding.execution.as_ref()),
        owner: None,
    });
    dispatch_compiled(
        request,
        result,
        environment,
        binding.as_ref().map_or(quotes, |binding| &binding.quotes),
        execution,
        markets,
        None,
        scope,
    )
    .await
}

async fn dispatch_compiled(
    request: Request,
    mut result: CommandResult,
    environment: Environment,
    quotes: &MarketQuotes,
    execution: Option<&LiveExecution>,
    markets: Option<&TestnetMarketCatalog>,
    guard: Option<OrderGuard>,
    replay: Option<ReplayDispatch<'_>>,
) -> Result<CommandResult, CommandError> {
    let replay_instrument = replay.as_ref().map(|scope| scope.instrument);
    // Capture readiness before market lookup or any async sizing/risk preparation.
    let guarded;
    let execution = match execution {
        Some(live) if result.command.action.creates_order() => {
            let guard = match guard {
                Some(guard) => {
                    guard.check().map_err(order_denial)?;
                    guard
                }
                None => live.order_guard(None)?,
            };
            guarded = live.guarded(guard);
            Some(&guarded)
        }
        Some(live)
            if matches!(
                result.command.action,
                Action::Cancel { .. } | Action::CancelAll | Action::CancelTwap { .. }
            ) =>
        {
            let guard = match guard {
                Some(guard) => guard,
                None => live.cancel_guard()?,
            };
            guarded = live.guarded_cancel(guard);
            Some(&guarded)
        }
        execution => execution,
    };
    if environment == Environment::Mainnet
        && execution.is_none()
        && !matches!(
            &result.command.action,
            Action::Query { .. } | Action::Use { .. }
        )
    {
        return Err(CommandError::new(
            "mainnet_execution_required",
            "Mainnet order and account commands require velod --environment mainnet --execute",
        ));
    }
    if replay.is_none() {
        match &result.command.action {
            Action::Halt | Action::Resume => {
                let live = risk_execution(execution, environment)?;
                let paused = matches!(result.command.action, Action::Halt);
                result.exchange = Some(ExchangeResult::RiskStatus(
                    live.set_risk_paused(paused).await?,
                ));
                return Ok(result);
            }
            Action::Query { target, .. } if target == "risk" => {
                let live = risk_execution(execution, environment)?;
                result.exchange = Some(ExchangeResult::RiskStatus(live.risk_status().await?));
                return Ok(result);
            }
            _ => {}
        }
        if let Action::Query { target, .. } = &result.command.action {
            let exchange = match target.as_str() {
                "status" => Some(ExchangeResult::RecoveryStatus(match execution {
                    Some(live) => live.recovery_status().await?,
                    None => RecoveryStatus::default(),
                })),
                "pending" => Some(ExchangeResult::PendingOrders(match execution {
                    Some(live) => live.pending_orders().await?,
                    None => PendingOrders::default(),
                })),
                _ => None,
            };
            if exchange.is_some() {
                result.exchange = exchange;
                return Ok(result);
            }
        }
        if request.instrument.is_none()
            && let Some(query) = AccountQuery::from_action(&result.command.action)
        {
            let live = execution.ok_or_else(|| {
                crate::command::unconfigured_account(environment, "query the account")
            })?;
            let exchange = query
                .execute(live)
                .await
                .map_err(|error| execution_error(environment, error))?;
            result.exchange = Some(exchange);
            return Ok(result);
        }
        if matches!(result.command.action, Action::CloseAll)
            && result.command.instrument.is_none()
            && request.instrument.is_none()
        {
            return close_all(result, execution, &request.expression, None, quotes).await;
        }
    }
    if let Some(scope) = &replay
        && (matches!(&result.command.action, Action::Halt | Action::Resume)
            || matches!(&result.command.action, Action::Query { target, .. } if target == "risk"))
    {
        let simulation = scope.execution.ok_or_else(|| {
            CommandError::new(
                "replay_not_started",
                "Start a replay job before querying or changing its risk state",
            )
        })?;
        result.exchange = Some(simulation.dispatch(&result.command, scope.owner)?);
        return Ok(result);
    }
    let offline;
    let catalog = match markets {
        Some(markets) => markets.instruments(),
        None if let Some(instrument) = replay_instrument => std::slice::from_ref(instrument),
        None => {
            offline = [InstrumentAny::CryptoPerpetual(crate::command::instrument()?)];
            &offline
        }
    };
    if let Action::Query { target, page, .. } = &result.command.action
        && target == "instruments"
    {
        result.exchange = Some(ExchangeResult::Instruments(instrument_page(
            catalog,
            page.unwrap_or(1),
        )?));
        return Ok(result);
    }
    let selector = match &result.command.action {
        Action::Use { symbol } => symbol.as_str(),
        Action::Query {
            instrument: Some(instrument),
            ..
        } => instrument.as_str(),
        action => result
            .command
            .instrument
            .as_deref()
            .or(request.instrument.as_deref())
            .or_else(|| replay_instrument.map(|_| "BTC"))
            .ok_or_else(|| {
                let hint = if action.supports_explicit_trade_instrument() {
                    "Add 'for <symbol>' to this command, or select an instrument with 'use <symbol>' or '--instrument <symbol>'."
                } else {
                    "Select an instrument with 'use <symbol>' or '--instrument <symbol>'."
                };
                CommandError::new(
                    "instrument_required",
                    format!("{hint} Run 'query instruments' to list symbols."),
                )
            })?,
    };
    let instrument = match markets {
        Some(markets) => markets
            .resolve(selector)
            .map_err(|error| CommandError::new("unknown_instrument", error.to_string()))?,
        None => catalog
            .iter()
            .find(|market| {
                market.raw_symbol().as_str().eq_ignore_ascii_case(selector)
                    || market.symbol().as_str().eq_ignore_ascii_case(selector)
                    || market.id().to_string().eq_ignore_ascii_case(selector)
            })
            .ok_or_else(|| {
                CommandError::new(
                    "unknown_instrument",
                    format!("Instrument {selector} is unavailable in offline mode"),
                )
            })?,
    };
    if replay.is_none() && matches!(result.command.action, Action::CloseAll) {
        if !matches!(instrument, InstrumentAny::CryptoPerpetual(_)) {
            return Err(CommandError::new(
                "unsupported_market_command",
                "Close all requires a perpetual market",
            ));
        }
        return close_all(
            result,
            execution,
            &request.expression,
            Some(instrument),
            quotes,
        )
        .await;
    }
    if matches!(&result.command.action, Action::Use { .. })
        || matches!(&result.command.action, Action::Query { target, .. } if target == "instrument")
    {
        result.exchange = Some(ExchangeResult::Instrument(instrument_info(instrument)));
        return Ok(result);
    }

    if let Some(scope) = replay
        && !matches!(&result.command.action, Action::Query { target, .. } if target == "quote")
    {
        let simulation = scope.execution.ok_or_else(|| {
            CommandError::new(
                "replay_not_started",
                "Start a replay job before querying its simulated account or trading",
            )
        })?;
        let scoped_positions = matches!(
            &result.command.action,
            Action::Query { target, instrument, .. } if target == "positions" && (instrument.is_some() || request.instrument.is_some())
        );
        result.exchange = Some(if scoped_positions {
            simulation.position_details()?
        } else {
            simulation.dispatch(&result.command, scope.owner)?
        });
        return Ok(result);
    }

    let perpetual = matches!(instrument, InstrumentAny::CryptoPerpetual(_));
    let native_notional = execution.is_some()
        && match &result.command.action {
            Action::NativeTwap { side, amount, .. } => {
                (amount.unit == Unit::QuoteAmount && perpetual)
                    || (matches!(instrument, InstrumentAny::CurrencyPair(_))
                        && !result.command.reduce_only
                        && (amount.unit == Unit::QuoteAmount
                            || (amount.unit == Unit::Percent && *side == OrderSide::Buy)))
            }
            Action::TrailingStop { amount, .. } => perpetual && amount.unit == Unit::QuoteAmount,
            _ => false,
        };
    let quote_required = native_notional
        || matches!(&result.command.action, Action::Query { target, .. } if target == "quote")
        || matches!(
            &result.command.action,
            Action::Market {
                risk: false,
                stop: None,
                ..
            } | Action::Close { .. }
        );
    let mut quote = if environment == Environment::Replay {
        quotes.fresh_default(instrument.id())
    } else {
        crate::hyperliquid_network(environment)
            .and_then(|network| quotes.fresh(network, instrument.id()))
    };
    if quote_required
        && quote.is_none()
        && let Some(markets) = markets
        && (perpetual || !matches!(result.command.action, Action::Close { .. }))
    {
        let quote_request = async {
            timeout(
                FRAME_TIMEOUT,
                request_quote_for(markets.network(), instrument),
            )
            .await
            .map_err(|_| CommandError::new("market_data_unavailable", "Quote request timed out"))?
            .map_err(|error| CommandError::new("market_data_unavailable", error.to_string()))
        };
        let current = match execution {
            Some(live) => live.prepare_order(quote_request).await?,
            None => quote_request.await?,
        };
        quotes.remember_rest(markets.network(), current);
        quote = Some(current);
    }
    if let Some(live) = execution {
        let scoped = live.for_instrument(instrument);
        crate::execution::execute(&scoped, &request.expression, result, || quote)
            .await
            .map_err(|error| execution_error(environment, error))
    } else {
        let environment = if markets.is_some()
            || matches!(environment, Environment::Mainnet | Environment::Replay)
        {
            environment
        } else {
            Environment::Paper
        };
        crate::command::evaluate_compiled(result, environment, instrument, quote)
    }
}

async fn close_all(
    mut result: CommandResult,
    execution: Option<&LiveExecution>,
    expression: &str,
    instrument: Option<&InstrumentAny>,
    quotes: &MarketQuotes,
) -> Result<CommandResult, CommandError> {
    if let Some(live) = execution {
        result.exchange = Some(ExchangeResult::CloseBatch(
            close::all(live, expression, instrument, quotes).await?,
        ));
    }
    Ok(result)
}

fn execution_error(environment: Environment, mut error: CommandError) -> CommandError {
    // Retain the existing testnet wire codes for clients handling these errors.
    let code = match (environment, error.code.as_str()) {
        (Environment::Testnet, "exchange_query_timeout") => "testnet_query_timeout",
        (Environment::Testnet, "exchange_query_failed") => "testnet_query_failed",
        (Environment::Testnet, "unsupported_exchange_command") => "unsupported_testnet_command",
        _ => return error,
    };
    error.code = code.into();
    error
}

fn risk_execution(
    live: Option<&LiveExecution>,
    environment: Environment,
) -> Result<&LiveExecution, CommandError> {
    live.ok_or_else(|| {
        let environment = if environment == Environment::Mainnet {
            Environment::Mainnet
        } else {
            Environment::Testnet
        };
        CommandError::new(
            "execution_unavailable",
            format!("Risk controls require velod --environment {environment} --execute"),
        )
    })
}

fn instrument_page(catalog: &[InstrumentAny], page: u32) -> Result<InstrumentPage, CommandError> {
    let products = [
        MarketProduct::Perpetual,
        MarketProduct::Hip3,
        MarketProduct::Spot,
    ];
    let total = catalog
        .iter()
        .filter(|instrument| products.contains(&market_product(instrument)))
        .count() as u32;
    if page == 0 || page > total.div_ceil(INSTRUMENTS_PER_PAGE).max(1) {
        return Err(CommandError::new(
            "invalid_instrument_page",
            "Instrument page is outside the catalog",
        ));
    }

    // Preserve the catalog's instrument ID order within each product.
    let instruments = products
        .into_iter()
        .flat_map(|product| {
            catalog
                .iter()
                .filter(move |instrument| market_product(instrument) == product)
        })
        .skip(((page - 1) * INSTRUMENTS_PER_PAGE) as usize)
        .take(INSTRUMENTS_PER_PAGE as usize)
        .map(instrument_info)
        .collect();
    Ok(InstrumentPage {
        instruments,
        page,
        page_size: INSTRUMENTS_PER_PAGE,
        total,
    })
}

fn market_product(instrument: &InstrumentAny) -> MarketProduct {
    match instrument {
        InstrumentAny::CryptoPerpetual(_) if instrument.raw_symbol().as_str().contains(':') => {
            MarketProduct::Hip3
        }
        InstrumentAny::CryptoPerpetual(_) => MarketProduct::Perpetual,
        InstrumentAny::BinaryOption(_) => MarketProduct::Outcome,
        _ => MarketProduct::Spot,
    }
}

fn instrument_info(instrument: &InstrumentAny) -> InstrumentInfo {
    InstrumentInfo {
        symbol: instrument.raw_symbol().as_str().into(),
        instrument: instrument.id(),
        product: market_product(instrument),
        price_increment: instrument.price_increment(),
        size_increment: instrument.size_increment(),
    }
}

fn frame_error(error: FrameError) -> CommandError {
    let code = match error {
        FrameError::UnsupportedVersion { .. } => "unsupported_version",
        _ => "invalid_frame",
    };
    CommandError::new(code, error.to_string())
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::AssetClass,
        identifiers::{InstrumentId, Symbol},
        instruments::{BinaryOption, CurrencyPair},
        types::{Currency, Price, Quantity},
    };

    use super::*;

    #[test]
    fn batch_receipt_requires_every_cancel_to_be_confirmed_for_dependencies() {
        use velo_command::protocol::CancelBatchResult;

        for (rejected, unknown, not_sent, succeeded) in [
            (0, 0, 0, true),
            (1, 0, 0, false),
            (0, 1, 0, false),
            (0, 0, 1, false),
        ] {
            let receipt = ExchangeResult::CancelBatch(CancelBatchResult {
                canceled: 1,
                rejected,
                unknown,
                not_sent,
                items: Vec::new(),
            });
            assert_eq!(confirmed_trade(&receipt), succeeded);
        }
    }

    #[tokio::test]
    async fn paper_strategy_trades_use_the_bound_market_and_return_simulations() {
        let queries = StrategyQueries::new(Environment::Paper, None, None, None);
        let bound = crate::command::instrument().unwrap().id();
        let order = StrategyTrade::Limit {
            side: OrderSide::Buy,
            amount: "100$".into(),
            price: "50000".into(),
            tif: Some(velo_command::strategy::StrategyTimeInForce::Alo),
            sl: Some("2%".into()),
            tp: Some("4%".into()),
            reduce_only: false,
        };
        let result = queries.trade(bound, "run-1", order.clone()).await.unwrap();
        assert_eq!(result["simulated"], true);
        assert!(result["exchange"].is_null());
        assert_eq!(result["limit"]["instrument"], bound.to_string());

        for environment in [Environment::Testnet, Environment::Mainnet] {
            let online = StrategyQueries {
                environment,
                ..queries.clone()
            };
            let error = online
                .trade(bound, "run-1", order.clone())
                .await
                .unwrap_err();
            assert!(error.code.ends_with("account_not_configured"));
        }
    }

    #[test]
    fn strategy_trade_fields_do_not_accept_commands_or_instrument_selectors() {
        for amount in ["100$ for ETH", "100$\nquery balance", "$mid", "1+1", "all"] {
            let error = trade_expression(StrategyTrade::Close {
                amount: Some(amount.into()),
            })
            .unwrap_err();
            assert_eq!(error.code, "invalid_argument");
        }

        let cancel = trade_expression(StrategyTrade::Cancel {
            order_id: "all".into(),
        })
        .unwrap_err();
        assert_eq!(cancel.code, "invalid_argument");
        assert_eq!(
            trade_expression(StrategyTrade::Close { amount: None })
                .unwrap()
                .1,
            "close"
        );
    }

    #[tokio::test]
    async fn strategy_queries_share_catalog_and_account_dispatch() {
        let queries = StrategyQueries::new(Environment::Paper, None, None, None);
        let bound = crate::command::instrument().unwrap().id();
        let instrument = queries
            .execute(bound, StrategyQuery::Instrument { instrument: None })
            .await
            .unwrap();
        assert_eq!(instrument["instrument"], bound.to_string());

        let page = queries
            .execute(bound, StrategyQuery::Instruments { page: Some(0) })
            .await
            .unwrap_err();
        assert_eq!(page.code, "invalid_instrument_page");

        let pending = queries
            .execute(bound, StrategyQuery::Pending)
            .await
            .unwrap();
        assert_eq!(pending, serde_json::json!({ "total": 0, "orders": [] }));

        let balance = queries
            .execute(bound, StrategyQuery::Balance { instrument: None })
            .await
            .unwrap_err();
        assert_eq!(balance.code, "account_not_configured");

        let fills = queries
            .execute(
                bound,
                StrategyQuery::Fills {
                    instrument: None,
                    from_ms: Some(2),
                    to_ms: Some(1),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(fills.code, "invalid_argument");

        let order = queries
            .execute(
                bound,
                StrategyQuery::Order {
                    id: "cancel all".into(),
                    instrument: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(order.code, "invalid_argument");
    }

    #[test]
    fn strategy_query_data_retains_exact_timestamps_and_order_ids() {
        let mut data = serde_json::json!({
            "entries": [{
                "oid": 9_007_199_254_740_993_u64,
                "twap_id": 12,
                "order_id": 17,
                "ts_event": 0,
                "statusTimestamp": 1_791_234_567_890_u64,
                "balance": "1.25000000 USDC",
                "unknown": -9_007_199_254_740_993_i64,
            }],
        });
        normalize_strategy_data(&mut data, None);
        assert_eq!(
            data,
            serde_json::json!({
                "entries": [{
                    "oid": "9007199254740993",
                    "twap_id": "12",
                    "order_id": "17",
                    "ts_event": "0",
                    "statusTimestamp": 1_791_234_567_890_u64,
                    "balance": "1.25000000 USDC",
                    "unknown": "-9007199254740993",
                }],
            })
        );
    }

    #[tokio::test]
    async fn recovery_queries_do_not_require_an_instrument_or_execution() {
        let request = |expression: &str| Request {
            expression: expression.into(),
            instrument: None,
            workdir: None,
        };
        let status = dispatch(
            request("query status"),
            Environment::Paper,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            match status.exchange {
                Some(ExchangeResult::RecoveryStatus(status)) => status,
                other => panic!("expected recovery status, got {other:?}"),
            },
            RecoveryStatus::default(),
        );
        let pending = dispatch(
            request("query pending"),
            Environment::Paper,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            match pending.exchange {
                Some(ExchangeResult::PendingOrders(pending)) => pending,
                other => panic!("expected pending orders, got {other:?}"),
            },
            PendingOrders::default(),
        );
    }

    #[tokio::test]
    async fn market_commands_require_an_instrument() {
        for expression in [
            "limit buy 0.01 at 45000",
            "query quote",
            "query leverage",
            "query instrument",
        ] {
            let error = dispatch(
                Request {
                    expression: expression.into(),
                    instrument: None,
                    workdir: None,
                },
                Environment::Paper,
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, "instrument_required");
            assert!(error.message.contains("use <symbol>"));
            assert!(error.message.contains("--instrument <symbol>"));
        }
    }

    #[tokio::test]
    async fn unselected_account_queries_report_missing_connection_before_instrument() {
        for environment in [
            Environment::Paper,
            Environment::Testnet,
            Environment::Mainnet,
        ] {
            for expression in [
                "query balance",
                "query positions",
                "query orders",
                "query history",
                "query fills",
                "query order 123",
            ] {
                let error = dispatch(
                    Request {
                        expression: expression.into(),
                        instrument: None,
                        workdir: None,
                    },
                    environment,
                    None,
                    None,
                    None,
                )
                .await
                .unwrap_err();
                assert!(
                    error.code.ends_with("account_not_configured"),
                    "{expression}: {error:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn markets_can_be_discovered_and_selected_without_a_current_instrument() {
        let listed = dispatch(
            Request {
                expression: "query instruments".into(),
                instrument: None,
                workdir: None,
            },
            Environment::Paper,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let Some(ExchangeResult::Instruments(page)) = listed.exchange else {
            panic!("expected an instrument page");
        };
        assert_eq!(page.instruments[0].symbol, "BTC");

        for expression in ["query instrument bTc", "use bTc"] {
            let result = dispatch(
                Request {
                    expression: expression.into(),
                    instrument: None,
                    workdir: None,
                },
                Environment::Paper,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            let Some(ExchangeResult::Instrument(instrument)) = result.exchange else {
                panic!("expected instrument information for {expression}");
            };
            assert_eq!(instrument.symbol, "BTC");
        }
    }

    #[tokio::test]
    async fn query_instrument_accepts_case_insensitive_names_and_prefers_explicit_selector() {
        for (expression, selected) in [
            ("query instrument", "bTc"),
            ("query instrument bTc", "ETH"),
            ("query instrument bTc-uSd-pErP", "ETH"),
            ("query instrument bTc-uSd-pErP.hYpErLiQuId", "ETH"),
        ] {
            let result = dispatch(
                Request {
                    expression: expression.into(),
                    instrument: Some(selected.into()),
                    workdir: None,
                },
                Environment::Paper,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            let Some(ExchangeResult::Instrument(instrument)) = result.exchange else {
                panic!("expected instrument information for {expression}");
            };
            assert_eq!(instrument.symbol, "BTC");
            assert_eq!(
                instrument.instrument,
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
            );
        }

        let error = dispatch(
            Request {
                expression: "query instrument eTh".into(),
                instrument: Some("BTC".into()),
                workdir: None,
            },
            Environment::Paper,
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "unknown_instrument");
    }

    #[tokio::test]
    async fn mainnet_without_execution_allows_market_queries_and_rejects_writes() {
        let route = |expression: &str| {
            dispatch(
                Request {
                    expression: expression.into(),
                    instrument: Some("BTC".into()),
                    workdir: None,
                },
                Environment::Mainnet,
                None,
                None,
                None,
            )
        };
        assert!(matches!(
            route("query instrument").await.unwrap().exchange,
            Some(ExchangeResult::Instrument(_))
        ));
        assert_eq!(
            route("query balance").await.unwrap_err().code,
            "mainnet_account_not_configured"
        );
        for command in [
            "limit buy 0.01 at 45000",
            "cancel all",
            "close",
            "halt",
            "resume",
        ] {
            assert_eq!(
                route(command).await.unwrap_err().code,
                "mainnet_execution_required"
            );
        }
    }

    #[test]
    fn instrument_pages_exclude_outcomes_from_rows_and_total() {
        let mut catalog: Vec<_> = (1000..1050)
            .map(|id| {
                BinaryOption::builder()
                    .instrument_id(InstrumentId::from(format!("{id}-YES-OUTCOME.HYPERLIQUID")))
                    .raw_symbol(Symbol::from(format!("#{id}0")))
                    .asset_class(AssetClass::Cryptocurrency)
                    .currency(Currency::USDC())
                    .activation_ns(0.into())
                    .expiration_ns(0.into())
                    .price_precision(5)
                    .size_precision(0)
                    .price_increment(Price::from("0.00001"))
                    .size_increment(Quantity::from("1"))
                    .ts_event(0.into())
                    .ts_init(0.into())
                    .build()
                    .unwrap()
                    .into()
            })
            .collect();
        let empty_page = instrument_page(&catalog, 1).unwrap();
        assert_eq!(empty_page.total, 0);
        assert!(empty_page.instruments.is_empty());

        let spot = CurrencyPair::builder()
            .instrument_id(InstrumentId::from("BTC-USDC.HYPERLIQUID"))
            .raw_symbol(Symbol::from("@1035"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDC())
            .price_precision(0)
            .size_precision(0)
            .price_increment(Price::from("1"))
            .size_increment(Quantity::from("1"))
            .ts_event(0.into())
            .ts_init(0.into())
            .build()
            .unwrap();
        let btc = crate::command::instrument().unwrap();
        let mut hip3 = btc.clone();
        hip3.id = InstrumentId::from("dex:ABC-USD-PERP.HYPERLIQUID");
        hip3.raw_symbol = Symbol::from("dex:ABC");
        catalog.extend([btc.into(), spot.into(), hip3.into()]);

        let first = instrument_page(&catalog, 1).unwrap();
        assert_eq!(first.total, 3);
        let first_markets: Vec<_> = first
            .instruments
            .iter()
            .map(|info| (info.symbol.as_str(), info.product))
            .collect();
        assert_eq!(
            first_markets,
            [
                ("BTC", MarketProduct::Perpetual),
                ("dex:ABC", MarketProduct::Hip3),
                ("@1035", MarketProduct::Spot)
            ]
        );
        assert_eq!(
            instrument_page(&catalog, 2).unwrap_err().code,
            "invalid_instrument_page"
        );
    }
}
