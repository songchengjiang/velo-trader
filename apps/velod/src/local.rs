use std::{future::Future, io, sync::Arc, time::Duration};

use engine_dylib::hyperliquid::{TestnetMarketCatalog, request_quote_for};
use nautilus_model::{
    enums::OrderSide,
    instruments::{Instrument, InstrumentAny},
};
use tokio::{sync::Semaphore, time::timeout};
use velo_command::{
    dsl::{Action, Unit},
    ipc::{FrameError, LocalConnection, LocalListener, read_frame, write_frame},
    protocol::{
        CommandError, CommandResult, Environment, ExchangeResult, InstrumentInfo, InstrumentPage,
        MarketProduct, PendingOrders, RecoveryStatus, Reply, Request,
    },
};

use crate::{
    execution::{AccountQuery, close},
    live::LiveExecution,
    market_data::{MarketData, MarketFeed, Snapshot},
    reporting::{Report, Reports},
    strategy::StrategyManager,
};

const MAX_CONNECTIONS: usize = 32;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const INSTRUMENTS_PER_PAGE: u32 = 50;

pub async fn run(
    mut listener: LocalListener,
    environment: Environment,
    shutdown: impl Future<Output = io::Result<()>>,
    market_data: Option<MarketFeed>,
    execution: Option<Arc<LiveExecution>>,
    markets: Option<Arc<TestnetMarketCatalog>>,
    reports: Reports,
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
    let strategies = Arc::new(StrategyManager::new(
        environment,
        strategy_events,
        markets.clone(),
    ));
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
                    let market_data = market_data.clone();
                    let execution = execution.clone();
                    let markets = markets.clone();
                    let reports = reports.clone();
                    let strategies = strategies.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        serve(stream, environment, market_data.as_ref(), execution.as_deref(), markets.as_deref(), &reports, &strategies).await;
                    });
                }
            }
        }
    };
    strategies.shutdown().await;
    result
}

async fn serve(
    mut stream: LocalConnection,
    environment: Environment,
    market_data: Option<&MarketData>,
    execution: Option<&LiveExecution>,
    markets: Option<&TestnetMarketCatalog>,
    reports: &Reports,
    strategies: &StrategyManager,
) {
    let reply = match timeout(FRAME_TIMEOUT, read_frame(&mut stream)).await {
        Ok(Ok(Some(request))) => {
            match dispatch_request(
                request,
                environment,
                market_data,
                execution,
                markets,
                Some(strategies),
            )
            .await
            {
                Ok(result) => {
                    let simulated = match &result.exchange {
                        Some(ExchangeResult::StrategyRuns(_)) => environment == Environment::Paper,
                        _ => {
                            execution.is_none()
                                && (environment != Environment::Mainnet || markets.is_none())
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
    dispatch_request(request, environment, market_data, execution, markets, None).await
}

async fn dispatch_request(
    request: Request,
    environment: Environment,
    market_data: Option<&MarketData>,
    execution: Option<&LiveExecution>,
    markets: Option<&TestnetMarketCatalog>,
    strategies: Option<&StrategyManager>,
) -> Result<CommandResult, CommandError> {
    let mut result = crate::command::compile_result(&request.expression)?;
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
                )
                .await?,
        ));
        return Ok(result);
    }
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
        return close_all(result, execution, &request.expression, None, market_data).await;
    }
    let offline;
    let catalog = match markets {
        Some(markets) => markets.instruments(),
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
    if matches!(result.command.action, Action::CloseAll) {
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
            market_data,
        )
        .await;
    }
    if matches!(&result.command.action, Action::Use { .. })
        || matches!(&result.command.action, Action::Query { target, .. } if target == "instrument")
    {
        result.exchange = Some(ExchangeResult::Instrument(instrument_info(instrument)));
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
    let mut quote = market_data.and_then(|quotes| {
        quotes
            .borrow()
            .as_ref()
            .and_then(Snapshot::fresh)
            .filter(|quote| quote.instrument_id == instrument.id())
    });
    if quote_required
        && quote.is_none()
        && let Some(markets) = markets
        && (perpetual || !matches!(result.command.action, Action::Close { .. }))
    {
        quote = Some(
            timeout(
                FRAME_TIMEOUT,
                request_quote_for(markets.network(), instrument),
            )
            .await
            .map_err(|_| CommandError::new("market_data_unavailable", "Quote request timed out"))?
            .map_err(|error| CommandError::new("market_data_unavailable", error.to_string()))?,
        );
    }
    if let Some(live) = execution {
        let scoped = live.for_instrument(instrument);
        crate::execution::execute(&scoped, &request.expression, result, || quote)
            .await
            .map_err(|error| execution_error(environment, error))
    } else {
        let environment = if markets.is_some() || environment == Environment::Mainnet {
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
    market_data: Option<&MarketData>,
) -> Result<CommandResult, CommandError> {
    if let Some(live) = execution {
        result.exchange = Some(ExchangeResult::CloseBatch(
            close::all(live, expression, instrument, market_data).await?,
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

    #[tokio::test]
    async fn recovery_queries_do_not_require_an_instrument_or_execution() {
        let request = |expression: &str| Request {
            expression: expression.into(),
            instrument: None,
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
