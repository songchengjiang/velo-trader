use std::{future::Future, io, sync::Arc, time::Duration};

use engine_dylib::hyperliquid::{TestnetMarketCatalog, request_testnet_quote};
use nautilus_model::instruments::{Instrument, InstrumentAny};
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
    live::LiveExecution,
    reporting::{Report, Reports},
    testnet::{MarketData, Snapshot},
};

const MAX_CONNECTIONS: usize = 32;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const INSTRUMENTS_PER_PAGE: u32 = 50;

pub async fn run(
    mut listener: LocalListener,
    shutdown: impl Future<Output = io::Result<()>>,
    market_data: Option<MarketData>,
    execution: Option<Arc<LiveExecution>>,
    markets: Option<Arc<TestnetMarketCatalog>>,
    reports: Reports,
) -> io::Result<()> {
    let available = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            result = &mut shutdown => return result,
            connection = listener.accept() => {
                let stream = connection?;
                if let Ok(permit) = available.clone().try_acquire_owned() {
                    let market_data = market_data.clone();
                    let execution = execution.clone();
                    let markets = markets.clone();
                    let reports = reports.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        serve(stream, market_data.as_ref(), execution.as_deref(), markets.as_deref(), &reports).await;
                    });
                }
            }
        }
    }
}

async fn serve(
    mut stream: LocalConnection,
    market_data: Option<&MarketData>,
    execution: Option<&LiveExecution>,
    markets: Option<&TestnetMarketCatalog>,
    reports: &Reports,
) {
    let reply = match timeout(FRAME_TIMEOUT, read_frame(&mut stream)).await {
        Ok(Ok(Some(request))) => match dispatch(request, market_data, execution, markets).await {
            Ok(result) => Reply::CommandResult {
                simulated: execution.is_none(),
                result,
            },
            Err(error) => Reply::CommandError { error },
        },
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

async fn dispatch(
    request: Request,
    market_data: Option<&MarketData>,
    execution: Option<&LiveExecution>,
    markets: Option<&TestnetMarketCatalog>,
) -> Result<CommandResult, CommandError> {
    let mut result = crate::command::compile_result(&request.expression)?;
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
            target,
            instrument: Some(instrument),
            ..
        } if target == "instrument" => instrument.as_str(),
        _ => request.instrument.as_deref().ok_or_else(|| {
            CommandError::new(
                "instrument_required",
                "Select an instrument with 'use <symbol>' or '--instrument <symbol>'. Run 'query instruments' to list symbols.",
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
    if matches!(&result.command.action, Action::Use { .. })
        || matches!(&result.command.action, Action::Query { target, .. } if target == "instrument")
    {
        result.exchange = Some(ExchangeResult::Instrument(instrument_info(instrument)));
        return Ok(result);
    }

    let perpetual = matches!(instrument, InstrumentAny::CryptoPerpetual(_));
    let native_notional = execution.is_some()
        && match &result.command.action {
            Action::NativeTwap { amount, .. } => {
                amount.unit == Unit::QuoteAmount
                    && (perpetual
                        || (matches!(instrument, InstrumentAny::CurrencyPair(_))
                            && !result.command.reduce_only))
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
            .map(|(_, quote)| quote)
            .filter(|quote| quote.instrument_id == instrument.id())
    });
    if quote_required
        && quote.is_none()
        && markets.is_some()
        && (perpetual || !matches!(result.command.action, Action::Close { .. }))
    {
        quote = Some(
            timeout(FRAME_TIMEOUT, request_testnet_quote(instrument))
                .await
                .map_err(|_| {
                    CommandError::new("market_data_unavailable", "Quote request timed out")
                })?
                .map_err(|error| CommandError::new("market_data_unavailable", error.to_string()))?,
        );
    }
    if let Some(live) = execution {
        let scoped = live.for_instrument(instrument);
        crate::execution::execute(&scoped, &request.expression, result, || quote).await
    } else {
        let environment = if markets.is_some() {
            Environment::Testnet
        } else {
            Environment::Paper
        };
        crate::command::evaluate_compiled(result, environment, instrument, quote)
    }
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
        let status = dispatch(request("query status"), None, None, None)
            .await
            .unwrap();
        assert_eq!(
            match status.exchange {
                Some(ExchangeResult::RecoveryStatus(status)) => status,
                other => panic!("expected recovery status, got {other:?}"),
            },
            RecoveryStatus::default(),
        );
        let pending = dispatch(request("query pending"), None, None, None)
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
            "query positions",
            "query instrument",
        ] {
            let error = dispatch(
                Request {
                    expression: expression.into(),
                    instrument: None,
                },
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
    async fn markets_can_be_discovered_and_selected_without_a_current_instrument() {
        let listed = dispatch(
            Request {
                expression: "query instruments".into(),
                instrument: None,
            },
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
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "unknown_instrument");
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
