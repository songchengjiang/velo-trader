use std::{
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdout, Command, ExitStatus, Output, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver},
    },
    time::{Duration, Instant},
};

use nautilus_model::{
    data::QuoteTick,
    enums::{LiquiditySide, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce},
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Price, Quantity},
};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, time::timeout};
use velo_command::{
    dsl::{COMMAND_HELP, MarginMode, compile},
    ipc::{self, Endpoint, FRAME_VERSION, FrameError, MAX_FRAME_BYTES, read_frame, write_frame},
    protocol::{
        CancelBatchItem, CancelBatchResult, CancelBatchStatus, CancelResult, CommandError,
        CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult, FundingPayment,
        InstrumentInfo, IpcRequest, MarginSettings, MarketEstimate, MarketProduct, PositionDetails,
        Reply, Request,
    },
};

const WAIT: Duration = Duration::from_secs(15);
const LIMIT: &str = "limit buy 500$ at 50000";
const INCOMPLETE: &str = "limit buy 500$ at 50000 if $spread_bps <";
static NEXT_NAMESPACE: AtomicUsize = AtomicUsize::new(0);

#[test]
fn cli_help_lists_commands_and_supports_offline_lookup() {
    let namespace = format!("step02-help-{}", std::process::id());
    let output = cli_command(&namespace).arg("help").output().unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let help = String::from_utf8(output.stdout).unwrap();
    for command in COMMAND_HELP.iter().filter(|c| c.name != "connect") {
        assert!(
            help.contains(command.syntax),
            "{} missing from help",
            command.name
        );
    }
    assert!(help.contains("help [command]"));
    assert!(help.contains("exit or quit"));
    assert!(help.contains("use --clear"));
    assert!(help.contains("strat list"));

    let scoped_help = cli_command(&namespace)
        .args(["help", "use"])
        .output()
        .unwrap();
    assert!(scoped_help.status.success(), "{:?}", scoped_help.stderr);
    assert!(
        String::from_utf8(scoped_help.stdout)
            .unwrap()
            .contains("use --clear")
    );

    let mut cli = RunningCli(
        cli_command(&namespace)
            .arg("--stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    cli.send("help chase");
    cli.send("exit");
    assert!(wait_for_exit(&mut cli.0, "velo").success());
    let mut help = String::new();
    cli.0
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut help)
        .unwrap();
    let mut help = help.lines();
    assert_command_help(&mut help, "chase");
    assert_eq!(help.next(), None);

    for (expression, topic) in [
        ("query", "query"),
        ("query order", "query"),
        ("buy(0.01", "buy"),
        ("strat start observe_btc for", "strat"),
    ] {
        let output = cli_command(&namespace).arg(expression).output().unwrap();
        assert_incomplete_help(&output, topic);
    }
}

async fn accept_mock_command(
    listener: &mut ipc::LocalListener,
    environment: Environment,
    simulate_legacy_daemon: bool,
) -> (ipc::LocalConnection, Request) {
    loop {
        let mut stream = listener.accept().await.unwrap();
        match read_frame::<_, IpcRequest>(&mut stream)
            .await
            .unwrap()
            .unwrap()
        {
            IpcRequest::Control(ControlRequest::DaemonInfo) => {
                let reply = if simulate_legacy_daemon {
                    Reply::CommandError {
                        error: CommandError::new("invalid_frame", "IPC frame payload is malformed"),
                    }
                } else {
                    Reply::DaemonInfo {
                        info: DaemonInfo {
                            pid: std::process::id(),
                            environment,
                            execute_enabled: false,
                            offline: true,
                            book_feed: "l2Book".into(),
                            log_path: None,
                            max_order_notional: None,
                            max_market_exposure: None,
                            max_account_exposure: None,
                            max_adverse_price_bps: None,
                            max_spread_bps: None,
                            max_order_submit_rate: None,
                            max_order_modify_rate: None,
                            ws_action_inflight: None,
                            db_health: None,
                        },
                    }
                };
                write_frame(&mut stream, &reply).await.unwrap();
            }
            IpcRequest::Command(request)
            | IpcRequest::GuardedCommand(velo_command::protocol::GuardedCommandRequest {
                guarded_command: request,
                ..
            }) => return (stream, request),
            IpcRequest::Control(other) => panic!("unexpected control request in mock: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn paper_cli_waits_past_five_seconds_for_cancel_batch_status() {
    const EXPRESSION: &str = "cancel all for BTC";
    let namespace = format!("step02-cancel-budget-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
    let mut listener = ipc::LocalListener::bind(&endpoint).unwrap();
    let cli = cli_command(&namespace)
        .args(["--environment", "paper", EXPRESSION])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    // Simulate an older daemon returning `invalid_frame` on DaemonInfo to verify fallback.
    let (mut stream, request) = timeout(
        WAIT,
        accept_mock_command(&mut listener, Environment::Paper, true),
    )
    .await
    .unwrap();
    assert_eq!(request.expression, EXPRESSION);
    tokio::time::sleep(Duration::from_millis(5250)).await;
    let served = write_frame(
        &mut stream,
        &Reply::CommandResult {
            simulated: true,
            result: CommandResult {
                command: compile(EXPRESSION).unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(ExchangeResult::CancelBatch(CancelBatchResult {
                    canceled: 0,
                    rejected: 0,
                    unknown: 1,
                    not_sent: 0,
                    omitted: 0,
                    items: vec![CancelBatchItem {
                        order_id: "VELO-TEST-001".into(),
                        status: CancelBatchStatus::Unknown,
                        message: Some("Cancel confirmation timed out".into()),
                    }],
                })),
            },
        },
    )
    .await;
    let output = cli.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        served.is_ok(),
        "{served:?}, stdout={stdout}, stderr={stderr}"
    );
    assert!(!output.status.success());
    assert!(
        stdout.contains("Cancel Summary") && stdout.contains("VELO-TEST-001"),
        "{stdout}"
    );
    assert!(
        stderr.contains("Some cancellations did not complete"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cli_prints_quote_and_exchange_query_data_from_ipc() {
    let namespace = format!("step02-quote-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut listener = ipc::LocalListener::bind(&endpoint).unwrap();
    let quote = QuoteTick::new(
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        Price::from("44089.0"),
        Price::from("44090.0"),
        Quantity::from("0.33833"),
        Quantity::from("0.01814"),
        123.into(),
        124.into(),
    );
    let order = OrderStatusReport::new(
        AccountId::new_checked("HYPERLIQUID-001").unwrap(),
        quote.instrument_id,
        Some(ClientOrderId::from("0x00112233445566778899aabbccddeeff")),
        VenueOrderId::new("123456"),
        Some(OrderSide::Buy),
        OrderType::Limit,
        TimeInForce::Gtc,
        OrderStatus::Accepted,
        Quantity::from("0.01000"),
        Quantity::zero(5),
        123.into(),
        124.into(),
        125.into(),
        None,
    )
    .with_price(quote.bid_price);
    let mut historical_order = order.clone();
    historical_order.order_status = OrderStatus::Canceled;
    historical_order.post_only = true;
    let fill = FillReport::new(
        order.account_id,
        order.instrument_id,
        order.venue_order_id,
        TradeId::new("654321"),
        OrderSide::Buy,
        Quantity::from("0.01000"),
        quote.bid_price,
        "0.22044500 USDC".parse().unwrap(),
        LiquiditySide::Maker,
        order.client_order_id,
        None,
        126.into(),
        127.into(),
        None,
    );
    let mut position = PositionStatusReport::new(
        order.account_id,
        quote.instrument_id,
        PositionSide::Long,
        Quantity::from("0.01000"),
        123.into(),
        124.into(),
        None,
        None,
        Some("44089.0".parse().unwrap()),
    );
    position.liquidation_price = Some("30000.0".parse().unwrap());
    let mut cli = RunningCli(
        cli_command(&namespace)
            .args(["--environment", "testnet"])
            .arg("--stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = lines(cli.0.stdout.take().unwrap());
    let mut output = cli_output(&stdout);

    let cases = [
        ("query quote", None, None),
        ("buy 500$", None, None),
        (
            "buy 100$",
            Some(MarketEstimate {
                reference_price: quote.ask_price,
                quantity: Quantity::from("0.00226"),
                notional: "99.64340000 USDC".parse().unwrap(),
            }),
            None,
        ),
        (
            "query orders",
            None,
            Some(ExchangeResult::Orders(vec![order])),
        ),
        (
            "query history",
            None,
            Some(ExchangeResult::OrderHistory(vec![historical_order])),
        ),
        (
            "cancel 123456",
            None,
            Some(ExchangeResult::Cancel(CancelResult {
                order_id: "123456".into(),
            })),
        ),
        ("query fills", None, Some(ExchangeResult::Fills(vec![fill]))),
        ("query fills", None, Some(ExchangeResult::Fills(vec![]))),
        (
            "query funding from 120 to 160",
            None,
            Some(ExchangeResult::Funding(vec![FundingPayment {
                ts_ms: 155,
                amount: "-0.01000000 USDC".parse().unwrap(),
                position_size: "0.01000".parse().unwrap(),
                funding_rate: "0.0000125".parse().unwrap(),
            }])),
        ),
        (
            "query leverage",
            None,
            Some(ExchangeResult::MarginSettings(MarginSettings {
                leverage: 20,
                mode: MarginMode::Isolated,
            })),
        ),
        (
            "query positions for BTC",
            None,
            Some(ExchangeResult::PositionDetails(vec![PositionDetails {
                position,
                mark_price: Some(quote.ask_price),
                unrealized_pnl: Some("0.01000000 USDC".parse().unwrap()),
                margin_used: Some("20.00000000 USDC".parse().unwrap()),
                leverage: Some(20),
                mode: Some(MarginMode::Isolated),
            }])),
        ),
        (
            "query positions for BTC",
            None,
            Some(ExchangeResult::Positions(vec![])),
        ),
    ];
    for (expression, market_estimate, exchange) in cases {
        let simulated = exchange.is_none();
        let empty_positions =
            matches!(&exchange, Some(ExchangeResult::Positions(positions)) if positions.is_empty());
        let empty_fills =
            matches!(&exchange, Some(ExchangeResult::Fills(fills)) if fills.is_empty());
        cli.send(expression);
        timeout(WAIT, async {
            let (mut stream, request) =
                accept_mock_command(&mut listener, Environment::Testnet, false).await;
            assert_eq!(request.expression, expression);
            let reply = Reply::CommandResult {
                simulated,
                result: CommandResult {
                    command: compile(expression).unwrap(),
                    limit: None,
                    quote: simulated.then_some(quote),
                    market_estimate,
                    exchange,
                },
            };
            write_frame(&mut stream, &reply).await.unwrap();
        })
        .await
        .expect("IPC traffic did not finish");
        let ack = if simulated {
            cli_success_log(expression)
        } else {
            format!("velo: ok (testnet) | {expression}")
        };
        assert_eq!(output.next().unwrap(), ack);
        match expression {
            "query quote" => assert_quote_table(&mut output),
            "buy 100$" => {
                assert_quote_table(&mut output);
                assert_table(
                    &mut output,
                    "Market Order Estimate",
                    &["Reference Price", "Quantity", "Notional"],
                    &["44090.0", "0.00226", "99.64340000 USDC"],
                );
            }
            "query orders" | "query history" => assert_table(
                &mut output,
                if expression == "query orders" {
                    "Open Orders"
                } else {
                    "Order History"
                },
                &[
                    "Instrument",
                    "Order ID",
                    "CLOID",
                    "Side",
                    "Type",
                    "TIF",
                    "Status",
                    "Qty",
                    "Filled",
                    "Limit",
                    "Trigger",
                    "Reduce",
                    "Updated (ns)",
                ],
                &[
                    "BTC-USD-PERP.HYPERLIQUID",
                    "123456",
                    "0x00112233445566778899aabbccddeeff",
                    "BUY",
                    "LIMIT",
                    if expression == "query orders" {
                        "GTC"
                    } else {
                        "ALO"
                    },
                    if expression == "query orders" {
                        "ACCEPTED"
                    } else {
                        "CANCELED"
                    },
                    "0.01000",
                    "0.00000",
                    "44089.0",
                    "-",
                    "false",
                    "124",
                ],
            ),
            "cancel 123456" => assert_table(
                &mut output,
                "Cancel Receipt",
                &["Order ID", "Status"],
                &["123456", "CANCELED"],
            ),
            "query fills" if empty_fills => {
                assert_eq!(output.next().unwrap().trim(), "Recent Fills");
                assert_eq!(output.next().unwrap().trim(), "No fills");
            }
            "query fills" => assert_table(
                &mut output,
                "Recent Fills",
                &[
                    "Instrument",
                    "Order ID",
                    "Trade ID",
                    "Side",
                    "Quantity",
                    "Price",
                    "Fee",
                    "Time (ns)",
                ],
                &[
                    "BTC-USD-PERP.HYPERLIQUID",
                    "123456",
                    "654321",
                    "BUY",
                    "0.01000",
                    "44089.0",
                    "0.22044500 USDC",
                    "126",
                ],
            ),
            "query funding from 120 to 160" => assert_table(
                &mut output,
                "Funding Payments",
                &["Time (ms)", "Position Size", "Funding Rate", "Payment"],
                &["155", "0.01000", "0.00125%", "-0.01000000 USDC"],
            ),
            "query leverage" => assert_table(
                &mut output,
                "Margin Settings",
                &["Margin Mode", "Leverage"],
                &["Isolated", "20x"],
            ),
            "query positions for BTC" if empty_positions => {
                assert_eq!(output.next().unwrap().trim(), "Positions");
                assert_eq!(output.next().unwrap().trim(), "No open positions");
            }
            "query positions for BTC" => assert_table(
                &mut output,
                "Positions",
                &[
                    "Instrument",
                    "Side",
                    "Quantity",
                    "Avg Open",
                    "Mark",
                    "Unrealized P&L",
                    "Liquidation",
                    "Margin Mode",
                    "Leverage",
                    "Margin Used",
                ],
                &[
                    "BTC-USD-PERP.HYPERLIQUID",
                    "LONG",
                    "0.01000",
                    "44089.0",
                    "44090.0",
                    "0.01000000 USDC",
                    "30000.0",
                    "Isolated",
                    "20x",
                    "20.00000000 USDC",
                ],
            ),
            _ => {}
        }
    }

    cli.send("exit");
    assert!(wait_for_exit(&mut cli.0, "velo").success());
    assert_eq!(output.next(), None);
}

#[tokio::test(flavor = "current_thread")]
async fn cli_instrument_switch_is_per_session_and_requires_a_successful_reply() {
    let namespace = format!("step02-market-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let mut listener = ipc::LocalListener::bind(&endpoint).unwrap();
    let start = || {
        RunningCli(
            cli_command(&namespace)
                .args(["--environment", "testnet"])
                .arg("--stdin")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    };
    let mut first = start();
    let mut second = start();
    type SessionStep<'a> = (bool, &'a [&'a str], Option<&'a str>, Option<&'a str>);
    let steps: &[SessionStep<'_>] = &[
        (true, &["use eth"], None, Some("ETH")),
        (true, &["query positions for BTC"], Some("ETH"), Some("BTC")),
        (
            true,
            &["strat start observe_btc for btc"],
            Some("ETH"),
            Some("ETH"),
        ),
        (true, &["use missing"], Some("ETH"), None),
        (false, &["use BTC"], None, Some("BTC")),
        (false, &["query instrument"], Some("BTC"), Some("BTC")),
        // Only the query should reach IPC after clearing the second CLI's selection.
        (
            false,
            &["use --clear", "query instrument btc"],
            None,
            Some("BTC"),
        ),
        (false, &["use BTC"], None, Some("BTC")),
        (false, &["query instrument"], Some("BTC"), Some("BTC")),
        (true, &["query instrument bTc"], Some("ETH"), Some("BTC")),
        (true, &["query instrument"], Some("ETH"), Some("ETH")),
    ];
    for &(is_first, commands, expected, confirmed) in steps {
        let cli = if is_first { &mut first } else { &mut second };
        for command in commands {
            cli.send(command);
        }
        let command = *commands.last().unwrap();
        timeout(WAIT, async {
            let (mut stream, request) =
                accept_mock_command(&mut listener, Environment::Testnet, false).await;
            assert_eq!(request.expression, command);
            assert_eq!(request.instrument.as_deref(), expected);
            let reply = match confirmed {
                Some(symbol) => Reply::CommandResult {
                    simulated: false,
                    result: CommandResult {
                        command: compile(command).unwrap(),
                        limit: None,
                        quote: None,
                        market_estimate: None,
                        exchange: if command.starts_with("strat ") {
                            Some(ExchangeResult::StrategyRuns(Vec::new()))
                        } else {
                            Some(ExchangeResult::Instrument(InstrumentInfo {
                                symbol: symbol.into(),
                                instrument: InstrumentId::from(
                                    format!("{symbol}-USD-PERP.HYPERLIQUID").as_str(),
                                ),
                                product: MarketProduct::Perpetual,
                                price_increment: Price::from("0.1"),
                                size_increment: Quantity::from("0.001"),
                            }))
                        },
                    },
                },
                None => Reply::CommandError {
                    error: CommandError::new("unknown_instrument", "Unknown instrument"),
                },
            };
            write_frame(&mut stream, &reply).await.unwrap();
        })
        .await
        .unwrap();
    }
    first.send("exit");
    second.send("exit");
    assert_eq!(wait_for_exit(&mut first.0, "velo").code(), Some(1));
    assert!(wait_for_exit(&mut second.0, "velo").success());
}

#[test]
fn cli_requires_an_explicit_instrument_for_orders_and_market_queries() {
    let service = RunningService::start();
    let mut cli = RunningCli(
        service
            .cli_command()
            .arg("--stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );

    cli.send("query instruments");
    let result = service.event("command_result");
    assert_eq!(
        result["result"]["exchange"]["data"]["instruments"][0]["symbol"],
        "BTC"
    );
    cli.send("query instrument bTc");
    let result = service.event("command_result");
    assert_eq!(result["result"]["exchange"]["data"]["symbol"], "BTC");

    for expression in ["query instrument", "query quote", LIMIT] {
        cli.send(expression);
        let error = service.event("command_error");
        assert_eq!(
            error["error"]["code"], "instrument_required",
            "{expression}"
        );
    }

    cli.send("use bTc");
    let result = service.event("command_result");
    assert_eq!(result["result"]["exchange"]["data"]["symbol"], "BTC");
    cli.send("query instrument");
    let result = service.event("command_result");
    assert_eq!(result["result"]["exchange"]["data"]["symbol"], "BTC");
    cli.send(LIMIT);
    assert_limit(&service.event("command_result"), "BUY");

    cli.send("exit");
    assert_eq!(wait_for_exit(&mut cli.0, "velo").code(), Some(1));
    let mut stderr = String::new();
    cli.0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert_eq!(stderr.matches("instrument_required").count(), 3, "{stderr}");
    assert!(stderr.contains("use <symbol>"), "{stderr}");
    assert!(stderr.contains("query instruments"), "{stderr}");

    let output = service.cli(&[LIMIT]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("instrument_required"));
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "instrument_required"
    );

    let output = service.cli(&["--instrument", "BTC", LIMIT]);
    assert_limit_table(&mut cli_success_lines(&output, LIMIT));
    assert_limit(&service.event("command_result"), "BUY");
    service.stop();
}

#[test]
fn cli_routes_explicit_orders_without_changing_the_session_instrument() {
    let service = RunningService::start();
    let explicit_limit = "limit buy 500$ at 50000 for bTc";
    let output = service.cli(&["--instrument", "ETH", explicit_limit]);
    assert_limit_table(&mut cli_success_lines(&output, explicit_limit));
    assert_limit(&service.event("command_result"), "BUY");

    let output = service.cli(&["buy 100$ for"]);
    assert_incomplete_help(&output, "buy");
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "incomplete_input"
    );

    let mut cli = RunningCli(
        service
            .cli_command()
            .arg("--stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    cli.send("buy 100$ for bTc");
    let result = service.event("command_result");
    assert_eq!(result["simulated"], true);
    assert_eq!(result["result"]["command"]["instrument"], "bTc");
    assert_eq!(result["result"]["command"]["action"]["kind"], "market");

    cli.send(LIMIT);
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "instrument_required"
    );

    cli.send("use BTC");
    assert_eq!(
        service.event("command_result")["result"]["exchange"]["data"]["symbol"],
        "BTC"
    );
    cli.send(explicit_limit);
    assert_limit(&service.event("command_result"), "BUY");
    cli.send("limit buy 500$ at 50000 for ETH");
    let error = service.event("command_error");
    assert_eq!(error["error"]["code"], "unknown_instrument");
    assert!(error["error"]["message"].as_str().unwrap().contains("ETH"));
    cli.send(LIMIT);
    assert_limit(&service.event("command_result"), "BUY");

    cli.send("exit");
    assert_eq!(wait_for_exit(&mut cli.0, "velo").code(), Some(1));
    service.stop();
}

#[test]
fn cli_saves_trade_aliases_and_expands_them_in_later_processes() {
    let directory = tempfile::tempdir().unwrap();
    let aliases_file = directory.path().join("aliases.json");
    let namespace = format!("step02-alias-{}", std::process::id());
    let offline = || {
        let mut command = cli_command(&namespace);
        command.env("VELO_ALIASES_FILE", &aliases_file);
        command
    };

    let mut setup = RunningCli(
        offline()
            .arg("--stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    setup.send(r#"alias btc20 "buy 20% for BTC""#);
    setup.send("exit");
    let status = wait_for_exit(&mut setup.0, "velo");
    let mut stderr = String::new();
    setup
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(status.success(), "{stderr}");
    assert!(aliases_file.is_file());

    let list = offline().args(["alias", "list"]).output().unwrap();
    assert!(list.status.success(), "{:?}", list.stderr);
    let aliases = String::from_utf8_lossy(&list.stdout);
    assert!(aliases.contains("btc20"), "{aliases}");
    assert!(aliases.contains("buy 20% for BTC"), "{aliases}");

    let service = RunningService::start();
    let invoke = || {
        service
            .cli_command()
            .env("VELO_ALIASES_FILE", &aliases_file)
            .arg("BtC20")
            .output()
            .unwrap()
    };
    let output = invoke();
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(String::from_utf8_lossy(&output.stdout).contains("buy 20% for BTC"));
    let reply = service.event("command_result");
    assert_eq!(reply["simulated"], true);
    let command = &reply["result"]["command"];
    assert_eq!(command["instrument"], "BTC");
    assert_eq!(command["action"]["kind"], "market");
    assert_eq!(command["action"]["side"], "BUY");
    assert_eq!(command["action"]["amount"]["unit"], "percent");
    assert_eq!(command["action"]["amount"]["value"]["decimal"], "20");

    let deleted = offline().args(["unalias", "btc20"]).output().unwrap();
    assert!(deleted.status.success(), "{:?}", deleted.stderr);
    let list = offline().args(["alias", "list"]).output().unwrap();
    assert!(list.status.success(), "{:?}", list.stderr);
    assert!(!String::from_utf8_lossy(&list.stdout).contains("btc20"));
    let missing = invoke();
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("unknown_action"));
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "unknown_action"
    );
    service.stop();
}

#[test]
fn cli_sends_commands_and_velod_prints_results_and_errors() {
    let service = RunningService::start();

    let output = service.cli(&["--instrument", "BTC", "limit", "buy", "500$", "at", "50000"]);
    let mut cli_output = cli_success_lines(&output, LIMIT);
    assert_limit_table(&mut cli_output);
    assert_eq!(cli_output.next(), None);
    assert_limit(&service.event("command_result"), "BUY");

    let output = service.cli(&[INCOMPLETE]);
    assert_incomplete_help(&output, "limit");
    let error = service.event("command_error");
    assert_eq!(error["error"]["code"], "incomplete_input");
    assert_eq!(error["error"]["offset"], INCOMPLETE.len());

    for (expression, code) in [
        ("limit wrong 500$ at 50000", "invalid_argument"),
        ("not-a-command", "unknown_action"),
    ] {
        let output = service.cli(&[expression]);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty(), "unexpected help for {expression}");
        assert!(String::from_utf8_lossy(&output.stderr).contains(code));
        assert_eq!(service.event("command_error")["error"]["code"], code);
    }

    let output = service.cli(&["--instrument", "BTC", LIMIT]);
    let mut cli_output = cli_success_lines(&output, LIMIT);
    assert_limit_table(&mut cli_output);
    assert_eq!(cli_output.next(), None);
    assert_limit(&service.event("command_result"), "BUY");
    service.stop();
}

#[test]
fn cli_simulates_every_dsl_action() {
    let service = RunningService::start();
    let cases = [
        (
            "limit buy 500$ at $click",
            "limit",
            "/dependencies",
            json!(["$click"]),
        ),
        (
            "cancel 12345678-9abc-42ef-8012-abcdef012345",
            "cancel",
            "/action/order_id",
            json!("12345678-9abc-42ef-8012-abcdef012345"),
        ),
        (
            "cancel twap 123",
            "cancel_twap",
            "/action/twap_id",
            json!(123),
        ),
        ("close", "close", "/reduce_only", json!(true)),
        (
            "close 0.001",
            "close",
            "/action/amount/value/decimal",
            json!("0.001"),
        ),
        (
            "query orders for BTC",
            "query",
            "/action/target",
            json!("orders"),
        ),
        (
            "query fills for BTC",
            "query",
            "/action/target",
            json!("fills"),
        ),
        (
            "market buy risk 50$ stop $click",
            "market",
            "/action/risk",
            json!(true),
        ),
        (
            "stop sell at $entry - 1.5 * $atr(14)",
            "stop",
            "/dependencies",
            json!(["$atr(14)", "$entry"]),
        ),
        (
            "chase buy risk @risk_usd stop $click to @chase_bps --edge",
            "chase",
            "/required_capabilities",
            json!(["trade", "algorithms", "edge"]),
        ),
        (
            "scale buy 10000$ into 10 from -100 to -1.2% cubic 0.25",
            "scale",
            "/action/cubic/value/decimal",
            json!("0.25"),
        ),
        (
            "swarm sell 100% into 40 irregular reduce",
            "swarm",
            "/reduce_only",
            json!(true),
        ),
        (
            "twap buy 500$ into 4 over 60",
            "twap",
            "/action/duration/value/decimal",
            json!("60"),
        ),
        (
            "twap buy 0.025 over 5 randomize",
            "native_twap",
            "/action/minutes",
            json!(5),
        ),
        (
            "trailing sell 0.025 by 1.5% activate 50000 reduce",
            "trailing_stop",
            "/action/retracement/value/decimal",
            json!("1.5"),
        ),
        ("nuke --all", "nuke", "/action/all", json!(true)),
    ];

    for (expression, kind, property, expected) in cases {
        let output = service.cli(&["--instrument", "BTC", expression]);
        assert_eq!(cli_success_lines(&output, expression).next(), None);
        let reply = service.event("command_result");
        assert_eq!(reply["simulated"], true, "{expression}: {reply}");
        let result = &reply["result"];
        assert!(result.get("limit").is_none(), "{expression}: {reply}");
        let command = &result["command"];
        assert_eq!(command["action"]["kind"], kind, "{expression}: {reply}");
        assert_eq!(command.pointer(property), Some(&expected), "{expression}");
    }
    service.stop();
}

fn write_quote_trace(path: &Path) {
    std::fs::write(
        path.join("observe_btc.ts"),
        r#"
import { VeloStrategy, type QuoteTick } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    ctx.log("observe_btc started");
  },
  on_quote(ctx, quote: QuoteTick) {
    ctx.log(`${quote.instrument_id} bid=${quote.bid_price} ask=${quote.ask_price} ts=${quote.ts_event}`);
  },
  on_stop(ctx) {
    ctx.log("observe_btc stopped");
  },
});
"#,
    )
    .unwrap();
}

#[test]
fn cli_runs_a_repeatable_native_quote_trace_in_a_typescript_strategy() {
    let path = tempfile::tempdir().unwrap();
    write_quote_trace(path.path());
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let start = service.strategy("strat start observe_btc for btc");
    assert_eq!(start["state"], "starting");
    assert_eq!(start["instrument_id"], "BTC-USD-PERP.HYPERLIQUID");
    assert_eq!(start["version"].as_str().unwrap().len(), 64);
    let run_id = start["run_id"].as_str().unwrap();
    service.strategy_until(run_id, |run| run["state"] == "running");

    let paused = service.strategy("strat pause observe_btc");
    assert_eq!(paused["state"], "paused");
    assert!(paused["quotes_processed"].as_u64().unwrap() < 3);
    std::thread::sleep(Duration::from_millis(1100));
    let status = service.strategy("strat status");
    assert_eq!(status["quotes_processed"], paused["quotes_processed"]);
    assert_eq!(status["recent_logs"], paused["recent_logs"]);

    assert_eq!(
        service.strategy("strat resume observe_btc")["state"],
        "running"
    );
    let trace = service.strategy_until(run_id, |run| run["quotes_processed"] == 3);
    assert_eq!(trace["state"], "running");
    assert_eq!(trace["last_error"], Value::Null);
    assert_eq!(
        trace["recent_logs"],
        json!([
            "observe_btc started",
            "BTC-USD-PERP.HYPERLIQUID bid=50000.0 ask=50000.1 ts=1700000000000000000",
            "BTC-USD-PERP.HYPERLIQUID bid=50001.0 ask=50001.1 ts=1700000001000000000",
            "BTC-USD-PERP.HYPERLIQUID bid=50002.0 ask=50002.1 ts=1700000002000000000",
        ])
    );
    let stopped = service.strategy("strat stop observe_btc");
    assert_eq!(stopped["state"], "stopped");
    assert_eq!(stopped["recent_logs"][4], "observe_btc stopped");

    let output = service.cli(&["--instrument", "BTC", "strat start observe_btc.ts for BTC"]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let repeat = service.event("command_result");
    let repeated = &repeat["result"]["exchange"]["data"][0];
    assert_ne!(start["run_id"], repeated["run_id"]);
    assert_eq!(start["version"], repeated["version"]);
    assert_eq!(start["instrument_id"], repeated["instrument_id"]);
    let repeat_id = repeated["run_id"].as_str().unwrap();
    assert_eq!(
        service.strategy_until(repeat_id, |run| run["quotes_processed"] == 3)["recent_logs"],
        trace["recent_logs"]
    );
    service.stop();
}

#[test]
fn paper_strategies_receive_ordered_native_book_and_bar_callbacks() {
    let path = tempfile::tempdir().unwrap();
    std::fs::write(
        path.path().join("market_trace.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_quote(ctx, quote) {
    ctx.log(JSON.stringify(["quote", quote.bid_price, quote.ask_price, quote.ts_event]));
  },
  on_trade(ctx, trade) {
    ctx.log(JSON.stringify(["trade", trade.trade_id, trade.price, trade.ts_event]));
  },
  on_book_deltas(ctx, book) {
    if (book.instrument_id !== "BTC-USD-PERP.HYPERLIQUID") throw new Error("Wrong book instrument");
    const orders = book.deltas.map(({ action, order, flags }) => [
      action, order.side, order.price, order.size, order.order_id, flags,
    ]);
    ctx.log(JSON.stringify(["book", book.sequence, book.flags, book.ts_event, book.ts_init, orders]));
  },
  on_bar(ctx, bar) {
    ctx.log(JSON.stringify([
      bar.type, bar.bar_type, bar.open, bar.high, bar.low, bar.close, bar.volume, bar.ts_event, bar.ts_init,
    ]));
  },
});
"#,
    )
    .unwrap();
    std::fs::write(
        path.path().join("no_candles.ts"),
        r#"export default {
  on_quote() {},
  on_bar() { throw new Error("Unexpected candle subscription"); },
};"#,
    )
    .unwrap();
    std::fs::write(
        path.path().join("bars_only.ts"),
        r#"export default { on_bar(ctx, bar) { ctx.log(bar.bar_type); } };"#,
    )
    .unwrap();
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let first = service.strategy("strat start market_trace for btc candle 1m");
    let second = service.strategy("strat start market_trace for btc candle 5m");
    let no_candles = service.strategy("strat start no_candles for btc");
    let bars_only = service.strategy("strat start bars_only for btc candle 5m");
    let first_id = first["run_id"].as_str().unwrap();
    let second_id = second["run_id"].as_str().unwrap();
    let no_candles_id = no_candles["run_id"].as_str().unwrap();
    let bars_only_id = bars_only["run_id"].as_str().unwrap();
    assert_ne!(first_id, second_id);
    for (id, step, first_open) in [
        (first_id, 1, 1_699_999_800_000_000_000_u64),
        (second_id, 5, 1_699_998_900_000_000_000_u64),
    ] {
        let expected: Vec<Value> = (0_u64..3)
            .flat_map(|index| {
                let quote_time = 1_700_000_000_000_000_000 + index * 1_000_000_000;
                let candle_time = first_open + step * index * 60_000_000_000;
                let bid = format!("{}.0", 50000 + index);
                let ask = format!("{}.1", 50000 + index);
                [
                    json!(["quote", bid, ask, quote_time.to_string()]),
                    json!([
                        "trade",
                        format!("paper-{}", index + 1),
                        ask,
                        (quote_time + 1).to_string()
                    ]),
                    json!([
                        "book",
                        (9_007_199_254_740_993 + index).to_string(),
                        160,
                        (quote_time + 2).to_string(),
                        (quote_time + 1002).to_string(),
                        [
                            ["CLEAR", "NO_ORDER_SIDE", "0", "0", "0", 32],
                            ["ADD", "BUY", bid, "0.001", "9007199254741010", 32],
                            ["ADD", "SELL", ask, "0.002", "9007199254741011", 160],
                        ],
                    ]),
                    json!([
                        "Bar",
                        format!("BTC-USD-PERP.HYPERLIQUID-{step}-MINUTE-LAST-EXTERNAL"),
                        bid,
                        ask,
                        bid,
                        ask,
                        "0.003",
                        candle_time.to_string(),
                        (quote_time + 1003).to_string(),
                    ]),
                ]
            })
            .collect();
        let run = service.strategy_until(id, |run| {
            run["recent_logs"].as_array().unwrap().len() >= expected.len()
        });
        let events: Vec<Value> = run["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|log| serde_json::from_str(log.as_str().unwrap()).unwrap())
            .collect();
        assert_eq!(run["state"], "running");
        assert_eq!(run["last_error"], Value::Null);
        assert_eq!(run["quotes_processed"], 3);
        assert_eq!(run["trades_processed"], 3);
        assert_eq!(run["book_updates_processed"], 3);
        assert_eq!(run["bars_processed"], 3);
        assert_eq!(run["candle_interval"], json!(format!("{step}m")));
        assert_eq!(events, expected);
    }
    let unsubscribed = service.strategy_until(no_candles_id, |run| run["quotes_processed"] == 3);
    assert_eq!(unsubscribed["trades_processed"], 0);
    assert_eq!(unsubscribed["book_updates_processed"], 0);
    assert_eq!(unsubscribed["bars_processed"], 0);
    assert!(unsubscribed.get("candle_interval").is_none());
    assert_eq!(unsubscribed["state"], "running");

    let bars = service.strategy_until(bars_only_id, |run| run["bars_processed"] == 3);
    assert_eq!(bars["quotes_processed"], 0);
    assert_eq!(bars["trades_processed"], 0);
    assert_eq!(bars["book_updates_processed"], 0);
    assert_eq!(bars["candle_interval"], "5m");
    assert_eq!(
        bars["recent_logs"],
        json!(vec!["BTC-USD-PERP.HYPERLIQUID-5-MINUTE-LAST-EXTERNAL"; 3])
    );

    let stopped = service.strategy(&format!("strat stop {first_id}"));
    assert_eq!(stopped["state"], "stopped");
    let restarted = service.strategy(&format!("strat start {first_id}"));
    let restarted_id = restarted["run_id"].as_str().unwrap();
    assert_ne!(first_id, restarted_id);
    let inherited = service.strategy_until(restarted_id, |run| run["bars_processed"] == 3);
    assert_eq!(inherited["candle_interval"], "1m");
    assert_eq!(inherited["state"], "running");

    let stopped = service.strategy_runs("strat stop *");
    assert_strategy_states(
        &stopped,
        &[
            (restarted_id, "stopped"),
            (second_id, "stopped"),
            (no_candles_id, "stopped"),
            (bars_only_id, "stopped"),
        ],
    );
    service.stop();
}

#[test]
fn strategies_share_registered_indicator_definitions_and_keep_separate_state() {
    let files = tempfile::tempdir().unwrap();
    let registry = files.path().join("registry");
    let definition = files.path().join("quote indicator.ts");
    let register = |version| {
        std::fs::write(
            &definition,
            format!(
                r#"
import {{ VeloIndicator }} from "@velo/strategy-sdk";
export default VeloIndicator({{
  input: "quote",
  create() {{
    let count = 0;
    return {{
      update(quote) {{
        return {{ version: {version}, count: ++count, spread: Number(quote.ask_price) - Number(quote.bid_price) }};
      }},
    }};
  }},
}});
"#
            ),
        )
        .unwrap();
        let output = cli_command("indicator-registry")
            .env("VELO_INDICATOR_DIR", &registry)
            .args(["indicator", "register", "quote-probe"])
            .arg(&definition)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    register(1);
    std::fs::write(
        files.path().join("indicator_probe.ts"),
        r#"
import { Indicators, VeloStrategy } from "@velo/strategy-sdk";
import QuoteProbe from "@velo/indicators/quote-probe";

export default VeloStrategy({
  indicators: {
    ema: Indicators.ema({ input: "bar", period: 2 }),
    slow: Indicators.ema({ input: "bar", timeframe: "5m", period: 1 }),
    quote: QuoteProbe(),
  },
  on_bar(ctx, bar) {
    ctx.log(JSON.stringify({
      barType: bar.bar_type,
      ema: ctx.indicators.ema.read()?.value,
      slow: ctx.indicators.slow.read()?.value,
      quote: ctx.indicators.quote.read(),
    }));
  },
  on_stop(ctx) {
    ctx.log(`stopped-version=${ctx.indicators.quote.read()?.version}`);
  },
});
"#,
    )
    .unwrap();
    let service = RunningService::spawn_offline_with_indicators(
        lines,
        Some(files.path()),
        Some(&registry),
        Environment::Paper,
    );
    let launch = || service.strategy("strat start indicator_probe for btc candle 1m");
    let first = launch();
    let first_id = first["run_id"].as_str().unwrap();
    let completed = |id| service.strategy_until(id, |run| run["bars_processed"] == 6);
    let first = completed(first_id);

    register(2);
    let second = launch();
    let second_id = second["run_id"].as_str().unwrap();
    let second = completed(second_id);
    for (run, version) in [(&first, 1), (&second, 2)] {
        assert_eq!(run["quotes_processed"], 3);
        assert_eq!(run["trades_processed"], 0);
        assert_eq!(run["bars_processed"], 6);
        let logs = run["recent_logs"].as_array().unwrap();
        assert_eq!(
            logs.len(),
            3,
            "only main-period bars invoke on_bar: {logs:?}"
        );
        let first: Value = serde_json::from_str(logs[0].as_str().unwrap()).unwrap();
        assert!(first.get("ema").is_none(), "EMA should be warming up");
        let last: Value = serde_json::from_str(logs[2].as_str().unwrap()).unwrap();
        assert_eq!(
            last["barType"],
            "BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"
        );
        assert!((last["ema"].as_f64().unwrap() - 50_001.6).abs() < 1e-8);
        assert!(last["slow"].is_number());
        assert_eq!(last["quote"]["version"], version);
        assert_eq!(last["quote"]["count"], 3);
    }
    let stopped = service.strategy(&format!("strat stop {first_id}"));
    assert_eq!(stopped["recent_logs"][3], "stopped-version=1");
    let stopped = service.strategy(&format!("strat stop {second_id}"));
    assert_eq!(stopped["recent_logs"][3], "stopped-version=2");

    let missing_period = service.strategy("strat start indicator_probe for btc");
    let faulted = service.strategy_until(missing_period["run_id"].as_str().unwrap(), |run| {
        run["state"] == "faulted"
    });
    assert!(
        faulted["last_error"]
            .as_str()
            .unwrap()
            .contains("has no timeframe")
    );
    service.stop();
}

#[test]
fn cli_workspaces_discover_and_isolate_strategies_and_indicators() {
    let files = tempfile::tempdir().unwrap();
    let workspaces = ["first workspace", "second workspace"];
    let strategy = r#"
import { VeloStrategy } from "@velo/strategy-sdk";
import Probe from "@velo/indicators/workspace-probe";

export default VeloStrategy({
  indicators: { probe: Probe() },
  on_bar(ctx) {
    ctx.log(`workspace=${ctx.indicators.probe.read()}`);
  },
});
"#;
    for (version, workspace) in workspaces.iter().enumerate() {
        let root = files.path().join(workspace);
        std::fs::create_dir_all(root.join("strategies")).unwrap();
        std::fs::create_dir_all(root.join("indicators")).unwrap();
        std::fs::write(root.join("strategies/workspace_probe.ts"), strategy).unwrap();
        std::fs::write(
            root.join("indicators/workspace-probe.ts"),
            format!(
                r#"
import {{ VeloIndicator }} from "@velo/strategy-sdk";

export default VeloIndicator({{
  input: "bar",
  create: () => ({{ update: () => {version} }}),
}});
"#,
            ),
        )
        .unwrap();
    }

    let service = RunningService::spawn_offline_with_indicators(
        lines,
        Some(files.path()),
        Some(files.path()),
        Environment::Paper,
    );
    let cli = |workspace: &str, expression: &str| {
        let result = service
            .cli_command()
            .current_dir(files.path())
            .args(["--workdir", workspace, expression])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{expression}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap()
    };
    assert!(cli(workspaces[0], "strat list").contains("workspace_probe"));
    assert!(cli(workspaces[0], "indicator list").contains("@velo/indicators/workspace-probe"));
    assert!(service.strategy_runs("strat status").is_empty());

    let launch = |workspace, expression: &str| {
        cli(workspace, expression);
        let event = service.event("command_result");
        let run_id = event["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap();
        service.strategy_until(run_id, |run| run["bars_processed"] == 3)
    };
    let first = launch(
        workspaces[0],
        "strat start workspace_probe for btc candle 1m",
    );
    let second = launch(
        workspaces[1],
        "strat start workspace_probe for btc candle 1m",
    );
    assert_eq!(first["recent_logs"][0], "workspace=0");
    assert_eq!(second["recent_logs"][0], "workspace=1");
    let first_id = first["run_id"].as_str().unwrap();
    service.strategy(&format!("strat stop {first_id}"));
    let restarted = launch(workspaces[1], &format!("strat start {first_id}"));
    assert_ne!(first["run_id"], restarted["run_id"]);
    assert_eq!(restarted["recent_logs"][0], "workspace=0");

    service.strategy_runs("strat stop *");
    service.stop();
}

#[test]
fn typescript_strategy_runs_synchronous_queries_in_each_callback() {
    let path = tempfile::tempdir().unwrap();
    std::fs::write(
        path.path().join("query_probe.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    const market = ctx.query.instrument();
    const page = ctx.query.instruments();
    const status = ctx.query.status();
    const pending = ctx.query.pending();
    ctx.log(`${market.instrument} price_step=${market.price_increment}`);
    ctx.log(`instruments=${page.total} state=${status.state} pending=${pending.total}`);
    for (const [name, query] of [
      ["balance", () => ctx.query.balance()],
      ["fills", () => ctx.query.fills({ from_ms: 1_735_689_600_000, to_ms: 1_735_776_000_000 })],
    ]) {
      try {
        query();
        throw new Error(`Paper unexpectedly returned authenticated ${name}`);
      } catch (error) {
        if (error.code !== "account_not_configured") throw error;
        ctx.log(`${name}_error=${error.code}`);
      }
    }
  },
  on_quote(ctx, quote) {
    const market = ctx.query.instrument();
    if (market.instrument !== quote.instrument_id) throw new Error("Wrong instrument");
    ctx.log(`quote=${quote.ts_event}`);
  },
  on_stop(ctx) {
    ctx.log(`stop=${ctx.query.status().state}`);
  },
});
"#,
    )
    .unwrap();
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let started = service.strategy("strat start query_probe for btc candle 1m");
    let run_id = started["run_id"].as_str().unwrap();
    let status = service.strategy_until(run_id, |run| run["quotes_processed"] == 3);
    assert_eq!(status["state"], "running");
    assert!(status.get("candle_interval").is_none());
    assert_eq!(status["bars_processed"], 0);
    assert_eq!(status["last_error"], Value::Null);
    let stopped = service.strategy(&format!("strat stop {run_id}"));
    assert_eq!(stopped["state"], "stopped");
    assert_eq!(stopped["last_error"], Value::Null);
    assert_eq!(
        stopped["recent_logs"],
        json!([
            "BTC-USD-PERP.HYPERLIQUID price_step=1",
            "instruments=1 state=disabled pending=0",
            "balance_error=account_not_configured",
            "fills_error=account_not_configured",
            "quote=1700000000000000000",
            "quote=1700000001000000000",
            "quote=1700000002000000000",
            "stop=disabled",
        ])
    );
    service.stop();
}

#[test]
fn typescript_strategy_settles_trade_promises_outside_synchronous_callbacks() {
    let path = tempfile::tempdir().unwrap();
    std::fs::write(
        path.path().join("trade_probe.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    let callbackReturned = false;
    const trade = ctx.trade.limit({ side: "BUY", amount: "0.010", price: "45000" });
    void trade.then(
      (result) => ctx.log(`trade=${callbackReturned}/${result.simulated}/${result.limit?.quantity}`),
      (error) => ctx.log(`trade_error=${callbackReturned}/${error.code}`),
    );
    ctx.log(`query=${ctx.query.status().state}`);
    callbackReturned = true;
  },
  on_quote(ctx, quote) {
    ctx.log(`quote=${quote.ts_event}`);
  },
});
"#,
    )
    .unwrap();
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let started = service.strategy("strat start trade_probe for btc");
    let run_id = started["run_id"].as_str().unwrap();
    let running = service.strategy_until(run_id, |run| {
        run["quotes_processed"] == 3
            && run["recent_logs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|log| log == "trade=true/true/0.010")
    });
    assert_eq!(running["recent_logs"][0], "query=disabled");
    assert_eq!(running["last_error"], Value::Null);
    assert_eq!(
        service.strategy(&format!("strat stop {run_id}"))["state"],
        "stopped"
    );
    service.stop();
}

#[test]
fn cli_restarts_a_stopped_strategy_by_run_id_with_its_saved_instrument() {
    let path = tempfile::tempdir().unwrap();
    write_quote_trace(path.path());
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let missing = service.cli(&["strat start 4294967295-1796557780201546400"]);
    assert!(!missing.status.success());
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "strategy_not_found"
    );
    let original = service.strategy("strat start observe_btc for btc");
    let original_id = original["run_id"].as_str().unwrap();
    let restart = format!("strat start {original_id}");
    let trace = service.strategy_until(original_id, |run| run["quotes_processed"] == 3);

    let output = service.cli(&[&restart]);
    assert!(!output.status.success(), "{restart}");
    let error = service.event("command_error");
    assert_eq!(error["error"]["code"], "invalid_strategy_state", "{error}");

    let stopped = service.strategy(&format!("strat stop {original_id}"));
    assert_eq!(stopped["state"], "stopped");

    let override_start = format!("{restart} for eth");
    let output = service.cli(&[&override_start]);
    assert!(!output.status.success(), "{override_start}");
    let error = service.event("command_error");
    assert_eq!(error["error"]["code"], "unknown_instrument", "{error}");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .to_ascii_lowercase()
            .contains("eth"),
        "{error}"
    );
    for expression in [
        "strat status".to_owned(),
        "strat status observe_btc".to_owned(),
        format!("strat status {original_id}"),
    ] {
        assert!(
            service.strategy_runs(&expression).is_empty(),
            "{expression}"
        );
    }

    let restarted = service.strategy(&restart);
    let restarted_id = restarted["run_id"].as_str().unwrap();
    assert_ne!(original_id, restarted_id);
    assert_eq!(restarted["state"], "starting");
    assert_eq!(restarted["name"], "observe_btc");
    assert_eq!(restarted["instrument_id"], "BTC-USD-PERP.HYPERLIQUID");
    assert_eq!(restarted["version"], original["version"]);
    let restarted_trace = service.strategy_until(restarted_id, |run| run["quotes_processed"] == 3);
    assert_eq!(restarted_trace["recent_logs"], trace["recent_logs"]);
    assert!(
        service
            .strategy_runs(&format!("strat status {original_id}"))
            .is_empty()
    );
    assert_strategy_states(
        &service.strategy_runs("strat status observe_btc"),
        &[(restarted_id, "running")],
    );

    let output = service.cli(&["--instrument", "ETH", &restart]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result = service.event("command_result");
    let session_restart = &result["result"]["exchange"]["data"][0];
    let session_restart_id = session_restart["run_id"].as_str().unwrap();
    assert_ne!(session_restart_id, original_id);
    assert_ne!(session_restart_id, restarted_id);
    assert_eq!(session_restart["instrument_id"], original["instrument_id"]);
    assert_eq!(
        service.strategy_until(session_restart_id, |run| run["quotes_processed"] == 3)["recent_logs"],
        trace["recent_logs"]
    );
    service.stop();
}

#[test]
fn cli_runs_same_named_strategies_concurrently_and_controls_them_by_id() {
    let path = tempfile::tempdir().unwrap();
    std::fs::write(
        path.path().join("counter.ts"),
        r#"
let quotes = 0;
export default {
  on_start(ctx) { ctx.log("started"); },
  on_quote(ctx) { ctx.log(String(++quotes)); },
};
"#,
    )
    .unwrap();
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let first = service.strategy("strat start counter for btc");
    assert_eq!(first["state"], "starting");
    let first_id = first["run_id"].as_str().unwrap();
    service.strategy_until(first_id, |run| run["state"] == "running");
    let paused = service.strategy(&format!("strat pause {first_id}"));
    assert_eq!(paused["state"], "paused");

    let second = service.strategy("strat start counter for btc");
    assert_eq!(second["state"], "starting");
    assert_eq!(first["instrument_id"], second["instrument_id"]);
    assert_eq!(first["version"], second["version"]);
    let second_id = second["run_id"].as_str().unwrap();
    assert_ne!(first_id, second_id);
    service.strategy_until(second_id, |run| run["state"] == "running");
    let summary = service.strategy_runs("strat status");
    assert_strategy_states(&summary, &[(first_id, "paused"), (second_id, "running")]);
    assert!(summary.iter().all(|run| run["recent_logs"] == json!([])));
    assert_strategy_states(
        &service.strategy_runs("strat status counter"),
        &[(first_id, "paused"), (second_id, "running")],
    );

    let output = service.cli(&["strat stop counter"]);
    assert!(!output.status.success());
    let failure = service.event("command_error");
    assert_eq!(
        failure["error"]["code"], "strategy_target_ambiguous",
        "{failure}"
    );
    let second_trace = service.strategy_until(second_id, |run| run["quotes_processed"] == 3);
    assert_eq!(
        second_trace["recent_logs"],
        json!(["started", "1", "2", "3"])
    );
    let first_status = service.strategy(&format!("strat status {first_id}"));
    assert_eq!(first_status["state"], "paused");
    assert_eq!(first_status["quotes_processed"], paused["quotes_processed"]);
    assert_eq!(first_status["recent_logs"], paused["recent_logs"]);

    assert_eq!(
        service.strategy(&format!("strat resume {first_id}"))["state"],
        "running"
    );
    assert_strategy_states(
        &service.strategy_runs("strat pause *"),
        &[(first_id, "paused"), (second_id, "paused")],
    );
    assert_strategy_states(
        &service.strategy_runs("strat resume *"),
        &[(first_id, "running"), (second_id, "running")],
    );
    let first_trace = service.strategy_until(first_id, |run| run["quotes_processed"] == 3);
    assert_eq!(first_trace["recent_logs"], second_trace["recent_logs"]);

    let stopped = service.strategy(&format!("strat stop {first_id}"));
    assert_eq!(stopped["state"], "stopped");
    assert!(
        service
            .strategy_runs(&format!("strat status {first_id}"))
            .is_empty()
    );
    assert_strategy_states(
        &service.strategy_runs("strat status counter"),
        &[(second_id, "running")],
    );
    let remaining = service.strategy("strat stop *");
    assert_eq!(remaining["run_id"], second_id);
    assert_eq!(remaining["state"], "stopped");
    assert!(service.strategy_runs("strat status").is_empty());
    assert!(service.strategy_runs("strat stop *").is_empty());
    service.stop();
}

fn assert_strategy_states(runs: &[Value], expected: &[(&str, &str)]) {
    assert_eq!(runs.len(), expected.len(), "{runs:?}");
    for &(run_id, state) in expected {
        assert!(
            runs.iter()
                .any(|run| run["run_id"] == run_id && run["state"] == state),
            "expected {run_id} to be {state}: {runs:?}"
        );
    }
}

#[test]
fn cli_bulk_stop_reports_a_failure_without_leaving_other_strategies_running() {
    let path = tempfile::tempdir().unwrap();
    std::fs::write(
        path.path().join("broken_stop.ts"),
        r#"export default { on_stop() { throw new Error("stop callback failed"); } };"#,
    )
    .unwrap();
    std::fs::write(
        path.path().join("healthy.ts"),
        r#"export default { on_stop(ctx) { ctx.log("graceful stop"); } };"#,
    )
    .unwrap();
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let broken = service.strategy("strat start broken_stop for btc");
    let healthy = service.strategy("strat start healthy for btc");
    let broken_id = broken["run_id"].as_str().unwrap();
    let healthy_id = healthy["run_id"].as_str().unwrap();
    service.strategy_until(broken_id, |run| run["state"] == "running");
    service.strategy_until(healthy_id, |run| run["state"] == "running");

    let output = service.cli(&["strat stop *"]);
    assert!(!output.status.success());
    let error = service.event("command_error");
    assert_eq!(error["error"]["code"], "strategy_control_incomplete");
    let message = error["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("Confirmed 1 of 2") && message.contains(broken_id),
        "{error}"
    );

    let faulted = service.strategy_until(broken_id, |run| run["state"] == "faulted");
    assert!(
        faulted["last_error"]
            .as_str()
            .unwrap()
            .contains("stop callback failed")
    );
    assert!(
        service
            .strategy_runs(&format!("strat status {healthy_id}"))
            .is_empty()
    );
    assert!(service.strategy_runs("strat status healthy").is_empty());
    assert_strategy_states(
        &service.strategy_runs("strat status"),
        &[(broken_id, "faulted")],
    );
    service.stop();
}

#[test]
fn cli_can_stop_a_starting_strategy_and_remove_it_from_status() {
    let path = tempfile::tempdir().unwrap();
    std::fs::write(
        path.path().join("startup_stall.ts"),
        "for (;;) {} export default {};",
    )
    .unwrap();
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let mut cli = RunningCli(
        service
            .cli_command()
            .arg("--stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    for expression in [
        "strat start startup_stall for btc",
        "strat stop startup_stall",
        "strat status startup_stall",
        "exit",
    ] {
        cli.send(expression);
    }

    let started = service.event("command_result");
    let started = &started["result"]["exchange"]["data"][0];
    assert_eq!(started["state"], "starting");
    let stopped = service.event("command_result");
    let stopped = &stopped["result"]["exchange"]["data"][0];
    assert_eq!(stopped["run_id"], started["run_id"]);
    assert_eq!(stopped["state"], "stopped");
    assert_eq!(stopped["last_error"], Value::Null);
    let status = service.event("command_result");
    assert_eq!(status["result"]["exchange"]["data"], json!([]));
    assert!(wait_for_exit(&mut cli.0, "velo").success());
    service.stop();
}

#[test]
fn strategy_start_prioritizes_its_explicit_market_over_the_session_market() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/strategies");
    let service = RunningService::spawn_offline(lines, Some(&path), Environment::Paper);

    let output = service.cli(&["strat start observe_btc"]);
    assert!(!output.status.success());
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "instrument_required"
    );

    let output = service.cli(&["--instrument", "BTC", "strat start observe_btc"]);
    assert!(!output.status.success());
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "instrument_required"
    );
    {
        let expression = "strat start observe_btc for unknownmarket";
        let symbol = "unknownmarket";
        let output = service.cli(&["--instrument", "ETH", expression]);
        assert!(!output.status.success(), "{expression}");
        let error = service.event("command_error");
        assert_eq!(error["error"]["code"], "unknown_instrument", "{error}");
        assert!(
            error["error"]["message"]
                .as_str()
                .unwrap()
                .to_ascii_lowercase()
                .contains(&symbol.to_ascii_lowercase()),
            "{error}"
        );
    }
    let output = service.cli(&["strat status"]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let status = service.event("command_result");
    assert_eq!(status["result"]["exchange"]["data"], json!([]));

    let output = service.cli(&["--instrument", "ETH", "strat start observe_btc for btc"]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let start = service.event("command_result");
    assert_eq!(
        start["result"]["exchange"]["data"][0]["instrument_id"],
        "BTC-USD-PERP.HYPERLIQUID"
    );
    service.stop();
}

#[test]
fn offline_hyperliquid_strategy_cannot_start_with_paper_quotes() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/strategies");
    for environment in [Environment::Testnet, Environment::Mainnet] {
        let service = RunningService::spawn_offline(lines, Some(&path), environment);
        let output = service.cli(&["strat start observe_btc for btc"]);
        assert!(!output.status.success(), "{environment}");
        let error = service.event("command_error");
        assert_eq!(
            error["error"]["code"], "strategy_market_data_unavailable",
            "{environment}: {error}"
        );

        let output = service.cli(&["strat status"]);
        assert!(
            output.status.success(),
            "{environment}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let status = service.event("command_result");
        assert_eq!(status["result"]["exchange"]["kind"], "strategy_runs");
        assert_eq!(status["result"]["exchange"]["data"], json!([]));
        service.stop();
    }
}

#[test]
fn cli_can_query_velod_after_a_strategy_callback_times_out() {
    let path = tempfile::tempdir().unwrap();
    std::fs::write(
        path.path().join("stuck.ts"),
        "export default { on_quote() { for (;;) {} } };",
    )
    .unwrap();
    std::fs::write(
        path.path().join("healthy.ts"),
        "export default { on_quote(ctx) { ctx.log('healthy quote'); } };",
    )
    .unwrap();
    let service = RunningService::spawn_offline(lines, Some(path.path()), Environment::Paper);
    let output = service.cli(&["strat set stuck @value=3"]);
    assert!(!output.status.success());
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "strategy_not_found"
    );
    let stuck = service.strategy("strat start stuck for btc");
    assert_eq!(stuck["state"], "starting");
    let healthy = service.strategy("strat start healthy for btc");
    assert_eq!(healthy["state"], "starting");
    let faulted = service.strategy_until(stuck["run_id"].as_str().unwrap(), |run| {
        run["state"] == "faulted"
    });
    assert_eq!(faulted["quotes_processed"], 0);
    assert_eq!(faulted["last_error"], "Strategy callback timed out");
    let running = service.strategy_until(healthy["run_id"].as_str().unwrap(), |run| {
        run["quotes_processed"] == 3
    });
    assert_eq!(running["state"], "running");
    assert_eq!(running["recent_logs"], json!(vec!["healthy quote"; 3]));

    let output = service.cli(&["query instruments"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        service.event("command_result")["result"]["exchange"]["kind"],
        "instruments"
    );
    service.stop();
}

#[test]
fn cli_session_accepts_more_commands_after_an_error() {
    let service = RunningService::start();
    let sell_limit = "limit sell 500$ at 50000";
    let mut cli = RunningCli(
        service
            .cli_command()
            .args(["--instrument", "BTC"])
            .arg("--stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = lines(cli.0.stdout.take().unwrap());
    let mut output = cli_output(&stdout);
    let selection = service.event("command_result");
    assert_eq!(selection["result"]["exchange"]["data"]["symbol"], "BTC");

    cli.send(LIMIT);
    assert_limit(&service.event("command_result"), "BUY");
    assert_eq!(output.next().unwrap(), cli_success_log(LIMIT));
    assert_limit_table(&mut output);
    assert!(cli.0.try_wait().unwrap().is_none());

    for (expression, topic) in [("query", "query"), ("limit buy", "limit")] {
        cli.send(expression);
        assert_eq!(
            service.event("command_error")["error"]["code"],
            "incomplete_input"
        );
        assert_command_help(&mut output, topic);
        assert!(cli.0.try_wait().unwrap().is_none());
    }

    cli.send(sell_limit);
    assert_limit(&service.event("command_result"), "SELL");
    assert_eq!(output.next().unwrap(), cli_success_log(sell_limit));
    assert_limit_table(&mut output);
    cli.send("exit");
    assert_eq!(wait_for_exit(&mut cli.0, "velo").code(), Some(1));

    assert_eq!(output.next(), None);
    let mut stderr = String::new();
    cli.0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(stderr.contains("incomplete_input"), "{stderr}");
    service.stop();
}

#[tokio::test(flavor = "current_thread")]
async fn blocked_service_stdout_does_not_delay_order_replies() {
    let (resume, paused) = mpsc::channel();
    let service =
        RunningService::start_with_stdout(|stdout| lines_with_pause(stdout, Some(paused)));
    let endpoint = Endpoint::with_namespace(Environment::Paper, &service.namespace).unwrap();
    let target = "x".repeat(4_000);
    let expected_error = format!("Unsupported query target {target:?} in paper");
    let request = Request {
        expression: format!("query {target}"),
        instrument: Some("BTC".into()),
        workdir: None,
    };

    timeout(WAIT, async {
        // The reader pauses after process_ready, leaving over 2 MiB of error JSON destined for the pipe.
        for _ in 0..512 {
            let mut stream = ipc::connect(&endpoint).await.unwrap();
            write_frame(&mut stream, &request).await.unwrap();
            let reply: Value = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(reply["error"]["code"], "unsupported_query");
            assert_eq!(
                reply["error"]["message"].as_str(),
                Some(expected_error.as_str())
            );
        }

        let mut stream = ipc::connect(&endpoint).await.unwrap();
        write_frame(
            &mut stream,
            &Request {
                expression: LIMIT.into(),
                instrument: Some("BTC".into()),
                workdir: None,
            },
        )
        .await
        .unwrap();
        let reply: Value = read_frame(&mut stream).await.unwrap().unwrap();
        assert_limit(&reply, "BUY");
    })
    .await
    .expect("blocked stdout delayed command processing or the order reply");

    resume.send(()).unwrap();
    let dropped = service.event("output_dropped");
    assert!(dropped["count"].as_u64().is_some_and(|count| count > 0));
    service.stop();
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_frames_do_not_interrupt_following_commands() {
    let service = RunningService::start();
    let endpoint = Endpoint::with_namespace(Environment::Paper, &service.namespace).unwrap();

    timeout(WAIT, async {
        drop(ipc::connect(&endpoint).await.unwrap());

        let mut truncated = ipc::connect(&endpoint).await.unwrap();
        truncated
            .write_all(&FRAME_VERSION.0.to_le_bytes())
            .await
            .unwrap();
        drop(truncated);

        for (length, major) in [
            (MAX_FRAME_BYTES as u32 + 1, FRAME_VERSION.0),
            (1, FRAME_VERSION.0 + 1),
            (1, FRAME_VERSION.0 - 1),
        ] {
            let mut invalid = ipc::connect(&endpoint).await.unwrap();
            let mut header = [0; ipc::FRAME_HEADER_BYTES];
            header[..4].copy_from_slice(&length.to_le_bytes());
            header[4..6].copy_from_slice(&major.to_le_bytes());
            header[6..].copy_from_slice(&FRAME_VERSION.1.to_le_bytes());
            invalid.write_all(&header).await.unwrap();
            assert_frame_rejected(read_frame(&mut invalid).await);
        }

        let mut wrong_schema = ipc::connect(&endpoint).await.unwrap();
        write_frame(&mut wrong_schema, &json!({"expression": 42}))
            .await
            .unwrap();
        assert_frame_rejected(read_frame(&mut wrong_schema).await);

        let mut healthy = ipc::connect(&endpoint).await.unwrap();
        write_frame(
            &mut healthy,
            &Request {
                expression: LIMIT.into(),
                instrument: Some("BTC".into()),
                workdir: None,
            },
        )
        .await
        .unwrap();
        let reply: Value = read_frame(&mut healthy).await.unwrap().unwrap();
        assert_limit(&reply, "BUY");
    })
    .await
    .expect("IPC traffic did not finish");

    assert_limit(&service.event("command_result"), "BUY");
    service.stop();
}

#[test]
#[ignore = "Parquet CLI and strategy loopback; build the standalone CLI and TS host first"]
fn replay_parquet_runs_the_same_strategy_and_account_at_two_speeds() {
    use std::{fs, sync::Arc};

    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use parquet::arrow::ArrowWriter;

    const ENTRY_MS: i64 = 1_704_083_259_443;
    let directory = tempfile::tempdir().unwrap();
    let strategy_dir = directory.path().join("strategies");
    fs::create_dir(&strategy_dir).unwrap();
    fs::write(
        strategy_dir.join("replay_backtest.ts"),
        include_str!("fixtures/replay_backtest.ts"),
    )
    .unwrap();
    let path = directory.path().join("quotes.parquet");
    let times = [ENTRY_MS, ENTRY_MS, ENTRY_MS + 1, ENTRY_MS + 2];
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        times.len() * 2,
    )));
    for _ in times {
        for price in ["99.0", "100.0"] {
            let sides = levels.values();
            let level = sides.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(price);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("1.00000");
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
        ("time", Arc::new(Int64Array::from(times.to_vec())) as _),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let service = RunningService::spawn_offline(lines, Some(&strategy_dir), Environment::Replay);
    let command = |expression: &str| {
        let output = service.cli(&[expression]);
        assert!(
            output.status.success(),
            "{expression}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let event = service.event("command_result");
        (
            event["result"]["exchange"].clone(),
            String::from_utf8(output.stdout).unwrap(),
        )
    };
    command("replay account balance 1000");
    for speed in [1, 2] {
        command(&format!(
            "replay input \"{}\" from {} to {} speed {speed}",
            path.display(),
            ENTRY_MS - 2_000,
            ENTRY_MS + 3,
        ));
        command("replay start");
        command("replay pause");
        let run = service.strategy("strat start replay_backtest for btc");
        let id = run["run_id"].as_str().unwrap();
        service.strategy_until(id, |run| run["state"] == "running");
        command("replay resume");
        let finished = service.event("replay_finished");
        assert_eq!(finished["status"]["state"], "completed", "{finished}");
        assert_eq!(finished["status"]["frames"], 4);
        assert_eq!(finished["summary"]["net_realized_pnl"], "-0.00109950 USDC");
        assert_eq!(finished["summary"]["commission"], "0.00009950 USDC");
        let run = service.strategy_until(id, |run| run["state"] == "stopped");
        assert_eq!(
            run["recent_logs"],
            json!([
                "Replay entry intent 1704083259443000000",
                "Replay OrderFilled BUY 0.00100 100.0",
                "Replay PositionOpened",
                "Replay OrderFilled SELL 0.00100 99.0",
                "Replay PositionClosed",
            ])
        );
        let (balance, printed) = command("query balance");
        assert_eq!(balance["kind"], "account");
        assert_eq!(balance["data"], finished["summary"]["account"]);
        assert!(printed.contains("Balances"), "{printed}");
        let (positions, _) = command("query positions");
        assert_eq!(positions["data"], json!([]));
        let (fills, _) = command("query fills");
        assert_eq!(fills["data"].as_array().unwrap().len(), 2);
        assert_eq!(fills["data"][1]["ts_event"], ENTRY_MS * 1_000_000);
        assert_eq!(fills["data"][0]["ts_event"], (ENTRY_MS + 1) * 1_000_000);
        let order_id = fills["data"][0]["venue_order_id"].as_str().unwrap();
        let (order, printed) = command(&format!("query order {order_id}"));
        assert_eq!(order["kind"], "order_status");
        assert_eq!(order["data"]["venue_order_id"], order_id);
        assert_eq!(order["data"]["order_status"], "FILLED");
        assert!(printed.contains("Order Status"), "{printed}");
        let (missing, printed) = command("query order 999999");
        assert_eq!(missing, json!({"kind": "order_status", "data": null}));
        assert!(printed.contains("Order not found"), "{printed}");
    }
    service.stop();
}

fn assert_frame_rejected(reply: Result<Option<Value>, FrameError>) {
    match reply {
        Ok(Some(reply)) => assert_eq!(reply["event"], "command_error", "{reply}"),
        Ok(None) | Err(FrameError::Io(_)) => {}
        Err(error) => panic!("service returned an invalid frame: {error}"),
    }
}

fn assert_limit(reply: &Value, side: &str) {
    assert_eq!(reply["event"], "command_result", "{reply}");
    assert_eq!(reply["simulated"], true, "{reply}");
    let result = &reply["result"];
    let action = &result["command"]["action"];
    assert_eq!(action["kind"], "limit");
    assert_eq!(action["side"], side);
    assert_eq!(action["amount"]["unit"], "quote_amount");
    assert_eq!(action["amount"]["value"]["decimal"], "500");
    assert_eq!(action["price"]["value"]["decimal"], "50000");
    let limit = &result["limit"];
    assert_eq!(limit["instrument"], "BTC-USD-PERP.HYPERLIQUID");
    assert_eq!(limit["quantity"], "0.010");
    assert_eq!(limit["limit_price"], "50000");
    assert_eq!(limit["notional"], "500.00000000 USDC");
}

fn cli_success_lines<'a>(output: &'a Output, expression: &str) -> impl Iterator<Item = &'a str> {
    assert!(
        output.status.success(),
        "CLI exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let mut lines = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty());
    assert_eq!(lines.next(), Some(cli_success_log(expression).as_str()));
    lines
}

fn assert_incomplete_help(output: &Output, topic: &str) {
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("incomplete_input"), "{stderr}");
    let mut lines = std::str::from_utf8(&output.stdout).unwrap().lines();
    assert_command_help(&mut lines, topic);
    if topic == "strat" {
        assert!(lines.next().unwrap().trim_start().starts_with("strat list"));
    }
    assert_eq!(lines.next(), None);
}

fn assert_command_help<T: AsRef<str>>(output: &mut impl Iterator<Item = T>, name: &str) {
    let help = COMMAND_HELP.iter().find(|item| item.name == name).unwrap();
    for expected in [help.description, help.syntax, "Examples"]
        .into_iter()
        .chain(help.examples.iter().copied())
    {
        assert_eq!(output.next().unwrap().as_ref().trim(), expected);
    }
}

fn cli_output(stdout: &Receiver<String>) -> impl Iterator<Item = String> + '_ {
    std::iter::from_fn(move || match stdout.recv_timeout(WAIT) {
        Ok(line) => Some(line),
        Err(mpsc::RecvTimeoutError::Disconnected) => None,
        Err(error) => panic!("waiting for CLI output: {error}"),
    })
    .filter(|line| !line.trim().is_empty())
}

fn assert_quote_table<T: AsRef<str>>(output: &mut impl Iterator<Item = T>) {
    assert_table(
        output,
        "Quote",
        &[
            "Instrument",
            "Bid",
            "Bid Size",
            "Ask",
            "Ask Size",
            "Time (ns)",
        ],
        &[
            "BTC-USD-PERP.HYPERLIQUID",
            "44089.0",
            "0.33833",
            "44090.0",
            "0.01814",
            "123",
        ],
    );
}

fn assert_limit_table<T: AsRef<str>>(output: &mut impl Iterator<Item = T>) {
    assert_table(
        output,
        "Limit Order Estimate",
        &["Instrument", "Limit Price", "Quantity", "Notional"],
        &[
            "BTC-USD-PERP.HYPERLIQUID",
            "50000",
            "0.010",
            "500.00000000 USDC",
        ],
    );
}

fn assert_table<T: AsRef<str>>(
    output: &mut impl Iterator<Item = T>,
    title: &str,
    headers: &[&str],
    row: &[&str],
) {
    assert_eq!(output.next().unwrap().as_ref().trim(), title);
    assert_table_cells(output.next().unwrap().as_ref(), headers);
    let separator = output.next().unwrap();
    assert!(
        separator.as_ref().contains("-+-"),
        "missing separator for {title}"
    );
    assert_table_cells(output.next().unwrap().as_ref(), row);
}

fn assert_table_cells(line: &str, expected: &[&str]) {
    let cells: Vec<_> = line
        .trim()
        .trim_matches('|')
        .split('|')
        .map(str::trim)
        .collect();
    assert_eq!(cells.as_slice(), expected, "{line}");
}

fn cli_success_log(expression: &str) -> String {
    format!("velo: ok (simulated) | {expression}")
}

struct RunningService {
    child: Child,
    namespace: String,
    environment: Environment,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
}

impl RunningService {
    fn start() -> Self {
        Self::start_with_stdout(lines)
    }

    fn start_with_stdout(read_stdout: impl FnOnce(ChildStdout) -> Receiver<String>) -> Self {
        Self::spawn_offline(read_stdout, None, Environment::Paper)
    }

    fn spawn_offline(
        read_stdout: impl FnOnce(ChildStdout) -> Receiver<String>,
        strategy_dir: Option<&Path>,
        environment: Environment,
    ) -> Self {
        Self::spawn_offline_with_indicators(read_stdout, strategy_dir, None, environment)
    }

    fn spawn_offline_with_indicators(
        read_stdout: impl FnOnce(ChildStdout) -> Receiver<String>,
        strategy_dir: Option<&Path>,
        indicator_dir: Option<&Path>,
        environment: Environment,
    ) -> Self {
        let namespace = format!(
            "step02-{}-{}",
            std::process::id(),
            NEXT_NAMESPACE.fetch_add(1, Ordering::Relaxed)
        );
        let mut command = Command::new(env!("CARGO_BIN_EXE_velod"));
        if let Some(path) = strategy_dir {
            command.env("VELO_STRATEGY_DIR", path);
        }
        if let Some(path) = indicator_dir {
            command.env("VELO_INDICATOR_DIR", path);
        }
        if environment != Environment::Replay {
            command.arg("--offline");
        }
        let mut child = command
            .env("VELO_IPC_NAMESPACE", &namespace)
            .args(["--environment", environment.as_str()])
            .arg("--shutdown-on-stdin-eof")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = read_stdout(child.stdout.take().unwrap());
        let stderr = lines(child.stderr.take().unwrap());
        let service = Self {
            child,
            namespace,
            environment,
            stdout,
            stderr,
        };
        let ready = service.event("process_ready");
        assert_eq!(ready["kernel_initialized"], true);
        assert_eq!(ready["environment"], environment.as_str());
        service
    }

    fn cli(&self, arguments: &[&str]) -> Output {
        self.cli_command().args(arguments).output().unwrap()
    }

    fn cli_command(&self) -> Command {
        let mut command = cli_command(&self.namespace);
        command.args(["--environment", self.environment.as_str()]);
        command
    }

    fn strategy_runs(&self, expression: &str) -> Vec<Value> {
        let output = self.cli(&[expression]);
        assert!(
            output.status.success(),
            "{expression}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let event = self.event("command_result");
        let result = &event["result"]["exchange"];
        assert_eq!(result["kind"], "strategy_runs", "{event}");
        result["data"].as_array().unwrap().clone()
    }

    fn strategy(&self, expression: &str) -> Value {
        let mut runs = self.strategy_runs(expression);
        assert_eq!(runs.len(), 1, "{expression}: {runs:?}");
        runs.pop().unwrap()
    }

    fn strategy_until(&self, target: &str, condition: impl Fn(&Value) -> bool) -> Value {
        let expression = format!("strat status {target}");
        let deadline = Instant::now() + WAIT;
        loop {
            let run = self.strategy(&expression);
            if condition(&run) {
                return run;
            }
            assert!(
                run["state"] != "faulted" && Instant::now() < deadline,
                "{run}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn event(&self, expected: &str) -> Value {
        let deadline = Instant::now() + WAIT;
        let mut observed = Vec::new();
        loop {
            let line = self
                .stdout
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    panic!(
                        "expected {expected}: {error}; stdout: {observed:?}; stderr: {:?}",
                        self.stderr.try_iter().collect::<Vec<_>>()
                    )
                });
            if let Ok(reply) = serde_json::from_str::<Value>(&line)
                && reply["event"] == expected
            {
                return reply;
            }
            observed.push(line);
        }
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        self.event("process_stopped");
        let status = wait_for_exit(&mut self.child, "velod");
        assert!(status.success(), "velod exited with {status}");
    }
}

fn cli_command(namespace: &str) -> Command {
    let name = format!("velo{}", std::env::consts::EXE_SUFFIX);
    let executable = std::env::var_os("VELO_TEST_CLI")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_BIN_EXE_velod")).with_file_name(name));
    assert!(
        executable.is_file(),
        "build velo-cli before the stage 02 tests"
    );
    let mut command = Command::new(executable);
    command.env("VELO_IPC_NAMESPACE", namespace);
    command.env(
        "VELO_ALIASES_FILE",
        std::env::temp_dir().join(format!("{namespace}-aliases.json")),
    );
    command
}

struct RunningCli(Child);

impl RunningCli {
    fn send(&mut self, expression: &str) {
        let stdin = self.0.stdin.as_mut().unwrap();
        writeln!(stdin, "{expression}").unwrap();
        stdin.flush().unwrap();
    }
}

impl Drop for RunningCli {
    fn drop(&mut self) {
        finish_child(&mut self.0);
    }
}

impl Drop for RunningService {
    fn drop(&mut self) {
        finish_child(&mut self.child);
    }
}

fn wait_for_exit(child: &mut Child, name: &str) -> ExitStatus {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(Instant::now() < deadline, "{name} did not exit");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn finish_child(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = child.kill();
        let _ = child.wait();
    }
}

fn lines(stream: impl Read + Send + 'static) -> Receiver<String> {
    lines_with_pause(stream, None)
}

fn lines_with_pause(
    stream: impl Read + Send + 'static,
    mut resume: Option<Receiver<()>>,
) -> Receiver<String> {
    let (send, receive) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stream).lines().map_while(Result::ok) {
            if send.send(line).is_err() {
                break;
            }
            if let Some(resume) = resume.take()
                && resume.recv().is_err()
            {
                break;
            }
        }
    });
    receive
}
