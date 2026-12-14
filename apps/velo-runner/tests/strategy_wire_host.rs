//! End-to-end `strategy_wire` v2 transport tests against the real `velo-runner` binary
//! (`VELO_RUNNER_MODE=strategy-host`), including >128 KiB `OrderBookDeltas` & `QueryResult`
//! payloads over the one-shot local IPC transport.

use std::{
    collections::BTreeMap, env, fs, path::PathBuf, process::Stdio, str::FromStr, time::Duration,
};

use nautilus_model::{
    data::{Bar, BarType, BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity},
};
use serde_json::json;
use tokio::{io::AsyncReadExt as _, process::Command, time::timeout};
use velo_command::{
    ipc::{Endpoint, LocalListener},
    protocol::Environment,
    strategy::{SIMULATED_PENDING_TRADES, STRATEGY_PENDING_TRADES_ENV, StrategyQueryResult},
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST,
        STRATEGY_ENDPOINT_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV, WIRE_TOKEN_BYTES,
        WireReply, WireRequest, build_bar_type_table, encode_token_hex,
    },
};

fn velo_runner_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velo-runner"))
}

#[tokio::test(flavor = "current_thread")]
async fn velo_runner_strategy_host_handles_compact_frames_and_over_128kib_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let strategy_path = dir.path().join("wire_e2e.ts");
    let source = r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
    on_start(ctx) {
        ctx.log("started");
    },
    on_quote(ctx, quote) {
        // Silent on first quote to exercise 8-byte CompletedEmpty fast path;
        // verify query >128KiB and bound instrument_id on second quote.
        if (quote.bid_price === "50001.5") {
            const res = ctx.query.instruments();
            ctx.log("query_len:" + quote.instrument_id + ":" + String(res.blob.length));
        }
    },
    on_trade(ctx, trade) {
        ctx.log("trade:" + trade.trade_id + ":" + trade.price);
    },
    on_book_deltas(ctx, book) {
        ctx.log("deltas:" + String(book.deltas.length));
    },
    on_bar(ctx, bar) {
        ctx.log("bar:" + bar.bar_type + ":" + bar.close);
    },
    on_stop(ctx) {
        ctx.log("stopped");
    },
});
"#;
    fs::write(&strategy_path, source).unwrap();

    let ep_ns = format!("wire-e2e-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Paper, &ep_ns).unwrap();
    let token = [0x42u8; WIRE_TOKEN_BYTES];
    let mut listener = LocalListener::bind(&endpoint).unwrap();

    let mut cmd = Command::new(velo_runner_bin());
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_clear()
        .env(RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST)
        .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
        .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
        .env(STRATEGY_SOURCE_ENV, &strategy_path)
        .env(
            STRATEGY_PENDING_TRADES_ENV,
            SIMULATED_PENDING_TRADES.to_string(),
        )
        .kill_on_drop(true);
    for name in [
        "PATH",
        "SystemRoot",
        "WINDIR",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        #[cfg(unix)]
        "XDG_RUNTIME_DIR",
    ] {
        if let Some(val) = env::var_os(name) {
            cmd.env(name, val);
        }
    }
    #[cfg(windows)]
    cmd.creation_flags(0x0800_0000);
    let mut child = cmd.spawn().unwrap();

    let mut conn = timeout(Duration::from_secs(3), listener.accept())
        .await
        .expect("accept timeout")
        .unwrap();
    drop(listener);

    let mut received_token = [0u8; WIRE_TOKEN_BYTES];
    timeout(Duration::from_secs(3), conn.read_exact(&mut received_token))
        .await
        .expect("token timeout")
        .unwrap();
    assert_eq!(received_token, token);

    tokio::io::AsyncWriteExt::write_all(&mut conn, &velo_command::strategy_wire::PREFACE)
        .await
        .unwrap();
    let (read_half, write_half) = tokio::io::split(conn);
    let mut reader = AsyncWireReader::new(read_half);
    let mut writer = AsyncWireWriter::new(write_half);

    let ready = timeout(Duration::from_secs(4), reader.read_reply())
        .await
        .expect("Ready timeout")
        .unwrap()
        .expect("Ready frame");
    match ready {
        WireReply::Ready { callbacks, .. } => {
            assert!(callbacks.quote);
            assert!(callbacks.trade);
            assert!(callbacks.book_deltas);
            assert!(callbacks.bar);
        }
        other => panic!("Expected Ready, got {other:?}"),
    }

    let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let bt_1m = BarType::from_str("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-MID-EXTERNAL").unwrap();
    let bt_5m = BarType::from_str("BTC-USD-PERP.HYPERLIQUID-5-MINUTE-MID-EXTERNAL").unwrap();
    let mut indicator_bars = BTreeMap::new();
    indicator_bars.insert("5m".into(), bt_5m);
    let bar_type_table = build_bar_type_table(Some(bt_1m), &indicator_bars);

    // 1. Start
    writer
        .write_request(&WireRequest::Start {
            session: velo_command::strategy_wire::Session::all(instrument_id),
            bar_type: Some(bt_1m),
            indicator_bars,
            bar_type_table,
            initial_params: BTreeMap::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed {
            logs: vec!["started".into()],
        })
    );

    // 2. Quote #1 -> silent (CompletedEmpty)
    writer
        .write_request(&WireRequest::Quote(QuoteTick::new(
            instrument_id,
            Price::from("50000.0"),
            Price::from("50000.5"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            100u64.into(),
            101u64.into(),
        )))
        .await
        .unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed { logs: Vec::new() })
    );

    // 3. Quote #2 -> triggers >128 KiB QueryResult roundtrip
    writer
        .write_request(&WireRequest::Quote(QuoteTick::new(
            instrument_id,
            Price::from("50001.5"),
            Price::from("50002.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            200u64.into(),
            201u64.into(),
        )))
        .await
        .unwrap();
    let query_id = match reader.read_reply().await.unwrap() {
        Some(WireReply::Query { id, .. }) => id,
        other => panic!("Expected Query, got {other:?}"),
    };
    let big_blob = "A".repeat(160 * 1024);
    writer
        .write_request(&WireRequest::QueryResult {
            id: query_id,
            result: StrategyQueryResult::Ok {
                data: json!({ "blob": big_blob }),
            },
        })
        .await
        .unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed {
            logs: vec![format!("query_len:{instrument_id}:{}", 160 * 1024)],
        })
    );

    // 4. TradeTick
    writer
        .write_request(&WireRequest::TradeTick(TradeTick::new(
            instrument_id,
            Price::from("50001.25"),
            Quantity::from("0.50"),
            AggressorSide::Buy,
            TradeId::new("TRD-999"),
            300u64.into(),
            301u64.into(),
        )))
        .await
        .unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed {
            logs: vec!["trade:TRD-999:50001.25".into()],
        })
    );

    // 5. Large OrderBookDeltas (> 128 KiB: 2,500 deltas * 69B + 29B = 172,529 bytes)
    let mut deltas = Vec::with_capacity(2_500);
    deltas.push(OrderBookDelta::clear(
        instrument_id,
        1,
        400u64.into(),
        401u64.into(),
    ));
    for i in 1..2_500u64 {
        deltas.push(OrderBookDelta::new(
            instrument_id,
            BookAction::Add,
            BookOrder::new(
                if i % 2 == 0 {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                },
                Price::from("50000.0"),
                Quantity::from("1.0"),
                i,
            ),
            if i == 2_499 {
                RecordFlag::F_LAST as u8
            } else {
                0
            },
            i + 1,
            400u64.into(),
            401u64.into(),
        ));
    }
    let big_book = OrderBookDeltas::new(instrument_id, deltas);
    writer
        .write_request(&WireRequest::BookDeltas(Box::new(big_book)))
        .await
        .unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed {
            logs: vec!["deltas:2500".into()],
        })
    );

    // 6. Bar using bar_type_table index 0 (bt_1m)
    writer
        .write_request(&WireRequest::Bar(Bar::new(
            bt_1m,
            Price::from("50000.0"),
            Price::from("50100.0"),
            Price::from("49900.0"),
            Price::from("50050.5"),
            Quantity::from("10.0"),
            500u64.into(),
            501u64.into(),
        )))
        .await
        .unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed {
            logs: vec![format!("bar:{bt_1m}:50050.5")],
        })
    );

    // 7. Stop + FinishStop
    writer.write_request(&WireRequest::Stop).await.unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed {
            logs: vec!["stopped".into()],
        })
    );
    writer
        .write_request(&WireRequest::FinishStop)
        .await
        .unwrap();
    assert_eq!(
        reader.read_reply().await.unwrap(),
        Some(WireReply::Completed { logs: Vec::new() })
    );

    let exit = timeout(Duration::from_secs(3), child.wait())
        .await
        .expect("child exit timeout")
        .unwrap();
    assert!(exit.success());
}

#[tokio::test]
async fn strategy_wire_host_rejects_v1_before_ready_and_runs_v2() {
    use velo_command::strategy::{
        SmartOrderEvent, StrategyExecutionEvent, StrategyQuery, StrategyQueryResult, StrategyTrade,
        StrategyTradeResult,
    };

    let tmp = tempfile::tempdir().unwrap();
    let strategy_path = tmp.path().join("smart_cap_probe.ts");
    std::fs::write(
        &strategy_path,
        r#"
export default {
  on_start(_ctx: any) {},
  on_smart_order_event(ctx: any, ev: any) {
    ctx.log(`so:${ev.parent.parent_id}:${ev.parent.status}`);
  },
  on_quote(ctx: any) {
    try {
      const algos = ctx.query.algos();
      ctx.log(`algos_ok:${algos.length}`);
    } catch (err: any) {
      ctx.log(`algos_err:${err?.code ?? "unknown"}`);
    }
    const cases = [
      ["chase", () => ctx.trade.chase({ side: "buy", amount: "0.01", target: "50100" })],
      ["swarm", () => ctx.trade.swarm({ side: "buy", amount: "0.02", slices: 2, duration_ms: 1000 })],
      ["local_twap", () => ctx.trade.localTwap({ side: "buy", amount: "0.02", slices: 2, duration_ms: 1000 })],
      ["cancel_algo", () => ctx.trade.cancelAlgo({ parent_id: "ALGO-1" })],
    ] as const;
    for (const [name, fn] of cases) {
      const p = fn();
      p.then(
        () => ctx.log(`${name}_ok`),
        (err: any) => ctx.log(`${name}_err:${err?.code ?? "unknown"}`),
      );
    }
  },
};
"#,
    )
    .unwrap();

    let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

    let (_, mut old, mut old_reader, _old_writer) =
        spawn_runner(&strategy_path, "legacy-host").await;
    assert!(
        !timeout(Duration::from_secs(5), old.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(!matches!(old_reader.read_reply().await, Ok(Some(_))));
    {
        let (_, mut child, mut reader, mut writer) = spawn_runner(&strategy_path, "new-host").await;
        assert!(matches!(
            reader.read_reply().await,
            Ok(Some(WireReply::Ready { .. }))
        ));
        writer
            .write_request(&WireRequest::Start {
                session: velo_command::strategy_wire::Session::all(instrument_id),
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: Vec::new(),
                initial_params: BTreeMap::new(),
            })
            .await
            .unwrap();
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );

        writer
            .write_request(&WireRequest::Quote(QuoteTick::new(
                instrument_id,
                Price::from("50000.0"),
                Price::from("50001.0"),
                Quantity::from("1.0"),
                Quantity::from("1.0"),
                200u64.into(),
                201u64.into(),
            )))
            .await
            .unwrap();

        let mut seen_algos_query = false;
        let mut trade_ids = Vec::new();
        let mut seen_kinds = Vec::new();
        let logs = loop {
            match reader.read_reply().await.unwrap().expect("reply") {
                WireReply::Query { id, query } => {
                    assert!(matches!(query, StrategyQuery::Algos { .. }));
                    seen_algos_query = true;
                    writer
                        .write_request(&WireRequest::QueryResult {
                            id,
                            result: StrategyQueryResult::Ok {
                                data: serde_json::json!([]),
                            },
                        })
                        .await
                        .unwrap();
                }
                WireReply::Trade { id, trade, .. } => {
                    trade_ids.push(id);
                    match trade {
                        StrategyTrade::Chase { .. } => seen_kinds.push("chase"),
                        StrategyTrade::Swarm { .. } => seen_kinds.push("swarm"),
                        StrategyTrade::LocalTwap { .. } => seen_kinds.push("local_twap"),
                        StrategyTrade::CancelAlgo { .. } => seen_kinds.push("cancel_algo"),
                        other => panic!("unexpected trade: {other:?}"),
                    }
                }
                WireReply::Completed { logs } => break logs,
                other => panic!("unexpected reply: {other:?}"),
            }
        };
        assert!(seen_algos_query);
        assert_eq!(
            seen_kinds,
            vec!["chase", "swarm", "local_twap", "cancel_algo"]
        );
        assert!(logs.contains(&"algos_ok:0".to_owned()), "logs={logs:?}");

        let mut settle_logs = Vec::new();
        for id in trade_ids {
            writer
                .write_request(&WireRequest::TradeResult {
                    id,
                    result: StrategyTradeResult::Ok {
                        data: serde_json::json!({ "ok": true }),
                        dependency_succeeded: true,
                    },
                })
                .await
                .unwrap();
            match reader.read_reply().await.unwrap().expect("Completed") {
                WireReply::Completed { logs } => settle_logs.extend(logs),
                other => panic!("expected Completed, got {other:?}"),
            }
        }
        assert!(settle_logs.contains(&"chase_ok".to_owned()));
        assert!(settle_logs.contains(&"swarm_ok".to_owned()));
        assert!(settle_logs.contains(&"local_twap_ok".to_owned()));
        assert!(settle_logs.contains(&"cancel_algo_ok".to_owned()));

        // Deliver a typed SmartOrderUpdated event -> reaches on_smart_order_event!
        let summary = velo_command::protocol::SmartOrderSummary {
            parent_id: "ALGO-99".to_owned(),
            kind: "chase".to_owned(),
            account_id: "ACC-1".to_owned(),
            instrument_id: instrument_id.to_string(),
            side: OrderSide::Buy,
            reduce_only: false,
            status: "active".to_owned(),
            total_qty: rust_decimal::Decimal::ONE,
            filled_qty: rust_decimal::Decimal::ZERO,
            remaining_qty: rust_decimal::Decimal::ONE,
            slice_index: 0,
            total_slices: None,
            price_bound: None,
            deadline_ms: None,
            active_child_id: None,
            seed: 1,
            owner_epoch: 1,
            run_epoch: 1,
            owner_strategy_id: Some("VELO-STRAT-probe".to_owned()),
            created_at_ms: 100,
            updated_at_ms: 100,
            last_error: None,
        };
        writer
            .write_request(&WireRequest::Execution(Box::new(
                StrategyExecutionEvent::SmartOrderUpdated(Box::new(SmartOrderEvent {
                    strategy_id: nautilus_model::identifiers::StrategyId::from("VELO-STRAT-probe"),
                    instrument_id,
                    parent: summary,
                })),
            )))
            .await
            .unwrap();
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed {
                logs: vec!["so:ALGO-99:active".to_owned()],
            })
        );

        writer.write_request(&WireRequest::Stop).await.unwrap();
        let _ = reader.read_reply().await.unwrap();
        writer
            .write_request(&WireRequest::FinishStop)
            .await
            .unwrap();
        let _ = reader.read_reply().await.unwrap();
        assert!(
            timeout(Duration::from_secs(3), child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

// Helper to spawn real `velo-runner` strategy-host and perform handshake.
async fn spawn_runner(
    strategy_path: &std::path::Path,
    ns_suffix: &str,
) -> (
    Command,
    tokio::process::Child,
    AsyncWireReader<tokio::io::ReadHalf<velo_command::ipc::LocalConnection>>,
    AsyncWireWriter<tokio::io::WriteHalf<velo_command::ipc::LocalConnection>>,
) {
    let ep = Endpoint::with_namespace(
        velo_command::protocol::Environment::Paper,
        &format!("wire-cap-{ns_suffix}-{}", std::process::id()),
    )
    .unwrap();
    let mut listener = LocalListener::bind(&ep).unwrap();
    let token = [0x5Au8; WIRE_TOKEN_BYTES];
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_velo-runner"));
    cmd.env(RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST)
        .env(STRATEGY_ENDPOINT_ENV, ep.name())
        .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
        .env(STRATEGY_SOURCE_ENV, strategy_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    cmd.creation_flags(0x0800_0000);
    let child = cmd.kill_on_drop(true).spawn().unwrap();
    let mut conn = timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("accept timeout")
        .unwrap();
    let mut got = [0u8; WIRE_TOKEN_BYTES];
    conn.read_exact(&mut got).await.unwrap();
    assert_eq!(got, token);
    let version = if ns_suffix == "legacy-host" { 1 } else { 2 };
    tokio::io::AsyncWriteExt::write_all(&mut conn, &[0x56, version])
        .await
        .unwrap();
    let (rh, wh) = tokio::io::split(conn);
    (
        cmd,
        child,
        AsyncWireReader::new(rh),
        AsyncWireWriter::new(wh),
    )
}

#[tokio::test]
async fn subprocess_ignores_previous_session_receipt_when_id_is_reused() {
    use tokio::io::AsyncWriteExt as _;
    use velo_command::{
        strategy::StrategyTradeResult,
        strategy_wire::{Session, encode_request_frame},
    };
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("restart.ts");
    fs::write(
        &path,
        r#"export default {
        on_start(ctx) {
            ctx.trade.market({side:"BUY", amount:"1"}).then(n => ctx.log("receipt:"+n));
        }
    }"#,
    )
    .unwrap();
    let mut old_frame = Vec::new();
    for session_id in [1, 2] {
        let (_, mut child, mut reader, mut writer) =
            spawn_runner(&path, &format!("restart-{session_id}")).await;
        assert!(matches!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Ready { .. })
        ));
        let mut session = Session::all("BTC-USD-PERP.HYPERLIQUID".into());
        session.session_id = session_id;
        writer
            .write_request(&WireRequest::Start {
                session,
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: vec![],
                initial_params: BTreeMap::new(),
            })
            .await
            .unwrap();
        assert!(matches!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Trade { id: 1, .. })
        ));
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: vec![] })
        );
        let result = |n: i32| WireRequest::TradeResult {
            id: 1,
            result: StrategyTradeResult::Ok {
                data: n.into(),
                dependency_succeeded: true,
            },
        };
        if session_id == 1 {
            encode_request_frame(&mut old_frame, &result(42), writer.context_mut()).unwrap();
            child.kill().await.unwrap();
            continue;
        }
        // Simulate a delayed old frame just before the current settlement.
        let mut valid = Vec::new();
        encode_request_frame(&mut valid, &result(43), writer.context_mut()).unwrap();
        let mut pipe = writer.into_inner();
        pipe.write_all(&old_frame).await.unwrap();
        pipe.write_all(&valid).await.unwrap();
        pipe.flush().await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(5), reader.read_reply())
                .await
                .unwrap()
                .unwrap(),
            Some(WireReply::Completed {
                logs: vec!["receipt:43".to_owned()]
            })
        );
        drop(pipe);
        child.kill().await.unwrap();
    }
}

#[tokio::test]
async fn indicator_aliases_are_validated_before_ready() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("aliases.ts");
    let duplicate =
        r#"{ avg:{kind:"ema",input:"quote",period:2}, avg:{kind:"ema",input:"trade",period:3} }"#;
    let good = r#"{ avg:{kind:"ema",input:"quote",period:2} }"#;
    let cases = [
        (
            format!("const indicators={duplicate}; export default {{ indicators }};"),
            false,
        ),
        (
            format!("const defs={duplicate}; export default {{ indicators:defs }};"),
            false,
        ),
        (format!("export default {{indicators:{duplicate}}};"), false),
        (
            format!("const indicators={good}; export default {{ indicators }};"),
            true,
        ),
        (
            format!("const indicators={duplicate}; export default {{ indicators:{good} }};"),
            true,
        ),
        (
            format!(
                "const defs={duplicate} as const; const indicators=defs; export default {{ indicators }};"
            ),
            false,
        ),
        (
            format!("const defs={good}; export default {{ indicators: defs }};"),
            true,
        ),
        (
            format!(
                "const defs={duplicate}; function make() {{ const defs={good}; return {{indicators:defs}}; }} export default make();"
            ),
            true,
        ),
        (
            format!(r#"const names={{"":"fallback",trend:"up"}};const ui={{indicators:names}};
                export default {{indicators:{good},on_start(ctx){{ctx.log(ui.indicators[""]);}}}};"#),
            true,
        ),
        (
            format!(r#"const indicators={good};
                function label(){{ const indicators={{"":"none",x:"x"}};return {{indicators}}; }}
                export default {{indicators,on_start(ctx){{ctx.log(label().indicators[""]);}}}};"#),
            true,
        ),
        (
            format!("const indicators={good};function run(){{const indicators={duplicate};return {{indicators}};}} export default run();"),
            false,
        ),
        (
            format!("const defs={good};function run(){{const defs={duplicate};return {{indicators:defs}};}} export default run();"),
            false,
        ),
        (
            format!("const defs={duplicate};const build=()=>({{indicators:defs}});export default build();"),
            false,
        ),
        (
            format!("const strategy={{indicators:{duplicate}}};export {{strategy as default}};"),
            false,
        ),
        (
            format!(r#"import {{VeloStrategy as make}} from "@velo/strategy-sdk";
                const strategy = make({{indicators:{duplicate}}}); export default strategy;"#),
            false,
        ),
        (
            format!(r#"import * as sdk from "@velo/strategy-sdk";
                export default sdk.VeloStrategy({{indicators:{duplicate}}});"#),
            false,
        ),
        (
            r#"const indicators={"":{kind:"ema",input:"quote",period:2}};export default {indicators};"#.into(),
            false,
        ),
    ];
    for (i, (source, valid)) in cases.into_iter().enumerate() {
        fs::write(&path, source).unwrap();
        let (_, mut child, mut reader, mut writer) =
            spawn_runner(&path, &format!("aliases-{i}")).await;
        let reply = timeout(Duration::from_secs(5), reader.read_reply())
            .await
            .unwrap()
            .unwrap();
        if valid {
            assert!(
                matches!(&reply, Some(WireReply::Ready { indicators, .. }) if indicators.inputs.quote && !indicators.inputs.trade),
                "{i} {reply:?}"
            );
            writer
                .write_request(&WireRequest::Start {
                    session: velo_command::strategy_wire::Session::all(
                        "BTC-USD-PERP.HYPERLIQUID".into(),
                    ),
                    bar_type: None,
                    indicator_bars: BTreeMap::new(),
                    bar_type_table: vec![],
                    initial_params: BTreeMap::new(),
                })
                .await
                .unwrap();
            let started = timeout(Duration::from_secs(5), reader.read_reply())
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(started, Some(WireReply::Completed { .. })),
                "{i} {started:?}"
            );
        } else {
            assert!(
                matches!(reply,Some(WireReply::Failed{ref message}) if message.contains("Duplicate or empty indicator alias")),
                "{i} {reply:?}"
            );
        }
        let _ = child.kill().await;
    }
}
