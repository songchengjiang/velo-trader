//! End-to-end `strategy_wire` v1 transport tests against the real `velo-runner` binary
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
            instrument_id,
            bar_type: Some(bt_1m),
            indicator_bars,
            bar_type_table,
            initial_params: BTreeMap::new(),
            capabilities: std::collections::BTreeSet::new(),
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
async fn strategy_wire_host_capability_negotiation_new_and_legacy_host() {
    use std::collections::BTreeSet;
    use velo_command::strategy::{
        CAPABILITY_SMART_ORDERS, SmartOrderEvent, StrategyExecutionEvent, StrategyQuery,
        StrategyQueryResult, StrategyTrade, StrategyTradeResult, host_default_capabilities,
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

    // Helper to spawn real `velo-runner` strategy-host and perform handshake.
    async fn spawn_runner(
        strategy_path: &std::path::Path,
        ns_suffix: &str,
    ) -> (
        Command,
        tokio::process::Child,
        AsyncWireReader<tokio::io::ReadHalf<velo_command::ipc::LocalConnection>>,
        AsyncWireWriter<tokio::io::WriteHalf<velo_command::ipc::LocalConnection>>,
        BTreeSet<String>,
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
        let child = cmd.spawn().unwrap();
        let mut conn = timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("accept timeout")
            .unwrap();
        let mut got = [0u8; WIRE_TOKEN_BYTES];
        conn.read_exact(&mut got).await.unwrap();
        assert_eq!(got, token);
        let (rh, wh) = tokio::io::split(conn);
        let mut reader = AsyncWireReader::new(rh);
        let writer = AsyncWireWriter::new(wh);
        let ready = reader.read_reply().await.unwrap().expect("Ready");
        let caps = match ready {
            WireReply::Ready { capabilities, .. } => capabilities,
            other => panic!("Expected Ready, got {other:?}"),
        };
        (cmd, child, reader, writer, caps)
    }

    // 1. (old host, new runner): host omits `capabilities` -> runner rejects locally with `unsupported_capability`
    {
        let (_cmd, mut child, mut reader, mut writer, runner_caps) =
            spawn_runner(&strategy_path, "legacy-host").await;
        assert!(
            runner_caps.contains(CAPABILITY_SMART_ORDERS),
            "new runner must advertise smart_orders capability"
        );
        writer
            .write_request(&WireRequest::Start {
                instrument_id,
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: Vec::new(),
                initial_params: BTreeMap::new(),
                capabilities: BTreeSet::new(), // legacy host omits capabilities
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
                100u64.into(),
                101u64.into(),
            )))
            .await
            .unwrap();
        // Runner must NEVER emit any Query/Trade frame for smart orders when capability is absent!
        let reply = reader.read_reply().await.unwrap().expect("Completed");
        match reply {
            WireReply::Completed { logs } => {
                assert!(
                    logs.contains(&"algos_err:unsupported_capability".to_owned()),
                    "logs={logs:?}"
                );
                assert!(
                    logs.contains(&"chase_err:unsupported_capability".to_owned()),
                    "logs={logs:?}"
                );
                assert!(
                    logs.contains(&"swarm_err:unsupported_capability".to_owned()),
                    "logs={logs:?}"
                );
                assert!(
                    logs.contains(&"local_twap_err:unsupported_capability".to_owned()),
                    "logs={logs:?}"
                );
                assert!(
                    logs.contains(&"cancel_algo_err:unsupported_capability".to_owned()),
                    "logs={logs:?}"
                );
            }
            other => panic!("Expected direct Completed with local rejections, got {other:?}"),
        }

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

    // 2. (new host, new runner): both confirm `smart_orders` -> typed Query(Algos), Trade(Chase/Swarm/LocalTwap/CancelAlgo), and SmartOrderUpdated work!
    {
        let (_cmd, mut child, mut reader, mut writer, runner_caps) =
            spawn_runner(&strategy_path, "new-host").await;
        assert!(runner_caps.contains(CAPABILITY_SMART_ORDERS));
        writer
            .write_request(&WireRequest::Start {
                instrument_id,
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: Vec::new(),
                initial_params: BTreeMap::new(),
                capabilities: host_default_capabilities(),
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
