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
    if let Some(explicit) = env::var_os("VELO_RUNNER") {
        let p = PathBuf::from(explicit);
        if p.is_file() {
            return p;
        }
    }
    let velod = PathBuf::from(env!("CARGO_BIN_EXE_velod"));
    let runner = velod.with_file_name(format!("velo-runner{}", env::consts::EXE_SUFFIX));
    assert!(
        runner.is_file(),
        "Expected {} to exist. Run `cargo build --locked --workspace --bins` before integration tests.",
        runner.display()
    );
    runner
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
