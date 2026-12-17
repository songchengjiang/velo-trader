use std::{
    collections::{BTreeMap, HashMap},
    env,
    ffi::OsString,
    io::{self, Write as _},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant as StdInstant},
};

use nautilus_model::{
    data::Bar,
    identifiers::{InstrumentId, StrategyId},
    types::{Price, Quantity},
};
use tokio::time::timeout;
use velo_command::{
    ipc::{Endpoint, LocalListener, connect_sync},
    protocol::Environment,
    strategy::{
        SIMULATED_PENDING_TRADES, StrategyIndicatorSubscriptions, StrategyMarketCallbacks,
        StrategyTrade,
    },
    strategy_wire::{
        STRATEGY_ENDPOINT_ENV, STRATEGY_TOKEN_ENV, SyncWireReader, SyncWireWriter,
        WIRE_TOKEN_BYTES, WireReply, WireRequest, decode_token_hex,
    },
};
use velod::bridge::MarketMailbox;

use super::{
    CALLBACK_TIMEOUT, SupervisorBackend,
    execution::{dispatch_strategy_trade_fire_and_forget, offline_paper_fixture_default_quote},
    process::{
        build_strategy_host_command, collect_whitelisted_host_env, complete_host_handshake,
        generate_wire_token, next_strategy_endpoint,
    },
    registry::check_run_epoch,
};

#[test]
fn live_market_mailbox_conflates_quotes_and_preserves_bars() {
    let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let bar = Bar::new(
        nautilus_model::data::BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"),
        Price::from("50000.0"),
        Price::from("50001.0"),
        Price::from("49999.0"),
        Price::from("50000.0"),
        Quantity::from("0.001"),
        60_000_000_000u64.into(),
        60_000_000_000u64.into(),
    );
    let quote = offline_paper_fixture_default_quote(instrument);
    let mailbox = MarketMailbox::new(vec![instrument]);
    assert!(!mailbox.push_quote(quote));
    assert!(mailbox.push_quote(quote));
    assert!(!mailbox.push_bar(bar));

    let mut batch = velo_command::strategy_wire::StepBatch::default();
    assert!(mailbox.drain_into_batch(&mut batch));
    assert_eq!(batch.quotes, vec![quote]);
    assert_eq!(batch.bars, vec![bar]);
    assert_eq!(mailbox.conflated_quotes.load(Ordering::Relaxed), 1);
}

#[test]
fn host_env_whitelist_preserves_xdg_runtime_dir_on_unix_and_drops_secrets() {
    let mut fake_parent = HashMap::<&str, OsString>::new();
    fake_parent.insert("PATH", OsString::from("/usr/bin"));
    fake_parent.insert("XDG_RUNTIME_DIR", OsString::from("/run/user/1000/custom"));
    fake_parent.insert("LD_LIBRARY_PATH", OsString::from("/opt/lib"));
    fake_parent.insert("HYPERLIQUID_PRIVATE_KEY", OsString::from("0xdeadbeef"));
    fake_parent.insert("AWS_SECRET_ACCESS_KEY", OsString::from("secret"));

    let unix_env = collect_whitelisted_host_env(|k| fake_parent.get(k).cloned(), true);
    assert!(unix_env.iter().any(|(k, v)| {
        *k == "XDG_RUNTIME_DIR" && v == &OsString::from("/run/user/1000/custom")
    }));
    assert!(unix_env.iter().any(|(k, _)| *k == "PATH"));
    assert!(unix_env.iter().any(|(k, _)| *k == "LD_LIBRARY_PATH"));
    assert!(
        !unix_env
            .iter()
            .any(|(k, _)| *k == "HYPERLIQUID_PRIVATE_KEY")
    );
    assert!(!unix_env.iter().any(|(k, _)| *k == "AWS_SECRET_ACCESS_KEY"));

    let win_env = collect_whitelisted_host_env(|k| fake_parent.get(k).cloned(), false);
    assert!(!win_env.iter().any(|(k, _)| *k == "XDG_RUNTIME_DIR"));
}

#[test]
#[ignore]
fn child_exit_immediately_helper() {
    std::process::exit(42);
}

#[test]
#[ignore]
fn child_wrong_token_helper() {
    let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
    let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
    let mut stream = connect_sync(&ep).expect("connect_sync");
    let bad_token = [0xEEu8; WIRE_TOKEN_BYTES];
    let _ = stream.write_all(&bad_token);
    let _ = stream.flush();
    std::thread::sleep(Duration::from_secs(5));
}

#[test]
#[ignore]
fn child_stdout_noise_helper() {
    println!("RAW STDOUT GARBAGE BEFORE CONNECT 1234567890");
    let _ = io::stdout().flush();

    let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
    let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token env");
    let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
    let token = decode_token_hex(&token_hex).expect("valid token hex");

    let mut stream = connect_sync(&ep).expect("connect_sync");
    stream.write_all(&token).expect("write token");
    stream.flush().expect("flush token");

    println!("RAW STDOUT GARBAGE AFTER TOKEN");
    let _ = io::stdout().flush();

    let write_stream = stream.try_clone().expect("try_clone");
    let mut preface = [0; 2];
    std::io::Read::read_exact(&mut stream, &mut preface).unwrap();
    assert_eq!(preface, velo_command::strategy_wire::PREFACE);
    let mut reader = SyncWireReader::new(stream);
    let mut writer = SyncWireWriter::new(write_stream);

    writer
        .write_reply(&WireReply::Ready {
            callbacks: StrategyMarketCallbacks {
                quote: true,
                ..Default::default()
            },
            indicators: StrategyIndicatorSubscriptions::default(),
            execution_callbacks: false,
            param_schema: BTreeMap::new(),
            initial_params: BTreeMap::new(),
        })
        .expect("send Ready");

    println!("RAW STDOUT GARBAGE AFTER READY");
    let _ = io::stdout().flush();

    assert!(matches!(
        reader.read_request().expect("read Start"),
        Some(WireRequest::Start { .. })
    ));
    writer.sync_context(reader.context());
    writer
        .write_reply(&WireReply::StepDone {
            trades: Vec::new(),
            logs: Vec::new(),
        })
        .expect("send StepDone");

    assert_eq!(
        reader.read_request().expect("read Stop"),
        Some(WireRequest::Stop)
    );
    writer
        .write_reply(&WireReply::StepDone {
            trades: Vec::new(),
            logs: vec!["clean-stop".into()],
        })
        .expect("send StepDone with logs");

    assert_eq!(
        reader.read_request().expect("read FinishStop"),
        Some(WireRequest::FinishStop)
    );
    writer
        .write_reply(&WireReply::StepDone {
            trades: Vec::new(),
            logs: Vec::new(),
        })
        .expect("send final StepDone");
}

#[tokio::test(flavor = "current_thread")]
async fn early_child_crash_fails_fast_without_waiting_for_handshake_timeout() {
    let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
    let token = generate_wire_token();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let exe = env::current_exe().unwrap();

    let mut cmd = build_strategy_host_command(
        &exe,
        Path::new("unused.ts"),
        None,
        SIMULATED_PENDING_TRADES,
        &endpoint,
        &token,
    );
    cmd.args([
        "--exact",
        "strategy_supervisor::tests::child_exit_immediately_helper",
        "--ignored",
    ]);
    let child = cmd.spawn().unwrap();

    let started = StdInstant::now();
    let err = match complete_host_handshake(child, listener, token, None).await {
        Ok(_) => panic!("early crashing child must fail handshake"),
        Err(err) => err,
    };
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "expected fast failure on early crash, took {elapsed:?}: {err}"
    );
    assert!(
        err.to_string().contains("exited during startup"),
        "unexpected error message: {err}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wrong_token_is_rejected_immediately_and_child_is_killed() {
    let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
    let token = [0x11u8; WIRE_TOKEN_BYTES];
    let listener = LocalListener::bind(&endpoint).unwrap();
    let exe = env::current_exe().unwrap();

    let mut cmd = build_strategy_host_command(
        &exe,
        Path::new("unused.ts"),
        None,
        SIMULATED_PENDING_TRADES,
        &endpoint,
        &token,
    );
    cmd.args([
        "--exact",
        "strategy_supervisor::tests::child_wrong_token_helper",
        "--ignored",
    ]);
    let child = cmd.spawn().unwrap();

    let started = StdInstant::now();
    let err = match complete_host_handshake(child, listener, token, None).await {
        Ok(_) => panic!("wrong token must be rejected"),
        Err(err) => err,
    };
    let elapsed = started.elapsed();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert!(
        elapsed < Duration::from_secs(2),
        "expected immediate token rejection, took {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn child_stdout_noise_does_not_corrupt_strategy_wire_frames() {
    let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
    let token = generate_wire_token();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let exe = env::current_exe().unwrap();

    let mut cmd = build_strategy_host_command(
        &exe,
        Path::new("unused.ts"),
        None,
        SIMULATED_PENDING_TRADES,
        &endpoint,
        &token,
    );
    cmd.args([
        "--exact",
        "strategy_supervisor::tests::child_stdout_noise_helper",
        "--ignored",
        "--nocapture",
    ]);
    let child = cmd.spawn().unwrap();

    let mut hs = complete_host_handshake(child, listener, token, None)
        .await
        .expect("handshake should succeed despite child stdout noise");
    assert!(hs.callbacks.quote);

    let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    hs.writer
        .write_request(&WireRequest::Start {
            session: velo_command::strategy_wire::Session::all(instrument_id),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: Vec::new(),
            initial_params: BTreeMap::new(),
        })
        .await
        .unwrap();
    hs.reader.sync_context(hs.writer.context());
    assert_eq!(
        hs.reader.read_reply().await.unwrap(),
        Some(WireReply::StepDone {
            trades: Vec::new(),
            logs: Vec::new(),
        })
    );

    hs.writer.write_request(&WireRequest::Stop).await.unwrap();
    assert_eq!(
        hs.reader.read_reply().await.unwrap(),
        Some(WireReply::StepDone {
            trades: Vec::new(),
            logs: vec!["clean-stop".into()],
        })
    );

    hs.writer
        .write_request(&WireRequest::FinishStop)
        .await
        .unwrap();
    assert_eq!(
        hs.reader.read_reply().await.unwrap(),
        Some(WireReply::StepDone {
            trades: Vec::new(),
            logs: Vec::new(),
        })
    );
    let status = timeout(CALLBACK_TIMEOUT, hs.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
}

#[test]
fn stale_run_epoch_trade_intent_is_deterministically_rejected() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let gate = AtomicU64::new(1);
        assert!(check_run_epoch(1, &gate).is_ok());

        gate.store(2, Ordering::Release);
        let err = check_run_epoch(1, &gate).unwrap_err();
        assert_eq!(err.code, "stale_run_epoch");
        assert!(err.message.contains("stale run_epoch 1"), "{}", err.message);

        let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        );
        let trade = StrategyTrade::Market {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            side: nautilus_model::enums::OrderSide::Buy,
            amount: "0.01".into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: Some("S1-1".into()),
        };
        let action = velo_command::strategy_wire::WireTradeAction {
            cloid: "S1-1".into(),
            trade,
        };
        let (_, err) = dispatch_strategy_trade_fire_and_forget(
            &SupervisorBackend::OfflinePaperFixture,
            StrategyId::from("VELO-STRAT-STALE"),
            std::slice::from_ref(&inst),
            None,
            &action,
            &HashMap::new(),
            1,
            &gate,
        )
        .unwrap_err();
        assert_eq!(err.code, "stale_run_epoch");
    });
}
