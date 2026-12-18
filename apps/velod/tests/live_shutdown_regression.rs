//! Regression tests for clean `LiveNodeHost` and `velod` shutdown after failed live startup.

use std::{
    process::{Command, Stdio},
    rc::Rc,
    sync::Mutex,
    time::Duration,
};

use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    msgbus::{self, switchboard::MessagingSwitchboard},
};
use nautilus_model::{
    identifiers::{AccountId, TraderId},
    types::Money,
};
use tempfile::tempdir;
use tokio::{runtime::Builder, task::LocalSet};
use velo_venues::{HyperliquidAdapter, HyperliquidLiveOptions, VenueCredentials, VenueEnvironment};
use velod::{
    live_host::{LiveNodeHost, LiveNodeHostConfig},
    manual_desk::{MANUAL_DESK_STRATEGY_ID, VeloManualDesk},
};

static LIVE_NODE_TEST_LOCK: Mutex<()> = Mutex::new(());

fn test_credentials() -> VenueCredentials {
    VenueCredentials {
        api_key: None,
        api_secret: format!("0x{}", "1".repeat(64)),
        account_address: Some("0x0000000000000000000000000000000000000001".to_owned()),
        vault_address: None,
    }
}

#[test]
fn live_node_host_disposes_tls_references_on_drop_and_startup_timeout() {
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let venue = HyperliquidAdapter::venue_id();
    let account_id = AccountId::from(format!("{venue}-001").as_str());
    let manual_key = ustr::Ustr::from(MANUAL_DESK_STRATEGY_ID);

    // 1. Dropping LiveNodeHost without running must dispose LiveNode and release Cache.
    {
        let dir = tempdir().expect("tempdir");
        let cfg = LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-TESTNET"),
            venue,
            venue_env: VenueEnvironment::Testnet,
            account_id,
            credentials: Some(test_credentials()),
            live_options: HyperliquidLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(account_id),
                connect_execution: true,
                base_url_http: Some("http://127.0.0.1:1".to_owned()),
                base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
                ..HyperliquidLiveOptions::default()
            },
            risk_config_store: Some(velo_storage::RiskConfigStore::new(
                dir.path().join("risk.json"),
            )),
            audit_log: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };
        let host = LiveNodeHost::build(cfg).expect("build LiveNodeHost");
        let weak_cache = Rc::downgrade(&host.ctx.node.cache);
        drop(host);

        assert!(weak_cache.upgrade().is_none());
        assert!(try_get_actor_unchecked::<VeloManualDesk>(&manual_key).is_none());
    }

    // 2. Startup timeout during run_hosted must dispose cleanly.
    {
        let dir = tempdir().expect("tempdir");
        let cfg = LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-TESTNET"),
            venue,
            venue_env: VenueEnvironment::Testnet,
            account_id,
            credentials: Some(test_credentials()),
            live_options: HyperliquidLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(account_id),
                connect_execution: true,
                base_url_http: Some("http://127.0.0.1:1".to_owned()),
                base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
                ..HyperliquidLiveOptions::default()
            },
            risk_config_store: Some(velo_storage::RiskConfigStore::new(
                dir.path().join("risk.json"),
            )),
            audit_log: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };

        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        let weak_cache = rt.block_on(local.run_until(async {
            let host = LiveNodeHost::build_async(cfg)
                .await
                .expect("build LiveNodeHost");
            let weak_cache = Rc::downgrade(&host.ctx.node.cache);
            let res = host
                .run_hosted(|ctx| async move {
                    ctx.wait_until_running(Duration::from_millis(150)).await
                })
                .await;
            assert!(res.is_err(), "expected startup timeout error, got {res:?}");
            weak_cache
        }));
        drop(local);
        drop(rt);

        assert!(weak_cache.upgrade().is_none());
        assert!(try_get_actor_unchecked::<VeloManualDesk>(&manual_key).is_none());
    }

    // 3. Paper mode live-data startup timeout must also dispose cleanly.
    {
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        let weak_cache = rt.block_on(local.run_until(async {
            let host = LiveNodeHost::build_paper_with_rates(
                TraderId::from("TRADER-PAPER"),
                venue,
                Money::from("100000 USDC"),
                false,
                Some(HyperliquidLiveOptions {
                    environment: VenueEnvironment::Paper,
                    connect_execution: false,
                    base_url_http: Some("http://127.0.0.1:1".to_owned()),
                    base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
                    ..HyperliquidLiveOptions::default()
                }),
                None,
                None,
                None,
                None,
            )
            .expect("build paper LiveNodeHost");
            let weak_cache = Rc::downgrade(&host.ctx.node.cache);
            let res = host
                .run_hosted(|ctx| async move {
                    ctx.wait_until_running(Duration::from_millis(150)).await
                })
                .await;
            assert!(res.is_err(), "expected paper startup timeout error");
            weak_cache
        }));
        drop(local);
        drop(rt);

        assert!(weak_cache.upgrade().is_none());
        assert!(try_get_actor_unchecked::<VeloManualDesk>(&manual_key).is_none());
    }
}

#[test]
fn build_info_reports_the_compiled_policy_without_starting_a_service() {
    let root = tempdir().unwrap();
    let expected = velo_venues::HYPERLIQUID_LOOPBACK_ONLY;
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_velod"));
    cmd.arg("--build-info")
        .current_dir(root.path())
        .env("VELO_DATA_DIR", root.path())
        .env("VELO_IPC_NAMESPACE", "invalid namespace");
    if expected {
        cmd.env_remove("VELO_CI_LOOPBACK_ONLY");
    } else {
        cmd.env("VELO_CI_LOOPBACK_ONLY", "1");
    }
    let output = cmd.output().unwrap();
    assert!(output.status.success());
    let info: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(info["hyperliquid_loopback_only"], expected);
    assert_eq!(info["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(root.path().read_dir().unwrap().count(), 0);
}

#[test]
fn velod_testnet_readonly_startup_timeout_exits_with_code_1_without_abort() {
    let root = tempdir().expect("tempdir");
    let cwd = root.path().join("cwd");
    let data_dir = root.path().join("data");
    std::fs::create_dir_all(&cwd).expect("create cwd");
    std::fs::create_dir_all(&data_dir).expect("create data_dir");

    let namespace = format!("timeout-repro-{}", std::process::id());
    let output = Command::new(env!("CARGO_BIN_EXE_velod"))
        .args(["--environment", "testnet"])
        .current_dir(&cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("VELO_DATA_DIR", &data_dir)
        .env("VELO_IPC_NAMESPACE", &namespace)
        .env("HTTPS_PROXY", "http://127.0.0.1:1")
        .env("ALL_PROXY", "http://127.0.0.1:1")
        .env("NO_PROXY", "")
        .output()
        .expect("spawn velod");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "stderr:\n{stderr}");
    assert!(
        stderr.contains("velod [testnet_execution_init_failed]:"),
        "expected testnet_execution_init_failed diagnostic, got stderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("panicked at")
            && !stderr.contains("threads should not terminate unexpectedly")
            && !stderr.contains("lifecycle.rs"),
        "unexpected panic in stderr:\n{stderr}"
    );
}

#[test]
fn rejected_second_live_node_build_preserves_existing_host_message_bus() {
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let venue = HyperliquidAdapter::venue_id();
    let account_id = AccountId::from(format!("{venue}-001").as_str());
    let data_process_endpoint = MessagingSwitchboard::data_engine_process();

    let make_live_cfg = || LiveNodeHostConfig {
        trader_id: TraderId::from("TRADER-TESTNET"),
        venue,
        venue_env: VenueEnvironment::Testnet,
        account_id,
        credentials: Some(test_credentials()),
        live_options: HyperliquidLiveOptions {
            environment: VenueEnvironment::Testnet,
            account_id: Some(account_id),
            connect_execution: true,
            base_url_http: Some("http://127.0.0.1:1".to_owned()),
            base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
            ..HyperliquidLiveOptions::default()
        },
        risk_config_store: None,
        audit_log: None,
        max_order_notional: None,
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: false,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
    };

    // Case A: First host built via `LiveNodeHost::build`, then rejected by `build` and `build_paper_with_rates`.
    {
        let first_host = LiveNodeHost::build(make_live_cfg()).expect("build first LiveNodeHost");
        let first_weak_cache = Rc::downgrade(&first_host.ctx.node.cache);
        let first_bus =
            msgbus::try_get_message_bus().expect("first host must install TLS MessageBus");
        assert!(first_bus.borrow().is_registered(data_process_endpoint));

        assert!(LiveNodeHost::build(make_live_cfg()).is_err());
        let bus_after_live_reject =
            msgbus::try_get_message_bus().expect("TLS MessageBus must still exist");
        assert!(Rc::ptr_eq(&first_bus, &bus_after_live_reject));
        assert!(first_bus.borrow().is_registered(data_process_endpoint));

        let second_paper = LiveNodeHost::build_paper_with_rates(
            TraderId::from("TRADER-PAPER"),
            venue,
            Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
            None,
            None,
        );
        assert!(second_paper.is_err());
        assert!(first_bus.borrow().is_registered(data_process_endpoint));

        drop(first_host);
        assert!(first_weak_cache.upgrade().is_none());
        assert!(!first_bus.borrow().is_registered(data_process_endpoint));
    }

    // Case B: First host built via `build_paper_with_rates`, then rejected by `build` and `build_paper_with_rates`.
    {
        let first_paper = LiveNodeHost::build_paper_with_rates(
            TraderId::from("TRADER-PAPER"),
            venue,
            Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
            None,
            None,
        )
        .expect("build first paper LiveNodeHost");
        let first_weak_cache = Rc::downgrade(&first_paper.ctx.node.cache);
        let first_bus =
            msgbus::try_get_message_bus().expect("paper host must install TLS MessageBus");
        assert!(first_bus.borrow().is_registered(data_process_endpoint));

        assert!(LiveNodeHost::build(make_live_cfg()).is_err());
        assert!(first_bus.borrow().is_registered(data_process_endpoint));

        assert!(
            LiveNodeHost::build_paper_with_rates(
                TraderId::from("TRADER-PAPER-2"),
                venue,
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
                None,
                None,
            )
            .is_err()
        );
        assert!(first_bus.borrow().is_registered(data_process_endpoint));

        drop(first_paper);
        assert!(first_weak_cache.upgrade().is_none());
        assert!(!first_bus.borrow().is_registered(data_process_endpoint));
    }
}
