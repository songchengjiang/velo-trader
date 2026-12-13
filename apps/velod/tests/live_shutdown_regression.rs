//! Regression tests for clean `LiveNodeHost` and `velod` shutdown after failed live startup.
//!
//! Ensures `LiveNodeHost` disposes `LiveNode` (clearing thread-local `MessageBus` handlers and
//! actor/component registries) so `Rc<RefCell<Cache>>` and `VeloIntentDatabase` drop and join
//! their background threads before process exit rather than inside Windows `ExitProcess` TLS
//! destructors (`0xC0000409` / `threads should not terminate unexpectedly`).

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
use velo_command::{data_dir::intent_db_path_in, protocol::Environment};
use velo_venues::{VenueCredentials, VenueEnvironment, VenueLiveOptions, VenueRegistry};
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

fn assert_sqlite_integrity(path: &std::path::Path) {
    assert!(
        path.is_file(),
        "expected SQLite intent database at {}",
        path.display()
    );
    let conn = rusqlite::Connection::open(path).expect("open SQLite intent DB after shutdown");
    let check: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("run PRAGMA integrity_check");
    assert_eq!(check, "ok", "SQLite DB failed integrity check: {check}");
}

#[test]
fn live_node_host_disposes_tls_references_and_intent_db_on_drop_and_startup_timeout() {
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let registry = VenueRegistry::with_defaults();
    let venue = registry.default_venue();
    let account_id = AccountId::from(format!("{venue}-001").as_str());
    let manual_key = ustr::Ustr::from(MANUAL_DESK_STRATEGY_ID);

    // 1. Dropping LiveNodeHost without running must dispose LiveNode and release Cache + IntentDB.
    {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("drop-without-run.sqlite3");
        let cfg = LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-TESTNET"),
            venue,
            venue_env: VenueEnvironment::Testnet,
            account_id,
            credentials: Some(test_credentials()),
            live_options: VenueLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(account_id),
                connect_execution: true,
                base_url_http: Some("http://127.0.0.1:1".to_owned()),
                base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
                ..VenueLiveOptions::default()
            },
            intent_db_path: Some(db_path.clone()),
            preopened_intent_db: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            defer_risk_limit_commit: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };
        let host = LiveNodeHost::build(&registry, cfg).expect("build LiveNodeHost");
        let weak_cache = Rc::downgrade(&host.ctx.cache);
        drop(host);

        assert!(
            weak_cache.upgrade().is_none(),
            "Cache must not be retained by thread-local MessageBus after LiveNodeHost drop"
        );
        assert!(
            try_get_actor_unchecked::<VeloManualDesk>(&manual_key).is_none(),
            "VeloManualDesk must be retired from ACTOR_REGISTRY after LiveNodeHost drop"
        );
        assert_sqlite_integrity(&db_path);
        // Removing the SQLite file also verifies no leaked writer/checkpointer thread holds it open on Windows.
        std::fs::remove_file(&db_path).expect("remove closed SQLite DB file");
    }

    // 2. Startup timeout during run_hosted with SQLite VeloIntentDatabase must dispose cleanly.
    {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("timeout-shutdown.sqlite3");
        let cfg = LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-TESTNET"),
            venue,
            venue_env: VenueEnvironment::Testnet,
            account_id,
            credentials: Some(test_credentials()),
            live_options: VenueLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(account_id),
                connect_execution: true,
                base_url_http: Some("http://127.0.0.1:1".to_owned()),
                base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
                ..VenueLiveOptions::default()
            },
            intent_db_path: Some(db_path.clone()),
            preopened_intent_db: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            defer_risk_limit_commit: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };

        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        let weak_cache = rt.block_on(local.run_until(async {
            let host = LiveNodeHost::build(&registry, cfg).expect("build LiveNodeHost");
            let weak_cache = Rc::downgrade(&host.ctx.cache);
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

        assert!(
            weak_cache.upgrade().is_none(),
            "Cache must not be retained in TLS after failed LiveNodeHost::run_hosted"
        );
        assert!(
            try_get_actor_unchecked::<VeloManualDesk>(&manual_key).is_none(),
            "VeloManualDesk must be retired from ACTOR_REGISTRY after failed run_hosted"
        );
        assert_sqlite_integrity(&db_path);
        std::fs::remove_file(&db_path).expect("remove closed SQLite DB file");
    }

    // 3. Paper mode live-data startup timeout must also dispose cleanly.
    {
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        let weak_cache = rt.block_on(local.run_until(async {
            let host = LiveNodeHost::build_paper_with_rates(
                &registry,
                TraderId::from("TRADER-PAPER"),
                venue,
                Money::from("100000 USDC"),
                false,
                Some(VenueLiveOptions {
                    environment: VenueEnvironment::Paper,
                    connect_execution: false,
                    base_url_http: Some("http://127.0.0.1:1".to_owned()),
                    base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
                    ..VenueLiveOptions::default()
                }),
                None,
                None,
                None,
                None,
            )
            .expect("build paper LiveNodeHost");
            let weak_cache = Rc::downgrade(&host.ctx.cache);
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

        assert!(
            weak_cache.upgrade().is_none(),
            "Paper Cache must not be retained in TLS after failed run_hosted"
        );
        assert!(
            try_get_actor_unchecked::<VeloManualDesk>(&manual_key).is_none(),
            "VeloManualDesk must be retired after failed paper run_hosted"
        );
    }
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
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert_eq!(
        output.status.code(),
        Some(1),
        "expected ordinary exit code 1 (not 0xC0000409 abort); status={:?}\nstderr:\n{stderr}\nstdout tail:\n{}",
        output.status,
        stdout
            .lines()
            .rev()
            .take(20)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n")
    );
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

    // Read-only startup must never create or lock an intent DB.
    let db_path = intent_db_path_in(&data_dir, Environment::Testnet, Some(&namespace))
        .expect("resolve namespaced intent DB path");
    assert!(
        !db_path.exists(),
        "read-only testnet startup must not create intent DB at {}",
        db_path.display()
    );
}

#[test]
fn rejected_second_live_node_build_preserves_existing_host_message_bus() {
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let registry = VenueRegistry::with_defaults();
    let venue = registry.default_venue();
    let account_id = AccountId::from(format!("{venue}-001").as_str());
    let data_process_endpoint = MessagingSwitchboard::data_engine_process();

    let make_live_cfg = |db_path: std::path::PathBuf| LiveNodeHostConfig {
        trader_id: TraderId::from("TRADER-TESTNET"),
        venue,
        venue_env: VenueEnvironment::Testnet,
        account_id,
        credentials: Some(test_credentials()),
        live_options: VenueLiveOptions {
            environment: VenueEnvironment::Testnet,
            account_id: Some(account_id),
            connect_execution: true,
            base_url_http: Some("http://127.0.0.1:1".to_owned()),
            base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
            ..VenueLiveOptions::default()
        },
        intent_db_path: Some(db_path),
        preopened_intent_db: None,
        max_order_notional: None,
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: false,
        defer_risk_limit_commit: false,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
    };

    // Case A: First host built via `LiveNodeHost::build`, then rejected by both `build` and `build_paper_with_rates`.
    {
        let dir = tempdir().expect("tempdir");
        let first_db = dir.path().join("first-live.sqlite3");
        let rejected_db = dir.path().join("rejected-live.sqlite3");
        let first_host = LiveNodeHost::build(&registry, make_live_cfg(first_db.clone()))
            .expect("build first LiveNodeHost");
        let first_weak_cache = Rc::downgrade(&first_host.ctx.cache);
        let first_bus =
            msgbus::try_get_message_bus().expect("first host must install TLS MessageBus");
        assert!(
            first_bus.borrow().is_registered(data_process_endpoint),
            "first host must register DataEngine.process endpoint"
        );

        let second_live = LiveNodeHost::build(&registry, make_live_cfg(rejected_db.clone()));
        assert!(
            second_live.is_err(),
            "second LiveNodeHost::build must be rejected while first host is active"
        );
        let bus_after_live_reject =
            msgbus::try_get_message_bus().expect("TLS MessageBus must still exist");
        assert!(
            Rc::ptr_eq(&first_bus, &bus_after_live_reject),
            "rejected LiveNodeHost::build must not replace existing TLS MessageBus"
        );
        assert!(
            first_bus.borrow().is_registered(data_process_endpoint),
            "rejected LiveNodeHost::build must preserve first host's DataEngine.process endpoint"
        );

        let second_paper = LiveNodeHost::build_paper_with_rates(
            &registry,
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
        assert!(
            second_paper.is_err(),
            "second LiveNodeHost::build_paper_with_rates must be rejected while first host is active"
        );
        let bus_after_paper_reject =
            msgbus::try_get_message_bus().expect("TLS MessageBus must still exist");
        assert!(
            Rc::ptr_eq(&first_bus, &bus_after_paper_reject),
            "rejected build_paper_with_rates must not replace existing TLS MessageBus"
        );
        assert!(
            first_bus.borrow().is_registered(data_process_endpoint),
            "rejected build_paper_with_rates must preserve first host's DataEngine.process endpoint"
        );

        drop(first_host);
        assert!(
            first_weak_cache.upgrade().is_none(),
            "first host Cache must drop cleanly once first host drops"
        );
        assert!(
            !first_bus.borrow().is_registered(data_process_endpoint),
            "dropping first host must still dispose its own MessageBus"
        );
        assert_sqlite_integrity(&first_db);
        std::fs::remove_file(&first_db).expect("remove first SQLite DB");
        assert_sqlite_integrity(&rejected_db);
        std::fs::remove_file(&rejected_db).expect("remove rejected SQLite DB");
    }

    // Case B: First host built via `build_paper_with_rates`, then rejected by both `build` and `build_paper_with_rates`.
    {
        let dir = tempdir().expect("tempdir");
        let rejected_db = dir.path().join("rejected-live-after-paper.sqlite3");
        let first_paper = LiveNodeHost::build_paper_with_rates(
            &registry,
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
        let first_weak_cache = Rc::downgrade(&first_paper.ctx.cache);
        let first_bus =
            msgbus::try_get_message_bus().expect("paper host must install TLS MessageBus");
        assert!(
            first_bus.borrow().is_registered(data_process_endpoint),
            "paper host must register DataEngine.process endpoint"
        );

        assert!(
            LiveNodeHost::build(&registry, make_live_cfg(rejected_db.clone())).is_err(),
            "second LiveNodeHost::build must be rejected while paper host is active"
        );
        assert!(
            first_bus.borrow().is_registered(data_process_endpoint),
            "rejected LiveNodeHost::build must preserve paper host's DataEngine.process endpoint"
        );

        assert!(
            LiveNodeHost::build_paper_with_rates(
                &registry,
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
            .is_err(),
            "second build_paper_with_rates must be rejected while paper host is active"
        );
        assert!(
            first_bus.borrow().is_registered(data_process_endpoint),
            "rejected build_paper_with_rates must preserve paper host's DataEngine.process endpoint"
        );

        drop(first_paper);
        assert!(first_weak_cache.upgrade().is_none());
        assert!(!first_bus.borrow().is_registered(data_process_endpoint));
        assert_sqlite_integrity(&rejected_db);
        std::fs::remove_file(&rejected_db).expect("remove rejected SQLite DB");
    }
}
