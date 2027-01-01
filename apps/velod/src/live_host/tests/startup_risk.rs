use super::*;
use std::{
    path::{Path, PathBuf},
    sync::Mutex,
    thread,
};
use velo_live_core::risk_supervisor::RiskLimitUpdate;
use velo_storage::{PersistedRiskConfig, RiskConfigStore};

type RepairHook = (PathBuf, Box<dyn FnOnce() + Send>);
static REPAIR: Mutex<Option<RepairHook>> = Mutex::new(None);

pub(in crate::live_host) fn on_repair(path: &Path) {
    let hook = REPAIR.lock().unwrap().take_if(|(p, _)| p == path);
    if let Some((_, run)) = hook {
        run();
    }
}

fn config(store: &RiskConfigStore) -> LiveNodeHostConfig {
    let account_id = AccountId::from("HYPERLIQUID-001");
    LiveNodeHostConfig {
        trader_id: TraderId::from("TRADER-STARTUP"),
        venue: HyperliquidAdapter::venue_id(),
        venue_env: VenueEnvironment::Testnet,
        account_id,
        credentials: None,
        live_options: HyperliquidLiveOptions {
            environment: VenueEnvironment::Testnet,
            account_id: Some(account_id),
            connect_execution: false,
            base_url_http: Some("http://127.0.0.1:1".into()),
            base_url_ws: Some("ws://127.0.0.1:1".into()),
            ..Default::default()
        },
        risk_config_store: Some(store.clone()),
        audit_log: None,
        max_order_notional: Some(120.into()),
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: true,
        max_order_submit_rate: Some("17/00:00:01".into()),
        max_order_modify_rate: None,
    }
}

fn pending(dir: &tempfile::TempDir) -> RiskConfigStore {
    let store = RiskConfigStore::new(dir.path().join("risk.json"));
    let mut config = PersistedRiskConfig {
        max_market_exposure: Some(250.into()),
        max_order_submit_rate: Some("2/00:00:01".into()),
        ..Default::default()
    };
    store.save(&config).unwrap();
    config.paused = true;
    RiskConfigStore::new(store.path().with_extension("resume-pending"))
        .save(&config)
        .unwrap();
    store
}

fn local<T>(f: impl Future<Output = T>) -> T {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    LocalSet::new().block_on(&rt, f)
}

#[test]
fn startup_repair_keeps_localset_responsive_and_fences_openings() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = pending(&dir);
    let caller = thread::current().id();
    let (entered, reached) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let disk = store.clone();
    *REPAIR.lock().unwrap() = Some((
        store.path().into(),
        Box::new(move || {
            // The marker was found and the official file has not been repaired.
            assert_ne!(thread::current().id(), caller);
            assert!(!disk.load().unwrap().paused);
            assert!(!disk.checkpoint_path().exists());
            entered.send(()).unwrap();
            resume.blocking_recv().unwrap();
        }),
    ));
    let host = local(async {
        assert!(LiveNodeHost::build(config(&store)).is_err());
        let mut building = tokio::task::spawn_local(LiveNodeHost::build_async(config(&store)));
        tokio::select! {
            r = reached => r.unwrap(),
            _ = &mut building => panic!("builder returned before the repair barrier"),
        }
        tokio::task::spawn_local(async move {
            assert_eq!(thread::current().id(), caller);
            assert!(actors::manual(|_| ()).is_none());
        })
        .await
        .unwrap();
        assert!(!building.is_finished());
        release.send(()).unwrap();
        let host = building.await.unwrap().unwrap();
        assert!(host.ctx.risk_gate().is_paused());
        host.with_startup_limits(RiskLimitUpdate {
            max_daily_loss: Some(7.into()),
            ..Default::default()
        })
        .await
        .unwrap()
    });
    let gate = host.ctx.risk_gate();
    gate.on_equity_update(100.into());
    let cfg = store.load().unwrap();
    assert_eq!(cfg, gate.config());
    assert!(cfg.paused && gate.is_paused());
    assert_eq!(cfg.max_market_exposure, None);
    assert_eq!(cfg.max_order_notional, Some(120.into()));
    assert_eq!(cfg.max_order_submit_rate.as_deref(), Some("17/00:00:01"));
    assert_eq!(cfg.max_daily_loss, Some(7.into()));
    assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
    let opening = ProposedRiskOrder {
        client_order_id: ClientOrderId::from("O-STARTUP-1"),
        instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        strategy_id: None,
        side: OrderSide::Buy,
        price: Price::from("100.0"),
        quantity: Decimal::ONE,
        reduce_only: false,
        notional: None,
        is_resting_limit: true,
    };
    assert_eq!(gate.admit(&[opening]).unwrap_err().code, "trading_halted");
}

#[test]
fn startup_read_repair_and_worker_failures_never_install_a_host() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = pending(&dir);
    std::fs::write(store.path(), "{").unwrap();
    let error = local(LiveNodeHost::build_async(config(&store)))
        .err()
        .unwrap();
    assert!(error.to_string().contains("failed to parse risk config"));
    for panic_worker in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = pending(&dir);
        let path = store.path().to_owned();
        *REPAIR.lock().unwrap() = Some((
            path.clone(),
            Box::new(move || {
                assert!(!panic_worker, "injected blocking task failure");
                std::fs::remove_file(&path).unwrap();
                std::fs::create_dir(&path).unwrap();
            }),
        ));
        let error = local(LiveNodeHost::build_async(config(&store)))
            .err()
            .unwrap();
        if panic_worker {
            assert!(
                error
                    .downcast_ref::<tokio::task::JoinError>()
                    .unwrap()
                    .is_panic()
            );
        } else {
            assert!(error.to_string().contains("failed to atomically replace"));
        }
        assert!(store.path().with_extension("resume-pending").exists());
        assert!(!store.checkpoint_path().exists());
        assert!(actors::manual(|_| ()).is_none());
    }
}

#[test]
fn startup_failed_final_override_disposes_host_and_preserves_pause() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = pending(&dir);
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let mut service = LiveRiskSupervisor::own_checkpoint_writers(rt, ());
    let error = LocalSet::new().block_on(service.parts().0, async {
        let host = LiveNodeHost::build_async(config(&store)).await.unwrap();
        host.with_startup_limits(RiskLimitUpdate {
            max_open_orders: Some(0),
            ..Default::default()
        })
        .await
        .err()
        .unwrap()
    });
    assert_eq!(
        error,
        "invalid max_open_orders (0): must be greater than zero"
    );
    assert!(actors::manual(|_| ()).is_none());
    service.shutdown().unwrap();
    let cfg = store.load().unwrap();
    assert!(cfg.paused && cfg.max_open_orders.is_none());
    assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
    let restarted = LiveRiskSupervisor::with_store(std::sync::Arc::new(store), None).unwrap();
    let status = restarted.status();
    assert!(status.paused && status.recovering);
    assert!(status.halt_reason.unwrap().contains("Unclean shutdown"));
}
