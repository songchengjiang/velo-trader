use std::{cell::RefCell, collections::HashMap, path::Path, rc::Rc, sync::Arc, time::Duration};

use nautilus_common::{enums::Environment as NautilusEnvironment, msgbus};
use nautilus_live::node::{
    LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
};
use nautilus_model::identifiers::{AccountId, TraderId, Venue};
use nautilus_system::controller::Controller;
use rust_decimal::Decimal;
use tokio::time::Instant;
use velo_command::protocol::Environment;
use velo_engine_core::RiskLimitUpdate;
use velo_venues::{VenueEnvironment, VenueLiveOptions, VenueRegistry};

use crate::{
    intent_db::{VeloIntentDatabase, VeloIntentDatabaseFactory},
    manual_desk::{ManualDeskWaiters, VeloManualDesk},
    risk_gate::RiskAdmissionGate,
};

use super::{
    CLOSE_RECEIPT_WAIT, DEFAULT_ORDER_RATE_LIMIT, INITIAL_RECONCILE_GRACE, LiveNodeContext,
    LiveNodeHost, LiveNodeHostConfig, validate_order_rate_limit,
};

/// Disposes the thread-local Nautilus `MessageBus` only when `LiveNodeBuilder::build()`
/// installed a new bus before failing. Never disposes a bus that already existed on this
/// thread (for example, when Nautilus rejects a second `LiveNode` before installing a bus).
fn dispose_newly_installed_message_bus(prior_bus: Option<&Rc<RefCell<msgbus::MessageBus>>>) {
    if let Some(current_bus) = msgbus::try_get_message_bus()
        && prior_bus.is_none_or(|prev| !Rc::ptr_eq(prev, &current_bus))
    {
        current_bus.borrow_mut().dispose();
    }
}

fn env_from_venue_env(venue_env: VenueEnvironment) -> Environment {
    match venue_env {
        VenueEnvironment::Mainnet => Environment::Mainnet,
        VenueEnvironment::Testnet => Environment::Testnet,
        VenueEnvironment::Paper => Environment::Paper,
    }
}

impl LiveNodeHost {
    /// Builds a [`LiveNode`] configured with Velo's minimal persistence invariants:
    /// `load_state = false, save_state = false, exec_engine.load_cache = true, exec_engine.reconciliation = true`.
    ///
    /// # Errors
    ///
    /// Returns an error if venue registration, intent DB opening, or `LiveNodeBuilder::build()` fails.
    pub fn build(registry: &VenueRegistry, cfg: LiveNodeHostConfig) -> anyhow::Result<Self> {
        let intent_db = match (cfg.preopened_intent_db, &cfg.intent_db_path) {
            (Some(db), _) => Some(db),
            (None, Some(path)) => Some(VeloIntentDatabase::open(
                path,
                env_from_venue_env(cfg.venue_env),
                cfg.account_id,
            )?),
            (None, None) => None,
        };

        let limit_update = RiskLimitUpdate {
            max_order_notional: cfg.max_order_notional,
            max_market_exposure: cfg.max_market_exposure,
            max_account_exposure: cfg.max_account_exposure,
            max_adverse_price_bps: cfg.max_adverse_price_bps,
            max_spread_bps: cfg.max_spread_bps,
        };
        let risk_gate = match &intent_db {
            Some(db) if cfg.defer_risk_limit_commit => RiskAdmissionGate::with_store_staged_limits(
                Arc::new(db.clone()),
                cfg.clear_risk_limits,
                limit_update,
            )?,
            Some(db) => {
                if cfg.clear_risk_limits {
                    db.clear_risk_limits()?;
                    if cfg.max_adverse_price_bps.is_some() || cfg.max_spread_bps.is_some() {
                        db.configure_risk_limits(RiskLimitUpdate {
                            max_adverse_price_bps: cfg.max_adverse_price_bps,
                            max_spread_bps: cfg.max_spread_bps,
                            ..RiskLimitUpdate::default()
                        })?;
                    }
                } else if !limit_update.is_empty() {
                    db.configure_risk_limits(limit_update)?;
                }
                RiskAdmissionGate::with_store(Arc::new(db.clone()))?
            }
            None => {
                RiskAdmissionGate::in_memory_with_settings(velo_engine_core::AccountRiskSettings {
                    paused: false,
                    max_order_notional: cfg.max_order_notional,
                    max_market_exposure: cfg.max_market_exposure,
                    max_account_exposure: cfg.max_account_exposure,
                    max_adverse_price_bps: cfg.max_adverse_price_bps,
                    max_spread_bps: cfg.max_spread_bps,
                })
            }
        };
        if cfg.live_options.connect_execution {
            // Independent external orphan open-order latch armed from birth regardless of whether
            // exposure limits are configured or whether the DB is fresh.
            risk_gate.set_orphan_reconcile_required(true);
            let settings = risk_gate.settings();
            if settings.max_market_exposure.is_some() || settings.max_account_exposure.is_some() {
                // Fail-closed from birth until startup account-wide `twapHistory` +
                // post-`twapHistory` authoritative position reconciliation succeeds.
                risk_gate.set_twap_reconcile_required(true);
            }
        }

        let mut node_config = LiveNodeConfig {
            environment: NautilusEnvironment::Live,
            trader_id: cfg.trader_id,
            load_state: false,
            save_state: false,
            exec_engine: LiveExecutionEngineConfig {
                load_cache: intent_db.is_some(),
                reconciliation: cfg.live_options.connect_execution,
                ..LiveExecutionEngineConfig::default()
            },
            ..LiveNodeConfig::default()
        };
        let effective_submit_rate = match cfg.max_order_submit_rate.as_deref() {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        node_config.risk_engine.max_order_submit_rate = effective_submit_rate.clone();
        risk_gate
            .set_order_submit_rate(&effective_submit_rate)
            .map_err(|e| anyhow::anyhow!(e))?;
        if let Some(rate) = cfg.max_order_modify_rate.as_deref() {
            node_config.risk_engine.max_order_modify_rate =
                validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
        }
        node_config.timeout_connection = Duration::from_secs(20);
        node_config.timeout_reconciliation = Duration::from_secs(15);
        node_config.timeout_disconnection = Duration::from_secs(5);
        node_config.delay_post_stop = Duration::from_millis(250);

        let mut builder = LiveNodeBuilder::from_config(node_config)?.with_name("VeloLiveNode");

        let mut live_options = cfg.live_options;
        if let Some(db) = &intent_db {
            live_options.intent_persistence_fence = Some(db.persistence_fence());
            builder = builder
                .with_cache_database_factory(Box::new(VeloIntentDatabaseFactory::new(db.clone())));
        }

        let plugin = registry.get(&cfg.venue)?;
        let registration =
            plugin.register_live_clients(builder, cfg.credentials.as_ref(), &live_options)?;

        let prior_bus = msgbus::try_get_message_bus();
        let mut node = match registration.builder.build() {
            Ok(node) => {
                drop(prior_bus);
                node
            }
            Err(err) => {
                dispose_newly_installed_message_bus(prior_bus.as_ref());
                drop(prior_bus);
                return Err(err);
            }
        };

        let manual_waiters = ManualDeskWaiters::new();
        let manual_desk = VeloManualDesk::new(
            manual_waiters.clone(),
            risk_gate.clone(),
            intent_db
                .clone()
                .map(|db| Arc::new(db) as Arc<dyn velo_engine_core::OrderIntentStore>),
        );
        if let Err(err) = node.add_strategy(manual_desk) {
            node.dispose();
            return Err(err);
        }

        if let Some(gate) = &registration.opening_gate {
            risk_gate.register_opening_gate(crate::engine_adapters::VenueOpeningGate::into_arc(
                gate.clone(),
            ));
        }

        let node_handle = node.handle();
        let kernel = node.kernel();
        let trader = kernel.trader.clone();
        let controller = Rc::new(RefCell::new(Controller::new(trader.clone(), None)));
        let cache = kernel.cache();
        let portfolio = kernel.portfolio.clone();
        let risk_engine = kernel.risk_engine.clone();
        let exec_engine = kernel.exec_engine.clone();
        let data_engine = kernel.data_engine.clone();

        let mut extensions = HashMap::new();
        extensions.insert(cfg.venue, registration.extension);

        let nuke_state = Rc::new(crate::nuke_manager::NukeManagerState::new());
        if let Some(db) = &intent_db {
            nuke_state.seed_from_db(db, risk_gate.owner_epoch());
        }

        let ctx = LiveNodeContext {
            trader_id: cfg.trader_id,
            primary_venue: cfg.venue,
            account_id: registration.account_id,
            node_handle,
            controller,
            trader,
            cache,
            portfolio,
            risk_engine,
            exec_engine,
            data_engine,
            manual_waiters,
            risk_gate,
            intent_db,
            extensions,
            connection_gate: registration.connection_gate,
            recovery_gate: registration.recovery_gate,
            opening_gate: registration.opening_gate,
            market_gate: registration.market_gate,
            live_execution_enabled: live_options.connect_execution,
            paper_manual_quotes: false,
            paper_read_only_extension: false,
            strategy_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            strategy_pending_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            reconcile_lock: Rc::new(tokio::sync::Mutex::new(())),
            last_reconcile_error: Rc::new(RefCell::new(None)),
            nuke_state,
            defer_smart_order_recovery: cfg.defer_risk_limit_commit,
            initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
            startup_deadline: None,
            nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
            close_batch_budget: velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET,
            close_receipt_wait: CLOSE_RECEIPT_WAIT,
            smart_order_manager: Rc::new(RefCell::new(None)),
            active_strategy_instances: Rc::new(RefCell::new(HashMap::new())),
            order_instance_stamps: Rc::new(RefCell::new(HashMap::new())),
            startup_intent_cleanup: Rc::new(RefCell::new(Default::default())),
            blocking_db_ops_in_flight: Rc::new(std::cell::Cell::new(0)),
        };

        Ok(Self { node, ctx })
    }

    /// Overrides the bounded inline grace window that startup waits on initial account
    /// reconciliation before publishing degraded `WaitingForReconciliation` readiness.
    pub fn set_initial_reconcile_grace(&mut self, grace: Duration) {
        self.ctx.initial_reconcile_grace = grace;
    }

    /// Coordinates the inline startup reconciliation grace with `LiveHotSwapController::connect`'s
    /// remaining startup timeout deadline.
    pub fn set_startup_deadline(&mut self, deadline: Option<Instant>) {
        self.ctx.startup_deadline = deadline;
    }

    /// Overrides how long `Action::Nuke` waits inline for a terminal `NukeReport` before
    /// returning the current durable in-progress report while continuing in the background.
    pub fn set_nuke_inline_wait(&mut self, wait: Duration) {
        self.ctx.nuke_inline_wait = wait;
    }

    /// Overrides the wall-clock deadline budget for `close all` batches before stopping further
    /// submissions and returning verifiable per-position results.
    pub fn set_close_batch_budget(&mut self, budget: Duration) {
        self.ctx.close_batch_budget = budget;
    }

    /// Overrides the bounded wait for a terminal order event after a live close order is accepted.
    pub fn set_close_receipt_wait(&mut self, wait: Duration) {
        self.ctx.close_receipt_wait = wait;
    }

    /// Builds a `--environment paper` [`LiveNode`] powered by real venue market data (or offline
    /// deterministic fixture data when `offline == true`) paired with Nautilus's native
    /// `LiveNodeBuilder::add_simulated_exec_client` (Architecture Decision D5).
    ///
    /// # Errors
    ///
    /// Returns an error if venue lookup, client registration, or `LiveNodeBuilder::build()` fails.
    #[expect(clippy::too_many_arguments)]
    pub fn build_paper(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        initial_balance: nautilus_model::types::Money,
        offline: bool,
        live_data_options: Option<VenueLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<Self> {
        Self::build_paper_with_rates(
            registry,
            trader_id,
            venue,
            initial_balance,
            offline,
            live_data_options,
            max_order_notional,
            max_market_exposure,
            None,
            None,
        )
    }

    /// Builds a `--environment paper` [`LiveNode`] with optional custom `RiskEngine` order
    /// submit/modify rate limits.
    ///
    /// # Errors
    ///
    /// Returns an error if venue lookup, rate validation, client registration, or `LiveNodeBuilder::build()` fails.
    #[expect(clippy::too_many_arguments)]
    pub fn build_paper_with_rates(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        initial_balance: nautilus_model::types::Money,
        offline: bool,
        live_data_options: Option<VenueLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
    ) -> anyhow::Result<Self> {
        let account_id = AccountId::from(format!("{venue}-PAPER-001").as_str());
        let risk_gate = RiskAdmissionGate::in_memory(max_order_notional, max_market_exposure);
        if offline
            && std::env::var_os("VELO_PAPER_SIM_STATIC_QUOTES").is_some_and(|value| value == "1")
        {
            risk_gate.set_price_freshness_budget(Some(Duration::from_secs(3600)));
        }

        let mut node_config = LiveNodeConfig {
            environment: NautilusEnvironment::Live,
            trader_id,
            load_state: false,
            save_state: false,
            exec_engine: LiveExecutionEngineConfig {
                load_cache: false,
                reconciliation: false,
                ..LiveExecutionEngineConfig::default()
            },
            ..LiveNodeConfig::default()
        };
        let effective_submit_rate = match max_order_submit_rate {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        node_config.risk_engine.max_order_submit_rate = effective_submit_rate.clone();
        risk_gate
            .set_order_submit_rate(&effective_submit_rate)
            .map_err(|e| anyhow::anyhow!(e))?;
        if let Some(rate) = max_order_modify_rate {
            node_config.risk_engine.max_order_modify_rate =
                validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
        }
        node_config.timeout_connection = Duration::from_secs(15);
        node_config.timeout_reconciliation = Duration::from_secs(5);
        node_config.timeout_disconnection = Duration::from_secs(5);
        node_config.delay_post_stop = Duration::from_millis(100);

        let mut builder = LiveNodeBuilder::from_config(node_config)?.with_name("VeloPaperNode");
        let plugin = registry.get(&venue)?;
        let sim_venue = plugin.build_simulated_venue(&velo_venues::SimulatedVenueOptions {
            starting_balances: vec![initial_balance],
            default_leverage: Decimal::ONE,
            book_type: nautilus_model::enums::BookType::L1_MBP,
        })?;

        let mut extensions = HashMap::new();
        let mut market_gate = None;

        if offline {
            builder = builder.add_data_client(
                Some(venue.as_str().to_owned()),
                Box::new(crate::paper_sim::FixtureDataClientFactory),
                Box::new(crate::paper_sim::FixtureDataClientConfig {
                    venue,
                    tick_interval: if std::env::var_os("VELO_PAPER_SIM_STATIC_QUOTES")
                        .is_some_and(|value| value == "1")
                    {
                        Duration::ZERO
                    } else {
                        Duration::from_millis(100)
                    },
                    fail_connect_error: None,
                }),
            )?;
        } else {
            let mut opts = live_data_options.unwrap_or_default();
            opts.environment = VenueEnvironment::Paper;
            opts.connect_execution = false;
            opts.account_id = Some(account_id);
            let reg = plugin.register_live_clients(builder, None, &opts)?;
            builder = reg.builder;
            extensions.insert(venue, reg.extension);
            market_gate = reg.market_gate;
        }

        // Architecture Decision D5: Nautilus native simulated execution client on LiveNode!
        builder = builder.add_simulated_exec_client(
            Some(venue.as_str().to_owned()),
            Box::new(crate::paper_sim::VeloPaperExecClientFactory),
            Box::new(crate::paper_sim::VeloPaperExecConfig {
                account_id,
                sim_venue,
            }),
        )?;

        let prior_bus = msgbus::try_get_message_bus();
        let mut node = match builder.build() {
            Ok(node) => {
                drop(prior_bus);
                node
            }
            Err(err) => {
                dispose_newly_installed_message_bus(prior_bus.as_ref());
                drop(prior_bus);
                return Err(err);
            }
        };

        let manual_waiters = ManualDeskWaiters::new();
        let manual_desk = VeloManualDesk::new(manual_waiters.clone(), risk_gate.clone(), None);
        if let Err(err) = node.add_strategy(manual_desk) {
            node.dispose();
            return Err(err);
        }

        let node_handle = node.handle();
        let kernel = node.kernel();
        let trader = kernel.trader.clone();
        let controller = Rc::new(RefCell::new(Controller::new(trader.clone(), None)));
        let cache = kernel.cache();
        let portfolio = kernel.portfolio.clone();
        let risk_engine = kernel.risk_engine.clone();
        let exec_engine = kernel.exec_engine.clone();
        let data_engine = kernel.data_engine.clone();

        let ctx = LiveNodeContext {
            trader_id,
            primary_venue: venue,
            account_id,
            node_handle,
            controller,
            trader,
            cache,
            portfolio,
            risk_engine,
            exec_engine,
            data_engine,
            manual_waiters,
            risk_gate,
            intent_db: None,
            extensions,
            connection_gate: None,
            recovery_gate: None,
            opening_gate: None,
            market_gate,
            live_execution_enabled: false,
            paper_manual_quotes: true,
            paper_read_only_extension: !offline,
            strategy_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            strategy_pending_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            reconcile_lock: Rc::new(tokio::sync::Mutex::new(())),
            last_reconcile_error: Rc::new(RefCell::new(None)),
            nuke_state: Rc::new(crate::nuke_manager::NukeManagerState::new()),
            defer_smart_order_recovery: false,
            initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
            startup_deadline: None,
            nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
            close_batch_budget: velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET,
            close_receipt_wait: CLOSE_RECEIPT_WAIT,
            smart_order_manager: Rc::new(RefCell::new(None)),
            active_strategy_instances: Rc::new(RefCell::new(HashMap::new())),
            order_instance_stamps: Rc::new(RefCell::new(HashMap::new())),
            startup_intent_cleanup: Rc::new(RefCell::new(Default::default())),
            blocking_db_ops_in_flight: Rc::new(std::cell::Cell::new(0)),
        };

        Ok(Self { node, ctx })
    }

    /// Hermetic offline `LiveNodeHost` builder for hot-swap tests: uses offline
    /// [`FixtureDataClientFactory`] + simulated execution with a real SQLite
    /// [`VeloIntentDatabase`] (and real [`DbFileLock`]) when `preopened_intent_db` or
    /// `intent_db_path` is `Some`.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn build_offline_live_for_test(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        account_id: AccountId,
        connect_execution: bool,
        intent_db_path: Option<&Path>,
        preopened_intent_db: Option<VeloIntentDatabase>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        clear_risk_limits: bool,
        defer_risk_limit_commit: bool,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
    ) -> anyhow::Result<Self> {
        Self::build_offline_live_for_test_inner(
            registry,
            trader_id,
            venue,
            account_id,
            connect_execution,
            intent_db_path,
            preopened_intent_db,
            max_order_notional,
            max_market_exposure,
            clear_risk_limits,
            defer_risk_limit_commit,
            max_order_submit_rate,
            max_order_modify_rate,
            None,
        )
    }

    /// Hermetic offline `LiveNodeHost` builder whose `DataClient::connect()` fails with
    /// `fail_connect_error` *after* `spawn_hosted`, exercising early `LiveNode::run_with_mode`
    /// error exit during hot-swap startup.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn build_early_exit_live_for_test(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        account_id: AccountId,
        connect_execution: bool,
        intent_db_path: Option<&Path>,
        preopened_intent_db: Option<VeloIntentDatabase>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        clear_risk_limits: bool,
        defer_risk_limit_commit: bool,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
        fail_connect_error: String,
    ) -> anyhow::Result<Self> {
        Self::build_offline_live_for_test_inner(
            registry,
            trader_id,
            venue,
            account_id,
            connect_execution,
            intent_db_path,
            preopened_intent_db,
            max_order_notional,
            max_market_exposure,
            clear_risk_limits,
            defer_risk_limit_commit,
            max_order_submit_rate,
            max_order_modify_rate,
            Some(fail_connect_error),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_offline_live_for_test_inner(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        account_id: AccountId,
        connect_execution: bool,
        intent_db_path: Option<&Path>,
        preopened_intent_db: Option<VeloIntentDatabase>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        clear_risk_limits: bool,
        defer_risk_limit_commit: bool,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
        fail_connect_error: Option<String>,
    ) -> anyhow::Result<Self> {
        let intent_db = match (preopened_intent_db, intent_db_path) {
            (Some(db), _) => Some(db),
            (None, Some(path)) => Some(VeloIntentDatabase::open(
                path,
                Environment::Testnet,
                account_id,
            )?),
            (None, None) => None,
        };

        let limit_update = RiskLimitUpdate {
            max_order_notional,
            max_market_exposure,
            ..RiskLimitUpdate::default()
        };
        let risk_gate = match &intent_db {
            Some(db) if defer_risk_limit_commit => RiskAdmissionGate::with_store_staged_limits(
                Arc::new(db.clone()),
                clear_risk_limits,
                limit_update,
            )?,
            Some(db) => {
                if clear_risk_limits {
                    db.clear_risk_limits()?;
                } else if !limit_update.is_empty() {
                    db.configure_risk_limits(limit_update)?;
                }
                RiskAdmissionGate::with_store(Arc::new(db.clone()))?
            }
            None => RiskAdmissionGate::in_memory(max_order_notional, max_market_exposure),
        };

        let mut node_config = LiveNodeConfig {
            environment: NautilusEnvironment::Live,
            trader_id,
            load_state: false,
            save_state: false,
            exec_engine: LiveExecutionEngineConfig {
                load_cache: intent_db.is_some(),
                reconciliation: false,
                ..LiveExecutionEngineConfig::default()
            },
            ..LiveNodeConfig::default()
        };
        let effective_submit_rate = match max_order_submit_rate {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        node_config.risk_engine.max_order_submit_rate = effective_submit_rate.clone();
        risk_gate
            .set_order_submit_rate(&effective_submit_rate)
            .map_err(|e| anyhow::anyhow!(e))?;
        if let Some(rate) = max_order_modify_rate {
            node_config.risk_engine.max_order_modify_rate =
                validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
        }
        node_config.timeout_connection = Duration::from_secs(5);
        node_config.timeout_reconciliation = Duration::from_secs(2);
        node_config.timeout_disconnection = Duration::from_secs(2);
        node_config.delay_post_stop = Duration::from_millis(25);

        let mut builder = LiveNodeBuilder::from_config(node_config)?.with_name("VeloTestLiveNode");
        if let Some(db) = &intent_db {
            builder = builder
                .with_cache_database_factory(Box::new(VeloIntentDatabaseFactory::new(db.clone())));
        }

        builder = builder.add_data_client(
            Some(venue.as_str().to_owned()),
            Box::new(crate::paper_sim::FixtureDataClientFactory),
            Box::new(crate::paper_sim::FixtureDataClientConfig {
                venue,
                tick_interval: Duration::from_millis(50),
                fail_connect_error,
            }),
        )?;

        if connect_execution {
            let plugin = registry.get(&venue)?;
            let sim_venue = plugin.build_simulated_venue(&velo_venues::SimulatedVenueOptions {
                starting_balances: vec![nautilus_model::types::Money::from("100000 USDC")],
                default_leverage: Decimal::ONE,
                book_type: nautilus_model::enums::BookType::L1_MBP,
            })?;
            builder = builder.add_simulated_exec_client(
                Some(venue.as_str().to_owned()),
                Box::new(crate::paper_sim::VeloPaperExecClientFactory),
                Box::new(crate::paper_sim::VeloPaperExecConfig {
                    account_id,
                    sim_venue,
                }),
            )?;
        }

        let prior_bus = msgbus::try_get_message_bus();
        let mut node = match builder.build() {
            Ok(node) => {
                drop(prior_bus);
                node
            }
            Err(err) => {
                dispose_newly_installed_message_bus(prior_bus.as_ref());
                drop(prior_bus);
                return Err(err);
            }
        };

        let manual_waiters = ManualDeskWaiters::new();
        let manual_desk = VeloManualDesk::new(
            manual_waiters.clone(),
            risk_gate.clone(),
            intent_db
                .clone()
                .map(|db| Arc::new(db) as Arc<dyn velo_engine_core::OrderIntentStore>),
        );
        if let Err(err) = node.add_strategy(manual_desk) {
            node.dispose();
            return Err(err);
        }

        let node_handle = node.handle();
        let kernel = node.kernel();
        let trader = kernel.trader.clone();
        let controller = Rc::new(RefCell::new(Controller::new(trader.clone(), None)));
        let cache = kernel.cache();
        let portfolio = kernel.portfolio.clone();
        let risk_engine = kernel.risk_engine.clone();
        let exec_engine = kernel.exec_engine.clone();
        let data_engine = kernel.data_engine.clone();

        let nuke_state = Rc::new(crate::nuke_manager::NukeManagerState::new());
        if let Some(db) = &intent_db {
            nuke_state.seed_from_db(db, risk_gate.owner_epoch());
        }

        let ctx = LiveNodeContext {
            trader_id,
            primary_venue: venue,
            account_id,
            node_handle,
            controller,
            trader,
            cache,
            portfolio,
            risk_engine,
            exec_engine,
            data_engine,
            manual_waiters,
            risk_gate,
            intent_db,
            extensions: HashMap::new(),
            connection_gate: None,
            recovery_gate: None,
            opening_gate: None,
            market_gate: None,
            live_execution_enabled: connect_execution,
            paper_manual_quotes: false,
            paper_read_only_extension: false,
            strategy_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            strategy_pending_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            reconcile_lock: Rc::new(tokio::sync::Mutex::new(())),
            last_reconcile_error: Rc::new(RefCell::new(None)),
            nuke_state,
            defer_smart_order_recovery: defer_risk_limit_commit,
            initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
            startup_deadline: None,
            nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
            close_batch_budget: velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET,
            close_receipt_wait: CLOSE_RECEIPT_WAIT,
            smart_order_manager: Rc::new(RefCell::new(None)),
            active_strategy_instances: Rc::new(RefCell::new(HashMap::new())),
            order_instance_stamps: Rc::new(RefCell::new(HashMap::new())),
            startup_intent_cleanup: Rc::new(RefCell::new(Default::default())),
            blocking_db_ops_in_flight: Rc::new(std::cell::Cell::new(0)),
        };

        Ok(Self { node, ctx })
    }
}
