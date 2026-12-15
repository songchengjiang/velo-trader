use std::{cell::RefCell, path::Path, rc::Rc, sync::Arc, time::Duration};

use nautilus_common::{enums::Environment as NautilusEnvironment, msgbus};
use nautilus_live::node::{
    LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
};
use nautilus_model::{
    enums::BookType,
    identifiers::{AccountId, TraderId, Venue},
    types::Money,
};
use nautilus_system::controller::Controller;
use rust_decimal::Decimal;
use tokio::time::Instant;
use velo_engine_core::risk_gate::{RiskAdmissionGate, RiskLimitUpdate};
use velo_storage::{AuditLog, PersistedRiskConfig, RiskConfigStore};
use velo_venues::{
    HyperliquidAdapter, HyperliquidLiveOptions, OrderGate, SimulatedVenueOptions, VenueEnvironment,
};

use crate::manual_desk::{ManualDeskWaiters, VeloManualDesk};

use super::{
    CLOSE_RECEIPT_WAIT, DEFAULT_ORDER_RATE_LIMIT, INITIAL_RECONCILE_GRACE, LiveNodeContext,
    LiveNodeHost, LiveNodeHostConfig, validate_order_rate_limit,
};

fn dispose_newly_installed_message_bus(prior_bus: Option<&Rc<RefCell<msgbus::MessageBus>>>) {
    if let Some(current_bus) = msgbus::try_get_message_bus()
        && prior_bus.is_none_or(|prev| !Rc::ptr_eq(prev, &current_bus))
    {
        current_bus.borrow_mut().dispose();
    }
}

fn build_risk_gate(
    store: Option<RiskConfigStore>,
    audit: Option<AuditLog>,
    clear_limits: bool,
    update: RiskLimitUpdate,
    submit_rate: &str,
) -> anyhow::Result<RiskAdmissionGate> {
    let audit_arc = audit.map(Arc::new);
    let gate = match store {
        Some(s) => {
            let s_arc = Arc::new(s);
            let gate = RiskAdmissionGate::with_store(s_arc, audit_arc)?;
            if clear_limits {
                gate.clear_limits(None).map_err(|e| anyhow::anyhow!(e.message))?;
            }
            if !update.is_empty() {
                gate.configure(update, None).map_err(|e| anyhow::anyhow!(e.message))?;
            }
            gate
        }
        None => {
            let cfg = PersistedRiskConfig {
                max_order_notional: update.max_order_notional,
                max_market_exposure: update.max_market_exposure,
                max_account_exposure: update.max_account_exposure,
                max_adverse_price_bps: update.max_adverse_price_bps,
                max_spread_bps: update.max_spread_bps,
                max_order_submit_rate: Some(submit_rate.to_owned()),
                ..PersistedRiskConfig::default()
            };
            let g = RiskAdmissionGate::in_memory_with_config(cfg).map_err(anyhow::Error::msg)?;
            if let Some(a) = audit_arc { g.with_audit_log(a) } else { g }
        }
    };
    if gate.config().max_order_submit_rate.is_none() {
        let _ = gate.configure(
            RiskLimitUpdate {
                max_order_submit_rate: Some(submit_rate.to_owned()),
                ..RiskLimitUpdate::default()
            },
            None,
        );
    }
    Ok(gate)
}

fn base_node_config(
    trader_id: TraderId,
    reconciliation: bool,
    submit_rate: &str,
    modify_rate: Option<&str>,
    timeouts: (Duration, Duration, Duration, Duration),
) -> anyhow::Result<LiveNodeConfig> {
    let mut cfg = LiveNodeConfig {
        environment: NautilusEnvironment::Live,
        trader_id,
        load_state: false,
        save_state: false,
        exec_engine: LiveExecutionEngineConfig {
            load_cache: false,
            reconciliation,
            ..LiveExecutionEngineConfig::default()
        },
        ..LiveNodeConfig::default()
    };
    cfg.risk_engine.max_order_submit_rate = submit_rate.to_owned();
    if let Some(rate) = modify_rate {
        cfg.risk_engine.max_order_modify_rate =
            validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
    }
    cfg.timeout_connection = timeouts.0;
    cfg.timeout_reconciliation = timeouts.1;
    cfg.timeout_disconnection = timeouts.2;
    cfg.delay_post_stop = timeouts.3;
    Ok(cfg)
}

struct FinalizeArgs {
    trader_id: TraderId,
    venue: Venue,
    account_id: AccountId,
    risk_gate: RiskAdmissionGate,
    audit_log: AuditLog,
    adapter: Option<Arc<HyperliquidAdapter>>,
    connection_gate: Option<OrderGate>,
    recovery_gate: Option<OrderGate>,
    opening_gate: Option<OrderGate>,
    market_gate: Option<OrderGate>,
    live_execution_enabled: bool,
    paper_manual_quotes: bool,
}

fn finalize_node(builder: LiveNodeBuilder, args: FinalizeArgs) -> anyhow::Result<LiveNodeHost> {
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
    let manual_desk = VeloManualDesk::new(manual_waiters.clone(), args.risk_gate.clone());
    if let Err(err) = node.add_strategy(manual_desk) {
        node.dispose();
        return Err(err);
    }

    if let Some(gate) = &args.opening_gate {
        if let Some(connection) = &args.connection_gate {
            gate.bind_account_connection(connection);
        }
        args.risk_gate
            .register_opening_gate(crate::engine_adapters::VenueOpeningGate::into_arc(gate.clone()));
    }

    let node_handle = node.handle();
    let kernel = node.kernel();
    let trader = kernel.trader.clone();
    let controller = Rc::new(RefCell::new(Controller::new(trader.clone(), None)));
    let ctx = LiveNodeContext {
        trader_id: args.trader_id,
        primary_venue: args.venue,
        account_id: args.account_id,
        node_handle,
        controller,
        trader,
        cache: kernel.cache(),
        portfolio: kernel.portfolio.clone(),
        risk_engine: kernel.risk_engine.clone(),
        exec_engine: kernel.exec_engine.clone(),
        data_engine: kernel.data_engine.clone(),
        manual_waiters,
        risk_gate: args.risk_gate,
        audit_log: args.audit_log,
        adapter: args.adapter,
        connection_gate: args.connection_gate,
        recovery_gate: args.recovery_gate,
        opening_gate: args.opening_gate,
        market_gate: args.market_gate,
        live_execution_enabled: args.live_execution_enabled,
        paper_manual_quotes: args.paper_manual_quotes,
        reconcile_lock: Rc::new(tokio::sync::Mutex::new(())),
        last_reconcile_error: Rc::new(RefCell::new(None)),
        nuke_state: Rc::new(crate::nuke_manager::NukeManagerState::new()),
        initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
        startup_deadline: None,
        nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
        close_batch_budget: velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET,
        close_receipt_wait: CLOSE_RECEIPT_WAIT,
    };
    Ok(LiveNodeHost { node, ctx })
}

impl LiveNodeHost {
    /// Builds a live or read-only Hyperliquid [`LiveNodeHost`].
    pub fn build(cfg: LiveNodeHostConfig) -> anyhow::Result<Self> {
        let submit_rate = match cfg.max_order_submit_rate.as_deref() {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        let audit_log = cfg.audit_log.unwrap_or_else(AuditLog::noop);
        let risk_gate = build_risk_gate(
            cfg.risk_config_store,
            Some(audit_log.clone()),
            cfg.clear_risk_limits,
            RiskLimitUpdate {
                max_order_notional: cfg.max_order_notional,
                max_market_exposure: cfg.max_market_exposure,
                max_account_exposure: cfg.max_account_exposure,
                max_adverse_price_bps: cfg.max_adverse_price_bps,
                max_spread_bps: cfg.max_spread_bps,
                ..RiskLimitUpdate::default()
            },
            &submit_rate,
        )?;
        if cfg.live_options.connect_execution {
            risk_gate.set_reconcile_blocking(true);
        }

        let node_cfg = base_node_config(
            cfg.trader_id,
            cfg.live_options.connect_execution,
            &submit_rate,
            cfg.max_order_modify_rate.as_deref(),
            (
                Duration::from_secs(20),
                Duration::from_secs(15),
                Duration::from_secs(5),
                Duration::from_millis(250),
            ),
        )?;
        let builder = LiveNodeBuilder::from_config(node_cfg)?.with_name("VeloLiveNode");
        let reg = HyperliquidAdapter::register_live_clients(
            builder,
            cfg.credentials.as_ref(),
            &cfg.live_options,
        )?;

        finalize_node(
            reg.builder,
            FinalizeArgs {
                trader_id: cfg.trader_id,
                venue: cfg.venue,
                account_id: reg.account_id,
                risk_gate,
                audit_log,
                adapter: Some(reg.adapter),
                connection_gate: reg.connection_gate,
                recovery_gate: reg.recovery_gate,
                opening_gate: reg.opening_gate,
                market_gate: reg.market_gate,
                live_execution_enabled: cfg.live_options.connect_execution,
                paper_manual_quotes: false,
            },
        )
    }

    pub fn set_initial_reconcile_grace(&mut self, grace: Duration) {
        self.ctx.initial_reconcile_grace = grace;
    }

    pub fn set_startup_deadline(&mut self, deadline: Option<Instant>) {
        self.ctx.startup_deadline = deadline;
    }

    pub fn set_nuke_inline_wait(&mut self, wait: Duration) {
        self.ctx.nuke_inline_wait = wait;
    }

    pub fn set_close_batch_budget(&mut self, budget: Duration) {
        self.ctx.close_batch_budget = budget;
    }

    pub fn set_close_receipt_wait(&mut self, wait: Duration) {
        self.ctx.close_receipt_wait = wait;
    }

    pub fn build_paper(
        trader_id: TraderId,
        venue: Venue,
        initial_balance: Money,
        offline: bool,
        live_data_options: Option<HyperliquidLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<Self> {
        Self::build_paper_with_rates(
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

    #[expect(clippy::too_many_arguments)]
    pub fn build_paper_with_rates(
        trader_id: TraderId,
        venue: Venue,
        initial_balance: Money,
        offline: bool,
        live_data_options: Option<HyperliquidLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
    ) -> anyhow::Result<Self> {
        let account_id = AccountId::from(format!("{venue}-PAPER-001").as_str());
        let submit_rate = match max_order_submit_rate {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        let risk_gate = build_risk_gate(
            None,
            None,
            false,
            RiskLimitUpdate {
                max_order_notional,
                max_market_exposure,
                ..RiskLimitUpdate::default()
            },
            &submit_rate,
        )?;
        if offline && std::env::var_os("VELO_PAPER_SIM_STATIC_QUOTES").is_some_and(|v| v == "1") {
            risk_gate.set_price_freshness_budget(Some(Duration::from_secs(3600)));
        }
        let node_cfg = base_node_config(
            trader_id,
            false,
            &submit_rate,
            max_order_modify_rate,
            (
                Duration::from_secs(15),
                Duration::from_secs(5),
                Duration::from_secs(5),
                Duration::from_millis(100),
            ),
        )?;
        let mut builder = LiveNodeBuilder::from_config(node_cfg)?.with_name("VeloPaperNode");
        let sim_venue = HyperliquidAdapter::build_simulated_venue(&SimulatedVenueOptions {
            starting_balances: vec![initial_balance],
            default_leverage: Decimal::ONE,
            book_type: BookType::L1_MBP,
        })?;

        let (adapter, market_gate) = if offline {
            builder = builder.add_data_client(
                Some(venue.as_str().to_owned()),
                Box::new(crate::paper_sim::FixtureDataClientFactory),
                Box::new(crate::paper_sim::FixtureDataClientConfig {
                    venue,
                    tick_interval: if std::env::var_os("VELO_PAPER_SIM_STATIC_QUOTES")
                        .is_some_and(|v| v == "1")
                    {
                        Duration::ZERO
                    } else {
                        Duration::from_millis(100)
                    },
                    fail_connect_error: None,
                }),
            )?;
            (None, None)
        } else {
            let mut opts = live_data_options.unwrap_or_default();
            opts.environment = VenueEnvironment::Paper;
            opts.connect_execution = false;
            opts.account_id = Some(account_id);
            let reg = HyperliquidAdapter::register_live_clients(builder, None, &opts)?;
            builder = reg.builder;
            (Some(reg.adapter), reg.market_gate)
        };

        builder = builder.add_simulated_exec_client(
            Some(venue.as_str().to_owned()),
            Box::new(crate::paper_sim::VeloPaperExecClientFactory),
            Box::new(crate::paper_sim::VeloPaperExecConfig { account_id, sim_venue }),
        )?;

        finalize_node(
            builder,
            FinalizeArgs {
                trader_id,
                venue,
                account_id,
                risk_gate,
                audit_log: AuditLog::noop(),
                adapter,
                connection_gate: None,
                recovery_gate: None,
                opening_gate: None,
                market_gate,
                live_execution_enabled: false,
                paper_manual_quotes: true,
            },
        )
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn build_offline_live_for_test(
        trader_id: TraderId,
        venue: Venue,
        account_id: AccountId,
        connect_execution: bool,
        risk_config_path: Option<&Path>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        clear_risk_limits: bool,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
        fail_connect_error: Option<String>,
    ) -> anyhow::Result<Self> {
        let submit_rate = match max_order_submit_rate {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        let risk_gate = build_risk_gate(
            risk_config_path.map(RiskConfigStore::new),
            None,
            clear_risk_limits,
            RiskLimitUpdate {
                max_order_notional,
                max_market_exposure,
                ..RiskLimitUpdate::default()
            },
            &submit_rate,
        )?;
        let node_cfg = base_node_config(
            trader_id,
            false,
            &submit_rate,
            max_order_modify_rate,
            (
                Duration::from_secs(5),
                Duration::from_secs(2),
                Duration::from_secs(2),
                Duration::from_millis(25),
            ),
        )?;
        let mut builder = LiveNodeBuilder::from_config(node_cfg)?.with_name("VeloTestLiveNode");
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
            let sim_venue = HyperliquidAdapter::build_simulated_venue(&SimulatedVenueOptions {
                starting_balances: vec![Money::from("100000 USDC")],
                default_leverage: Decimal::ONE,
                book_type: BookType::L1_MBP,
            })?;
            builder = builder.add_simulated_exec_client(
                Some(venue.as_str().to_owned()),
                Box::new(crate::paper_sim::VeloPaperExecClientFactory),
                Box::new(crate::paper_sim::VeloPaperExecConfig { account_id, sim_venue }),
            )?;
        }
        finalize_node(
            builder,
            FinalizeArgs {
                trader_id,
                venue,
                account_id,
                risk_gate,
                audit_log: AuditLog::noop(),
                adapter: None,
                connection_gate: None,
                recovery_gate: None,
                opening_gate: None,
                market_gate: None,
                live_execution_enabled: connect_execution,
                paper_manual_quotes: false,
            },
        )
    }
}
