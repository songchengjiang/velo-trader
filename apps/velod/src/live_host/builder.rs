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
use velo_live_core::risk_supervisor::{LiveRiskSupervisor, RiskLimitUpdate};
use velo_storage::{AuditLog, PersistedRiskConfig, RiskConfigStore};
use velo_venues::{
    HyperliquidAdapter, HyperliquidLiveOptions, OrderGate, SimulatedVenueOptions, VenueEnvironment,
};
use velo_venues_core::funding::FundingWindow;

use crate::{
    manual_desk::{ManualDeskWaiters, VeloManualDesk},
    paper_sim::{
        FixtureDataClientConfig, FixtureDataClientFactory, VeloPaperExecClientFactory,
        VeloPaperExecConfig,
    },
};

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

fn resolve_submit_rate(rate: Option<&str>) -> anyhow::Result<String> {
    match rate {
        Some(r) => validate_order_rate_limit(r).map_err(|e| anyhow::anyhow!(e)),
        None => Ok(DEFAULT_ORDER_RATE_LIMIT.to_owned()),
    }
}

fn build_risk_gate(
    store: Option<RiskConfigStore>,
    audit: Option<AuditLog>,
    clear_limits: bool,
    update: RiskLimitUpdate,
    submit_rate: &str,
) -> anyhow::Result<LiveRiskSupervisor> {
    let audit_arc = audit.map(Arc::new);
    let gate = match store {
        Some(s) => {
            #[cfg(not(test))]
            let gate = LiveRiskSupervisor::with_store(Arc::new(s), audit_arc)?;
            #[cfg(test)]
            let gate = LiveRiskSupervisor::with_store_on_repair(
                Arc::new(s),
                audit_arc,
                super::tests::startup_risk::on_repair,
            )?;
            if clear_limits {
                gate.clear_startup_limits()
                    .map_err(|e| anyhow::anyhow!(e.message))?;
            }
            if !update.is_empty() {
                gate.configure(update, None)
                    .map_err(|e| anyhow::anyhow!(e.message))?;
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
            let g = LiveRiskSupervisor::in_memory_with_config(cfg).map_err(anyhow::Error::msg)?;
            if let Some(a) = audit_arc {
                g.with_audit_log(a)
            } else {
                g
            }
        }
    };
    if gate.config().max_order_submit_rate.is_none() {
        gate.configure(
            RiskLimitUpdate {
                max_order_submit_rate: Some(submit_rate.to_owned()),
                ..Default::default()
            },
            None,
        )
        .map_err(|e| anyhow::anyhow!(e.message))?;
    }
    Ok(gate)
}

fn base_node_config(
    trader_id: TraderId,
    reconciliation: bool,
    submit_rate: &str,
    modify_rate: Option<&str>,
    (conn, recon, disc, post_stop): (Duration, Duration, Duration, Duration),
) -> anyhow::Result<LiveNodeConfig> {
    let mut cfg = LiveNodeConfig {
        environment: NautilusEnvironment::Live,
        trader_id,
        load_state: false,
        save_state: false,
        exec_engine: LiveExecutionEngineConfig {
            load_cache: false,
            reconciliation,
            // Bootstrap from current positions and open orders. A bounded fill
            // history can start with a close and leave a phantom position.
            reconciliation_lookback_mins: reconciliation.then_some(0),
            ..Default::default()
        },
        timeout_connection: conn,
        timeout_reconciliation: recon,
        timeout_disconnection: disc,
        delay_post_stop: post_stop,
        ..LiveNodeConfig::default()
    };
    // Match replay: no internal bar without raw updates in the interval.
    cfg.data_engine.time_bars_build_with_no_updates = false;
    cfg.risk_engine.max_order_submit_rate = submit_rate.to_owned();
    if let Some(rate) = modify_rate {
        cfg.risk_engine.max_order_modify_rate =
            validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
    }
    Ok(cfg)
}

fn add_fixture_data_client(
    builder: LiveNodeBuilder,
    venue: Venue,
    tick_interval: Duration,
    fail_connect_error: Option<String>,
) -> anyhow::Result<LiveNodeBuilder> {
    builder.add_data_client(
        Some(venue.as_str().to_owned()),
        Box::new(FixtureDataClientFactory),
        Box::new(FixtureDataClientConfig {
            venue,
            tick_interval,
            fail_connect_error,
        }),
    )
}

fn add_paper_exec_client(
    builder: LiveNodeBuilder,
    venue: Venue,
    account_id: AccountId,
    initial_balance: Money,
    funding: Option<(FundingWindow, std::sync::Arc<std::sync::atomic::AtomicBool>)>,
    risk_gate: LiveRiskSupervisor,
    failure: Rc<RefCell<Option<String>>>,
) -> anyhow::Result<LiveNodeBuilder> {
    let sim_venue = HyperliquidAdapter::build_simulated_venue(&SimulatedVenueOptions {
        starting_balances: vec![initial_balance],
        default_leverage: Decimal::ONE,
        book_type: BookType::L2_MBP,
        ..Default::default()
    })?;
    builder.add_simulated_exec_client(
        Some(venue.as_str().to_owned()),
        Box::new(VeloPaperExecClientFactory),
        Box::new(VeloPaperExecConfig {
            account_id,
            sim_venue,
            funding,
            risk_gate,
            failure,
        }),
    )
}

struct FinalizeArgs {
    trader_id: TraderId,
    venue: Venue,
    account_id: AccountId,
    risk_gate: LiveRiskSupervisor,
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
    if let Err(err) = node.add_strategy(VeloManualDesk::new(
        manual_waiters,
        args.risk_gate.guard().clone(),
    )) {
        node.dispose();
        return Err(err);
    }
    if let Some(gate) = &args.opening_gate {
        if let Some(connection) = &args.connection_gate {
            gate.bind_account_connection(connection);
            let snapshot = gate.clone();
            let commit = gate.clone();
            args.risk_gate.bind_account_snapshot(
                move || snapshot.account_snapshot_epoch(),
                move |epoch, unlink| commit.with_current_account_snapshot(epoch, unlink),
            );
        }
        args.risk_gate
            .register_opening_gate(crate::engine_adapters::VenueOpeningGate::into_arc(
                gate.clone(),
            ));
    }
    let (node_handle, kernel) = (node.handle(), node.kernel());
    let trader = kernel.trader.clone();
    let ctx = LiveNodeContext {
        trader_id: args.trader_id,
        primary_venue: args.venue,
        account_id: args.account_id,
        node: Rc::new(super::NautilusHandles {
            node_handle,
            controller: Rc::new(RefCell::new(Controller::new(trader, None))),
            cache: kernel.cache(),
            portfolio: kernel.portfolio.clone(),
            risk_engine: kernel.risk_engine.clone(),
            exec_engine: kernel.exec_engine.clone(),
            data_engine: kernel.data_engine.clone(),
            clock: kernel.clock(),
        }),
        execution: super::ExecutionControls {
            state_version: args.risk_gate.state_version(),
            risk_gate: args.risk_gate,
            audit_log: args.audit_log,
            quote_audit: Rc::default(),
            reconcile_lock: Rc::default(),
            twaps: Rc::default(),
            execution_revision: Rc::default(),
            last_reconcile_error: Rc::new(RefCell::new(None)),
            fault_orders: Rc::default(),
            nuke_state: Rc::new(crate::nuke_manager::NukeManagerState::new()),
        },
        venue: super::VenueRuntime {
            adapter: args.adapter,
            connection_gate: args.connection_gate,
            recovery_gate: args.recovery_gate,
            opening_gate: args.opening_gate,
            market_gate: args.market_gate,
            live_execution_enabled: args.live_execution_enabled,
            paper_funding_unsettled: None,
        },
        market: Rc::new(super::MarketFeedState {
            paper_manual_quotes: args.paper_manual_quotes,
            manual_markets: Default::default(),
            book_receipts: Default::default(),
        }),
        timeouts: super::HostTimeouts {
            initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
            startup_deadline: None,
            nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
            close_batch_budget: velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET,
            close_receipt_wait: CLOSE_RECEIPT_WAIT,
        },
    };
    Ok(LiveNodeHost { node, ctx })
}

// Only the risk inputs cross threads. Keep venue credentials and all
// thread-local Nautilus objects on the caller's thread.
fn live_risk_loader(
    cfg: &mut LiveNodeHostConfig,
) -> impl FnOnce() -> anyhow::Result<(LiveRiskSupervisor, AuditLog, String)> + use<> {
    let mut store = cfg.risk_config_store.take();
    let address = cfg
        .credentials
        .as_ref()
        .and_then(|c| c.account_address.clone());
    let audit = cfg.audit_log.take();
    let rate = cfg.max_order_submit_rate.take();
    let clear = cfg.clear_risk_limits;
    let limits = RiskLimitUpdate {
        max_order_notional: cfg.max_order_notional,
        max_market_exposure: cfg.max_market_exposure,
        max_account_exposure: cfg.max_account_exposure,
        max_adverse_price_bps: cfg.max_adverse_price_bps,
        max_spread_bps: cfg.max_spread_bps,
        ..Default::default()
    };
    move || {
        let rate = resolve_submit_rate(rate.as_deref())?;
        let audit = audit.unwrap_or_else(AuditLog::noop);
        if let (Some(store), Some(address)) = (&mut store, address) {
            store.scope_checkpoint(&address)?;
        }
        let gate = build_risk_gate(store, Some(audit.clone()), clear, limits, &rate)?;
        Ok((gate, audit, rate))
    }
}

impl LiveNodeHost {
    /// Synchronous callers must load persisted risk before entering Tokio.
    pub fn build(mut cfg: LiveNodeHostConfig) -> anyhow::Result<Self> {
        anyhow::ensure!(
            cfg.risk_config_store.is_none() || tokio::runtime::Handle::try_current().is_err(),
            "Use LiveNodeHost::build_async for persisted risk inside Tokio"
        );
        let (gate, audit, rate) = live_risk_loader(&mut cfg)()?;
        Self::build_live(cfg, gate, audit, rate)
    }

    /// Finish all risk reads, recovery writes and checkpoints before installing
    /// the thread-local message bus or registering any clients.
    pub async fn build_async(mut cfg: LiveNodeHostConfig) -> anyhow::Result<Self> {
        let (gate, audit, rate) = tokio::task::spawn_blocking(live_risk_loader(&mut cfg)).await??;
        // Keep the final writer references off the local error path. Dropping
        // the last guard can flush a checkpoint and join the writer.
        let result = Self::build_live(cfg, gate.clone(), audit.clone(), rate);
        if result.is_err() {
            tokio::task::spawn_blocking(move || drop((gate, audit))).await?;
        }
        result
    }

    /// Preserve the final CLI override step, after node construction and
    /// before starting the host. A failed override cannot return a usable node.
    pub async fn with_startup_limits(self, extra: RiskLimitUpdate) -> Result<Self, String> {
        let gate = self.ctx.execution.risk_gate.clone();
        let result = tokio::task::spawn_blocking(move || gate.configure(extra, None))
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r.map_err(|e| e.message));
        if let Err(error) = result {
            let gate = self.ctx.execution.risk_gate.clone();
            let audit = self.ctx.execution.audit_log.clone();
            drop(self);
            tokio::task::spawn_blocking(move || drop((gate, audit)))
                .await
                .map_err(|e| e.to_string())?;
            return Err(error);
        }
        Ok(self)
    }

    fn build_live(
        cfg: LiveNodeHostConfig,
        risk_gate: LiveRiskSupervisor,
        audit_log: AuditLog,
        submit_rate: String,
    ) -> anyhow::Result<Self> {
        if cfg.live_options.connect_execution {
            risk_gate.set_reconcile_blocking(true);
        }
        let mut node_cfg = base_node_config(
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
        // A cancel-replace can fill on both venue IDs. Preserve the original
        // target and book every distinct trade (including its fee) while the
        // adapter fences openings and requests an account verification.
        node_cfg.exec_engine.allow_overfills = cfg.live_options.connect_execution;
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
        self.ctx.timeouts.initial_reconcile_grace = grace;
    }
    pub fn set_startup_deadline(&mut self, deadline: Option<Instant>) {
        self.ctx.timeouts.startup_deadline = deadline;
    }
    pub fn set_nuke_inline_wait(&mut self, wait: Duration) {
        self.ctx.timeouts.nuke_inline_wait = wait;
    }
    pub fn set_close_batch_budget(&mut self, budget: Duration) {
        self.ctx.timeouts.close_batch_budget = budget;
    }
    pub fn set_close_receipt_wait(&mut self, wait: Duration) {
        self.ctx.timeouts.close_receipt_wait = wait;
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
        Self::build_paper_with_settlement(
            trader_id,
            venue,
            initial_balance,
            offline,
            live_data_options,
            max_order_notional,
            max_market_exposure,
            max_order_submit_rate,
            max_order_modify_rate,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub fn build_paper_with_settlement(
        trader_id: TraderId,
        venue: Venue,
        initial_balance: Money,
        offline: bool,
        live_data_options: Option<HyperliquidLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
        funding: Option<FundingWindow>,
    ) -> anyhow::Result<Self> {
        Self::build_audited_paper(
            trader_id,
            venue,
            initial_balance,
            offline,
            live_data_options,
            max_order_notional,
            max_market_exposure,
            max_order_submit_rate,
            max_order_modify_rate,
            funding,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub fn build_audited_paper(
        trader_id: TraderId,
        venue: Venue,
        initial_balance: Money,
        offline: bool,
        live_data_options: Option<HyperliquidLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
        funding: Option<FundingWindow>,
        audit: Option<AuditLog>,
    ) -> anyhow::Result<Self> {
        let account_id = AccountId::from(format!("{venue}-PAPER-001").as_str());
        let submit_rate = resolve_submit_rate(max_order_submit_rate)?;
        let risk_gate = build_risk_gate(
            None,
            audit.clone(),
            false,
            RiskLimitUpdate {
                max_order_notional,
                max_market_exposure,
                ..Default::default()
            },
            &submit_rate,
        )?;
        let static_quotes =
            std::env::var_os("VELO_PAPER_SIM_STATIC_QUOTES").is_some_and(|v| v == "1");
        if offline && static_quotes && !crate::paper_sim::feed::enabled() {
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
        let (adapter, market_gate) = if offline {
            builder = add_fixture_data_client(
                builder,
                venue,
                if static_quotes || crate::paper_sim::feed::enabled() {
                    Duration::ZERO
                } else {
                    Duration::from_millis(100)
                },
                None,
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
        let unsettled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        if let Some(window) = &funding {
            let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ms();
            anyhow::ensure!(
                window.from_ms <= now && now < window.to_ms,
                "Paper funding window does not cover startup"
            );
        }
        let failure = Rc::new(RefCell::new(None));
        builder = add_paper_exec_client(
            builder,
            venue,
            account_id,
            initial_balance,
            funding.map(|w| (w, unsettled.clone())),
            risk_gate.clone(),
            failure.clone(),
        )?;
        let mut host = finalize_node(
            builder,
            FinalizeArgs {
                trader_id,
                venue,
                account_id,
                risk_gate,
                audit_log: audit.unwrap_or_else(AuditLog::noop),
                adapter,
                connection_gate: None,
                recovery_gate: None,
                opening_gate: None,
                market_gate,
                live_execution_enabled: false,
                paper_manual_quotes: true,
            },
        )?;
        host.ctx.execution.last_reconcile_error = failure;
        host.ctx.venue.paper_funding_unsettled = Some(unsettled);
        Ok(host)
    }

    #[doc(hidden)]
    #[expect(clippy::too_many_arguments)]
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
        anyhow::ensure!(
            risk_config_path.is_none() || tokio::runtime::Handle::try_current().is_err(),
            "Load persisted fixture risk before entering Tokio"
        );
        let submit_rate = resolve_submit_rate(max_order_submit_rate)?;
        let risk_gate = build_risk_gate(
            risk_config_path.map(RiskConfigStore::new),
            None,
            clear_risk_limits,
            RiskLimitUpdate {
                max_order_notional,
                max_market_exposure,
                ..Default::default()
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
        builder = add_fixture_data_client(
            builder,
            venue,
            Duration::from_millis(50),
            fail_connect_error,
        )?;
        let failure = Rc::new(RefCell::new(None));
        if connect_execution {
            builder = add_paper_exec_client(
                builder,
                venue,
                account_id,
                Money::from("100000 USDC"),
                None,
                risk_gate.clone(),
                failure.clone(),
            )?;
        }
        let mut host = finalize_node(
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
        )?;
        if connect_execution {
            host.ctx.execution.last_reconcile_error = failure;
        }
        Ok(host)
    }
}
