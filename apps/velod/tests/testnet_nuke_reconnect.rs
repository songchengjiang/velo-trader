//! Explicit opt-in Hyperliquid testnet fault injection. No order creation.
//! Run the compiled test in a dedicated process with --ignored --nocapture.

use anyhow::{Context, Result, ensure};
use nautilus_common::{
    live::try_get_system_command_sender,
    messages::{SystemCommand, system::ReconnectSocket},
};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    enums::{OrderSide, OrderStatus, OrderType},
    identifiers::{AccountId, ClientId, InstrumentId, TraderId},
};
use rust_decimal::Decimal;
use serde_json::json;
use std::{cell::Cell, env, rc::Rc, time::Duration};
use tokio::time::{sleep, timeout};
use velo_command::{
    command::Command,
    protocol::{ExchangeResult, NukeTaskState, RecoveryState},
};
use velo_venues::{HyperliquidAdapter, HyperliquidLiveOptions, VenueCredentials, VenueEnvironment};
use velod::{
    live_host::{LiveNodeContext, LiveNodeHost, LiveNodeHostConfig},
    nuke_manager::{EmergencyFreezeSummary, EmergencyStopParticipant},
};

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const EXECUTION_SOCKET: &str = "hyperliquid-user-streams";

fn emit(value: serde_json::Value) {
    println!("NUKE_EVIDENCE {value}");
}

async fn ready(ctx: &LiveNodeContext) -> Result<()> {
    timeout(Duration::from_secs(80), async {
        loop {
            let r = ctx.recovery_status();
            if r.state == RecoveryState::Ready
                && r.execution_connected
                && r.account_configured
                && r.last_error.is_none()
                && r.pending_count == 0
                && r.native_unconfirmed_count == 0
                && r.orphan_open_order_count == 0
                && ctx.query_positions_from_cache(None).is_ok()
            {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .inspect_err(|_| {
        let r = ctx.recovery_status();
        emit(
            json!({"stage":"ready_timeout","state":r.state,"connected":r.execution_connected,
            "pending":r.pending_count,"unconfirmed":r.native_unconfirmed_count,
            "orphans":r.orphan_open_order_count,"error":r.last_error.is_some()}),
        );
    })
    .context("account not ready")?;
    Ok(())
}

// Require an authoritative, complete all-DEX snapshot as well as the local
// cache. Only the explicitly named, wholly unfilled BTC ALO is eligible.
async fn verify(ctx: &LiveNodeContext, account: &str, expected: Option<&str>) -> Result<()> {
    let adapter = ctx.venue.adapter.as_ref().context("no adapter")?;
    let h = adapter.execution_handle().context("no execution handle")?;
    ensure!(
        h.account_address.eq_ignore_ascii_case(account),
        "account mismatch"
    );
    let generation = h.gates.connection.state().generation;
    let revision = h.gates.private_revision();
    // Reconciliation, preflight and cleanup share the adapter's request quota.
    // Allow a refill for the independent check without extending nuke's deadline.
    let snap = timeout(
        Duration::from_secs(90),
        h.reconnect_snapshot(ClientId::from(ctx.primary_venue.as_str())),
    )
    .await
    .inspect_err(|_| {
        emit(json!({"stage":"snapshot_timeout","generation":generation,"expected":expected}));
    })
    .context("all-DEX verification snapshot timed out")??;
    let mass = snap.mass;
    ensure!(
        mass.venue == ctx.primary_venue
            && snap.account.account_id == ctx.account_id
            && mass.account_id == ctx.account_id
            && mass.reports_complete()
            && mass.lookback_start() == Some(mass.ts_init),
        "invalid venue snapshot"
    );
    ensure!(
        mass.position_reports()
            .values()
            .flatten()
            .all(|p| p.signed_decimal_qty.is_zero()),
        "existing venue position"
    );
    let orders = mass.order_reports();
    ensure!(
        orders.len() == usize::from(expected.is_some()),
        "unexpected venue order count"
    );
    if let Some(id) = expected {
        let order = orders.values().next().context("missing order")?;
        ensure!(
            order.venue_order_id.as_str() == id
                && order.account_id == ctx.account_id
                && order.instrument_id == InstrumentId::from(BTC)
                && order.order_type == OrderType::Limit
                && order.order_side == Some(OrderSide::Buy)
                && order.post_only
                && !order.reduce_only
                && order.filled_qty.is_zero()
                && !order.order_status.is_closed(),
            "not the expected unfilled BTC ALO"
        );
        let live = adapter
            .query_order_status(id)
            .await?
            .context("missing orderStatus")?;
        ensure!(
            live.venue_order_id.as_str() == id
                && live.instrument_id == order.instrument_id
                && !live.order_status.is_closed()
                && live.filled_qty.is_zero()
                && live.post_only
                && !live.reduce_only
                && live.order_side == Some(OrderSide::Buy)
                && live.quantity == order.quantity
                && live.price == order.price,
            "orderStatus changed"
        );
    }
    ensure!(
        adapter
            .query_twap_history()
            .await?
            .iter()
            .all(|t| !t.is_active()),
        "active native TWAP"
    );
    ensure!(
        ctx.query_positions_from_cache(None)
            .is_ok_and(|p| p.is_empty()),
        "unexpected cached position"
    );
    let local = ctx
        .query_open_orders_from_cache(None)
        .map_err(|_| anyhow::anyhow!("order cache unavailable"))?;
    ensure!(
        local.len() == orders.len()
            && local
                .iter()
                .all(|o| Some(o.venue_order_id.as_str()) == expected
                    && o.instrument_id == InstrumentId::from(BTC)
                    && o.filled_qty.is_zero()),
        "open order cache mismatch"
    );
    ensure!(
        h.gates.connection.state().generation == generation
            && h.gates.connection.state().ready
            && h.gates.private_revision() == revision,
        "account changed during verification"
    );
    Ok(())
}

struct ReconnectOnFreeze {
    ctx: LiveNodeContext,
    observed: Cell<bool>,
}

#[async_trait::async_trait(?Send)]
impl EmergencyStopParticipant for ReconnectOnFreeze {
    fn participant_name(&self) -> &'static str {
        "testnet_execution_ws"
    }

    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary {
        let mut summary = EmergencyFreezeSummary {
            participant: self.participant_name().into(),
            ..Default::default()
        };
        let h = self
            .ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        let gate = &h.gates.connection;
        let old = gate.state().generation;
        let mut changes = gate.subscribe();
        let paused = self.ctx.is_nuke_in_progress() && self.ctx.execution.risk_gate.is_paused();
        // LiveNode dispatches this endpoint to SocketControl's registered
        // WebSocketReconnectHandle. The adapter's request_reconnect() only
        // updates ConnectionMode, bypassing the transport's disconnect sink.
        let requested = paused
            && try_get_system_command_sender().is_some_and(|sender| {
                let command = ReconnectSocket::new(
                    self.ctx.trader_id,
                    ClientId::from(self.ctx.primary_venue.as_str()),
                    EXECUTION_SOCKET.into(),
                    get_atomic_clock_realtime().get_time_ns(),
                );
                sender.send(SystemCommand::ReconnectSocket(command)).is_ok()
            });
        let changed = requested
            && matches!(
                timeout(
                    Duration::from_secs(10),
                    changes.wait_for(|s| s.generation != old)
                )
                .await,
                Ok(Ok(_))
            );
        let reads_blocked = self.ctx.query_positions_from_cache(None).is_err();
        emit(
            json!({"stage":"freeze","paused":paused,"requested":requested,"endpoint":EXECUTION_SOCKET,
            "old":old,"new":gate.state().generation,"changed":changed,"reads_blocked":reads_blocked}),
        );
        self.observed.set(changed && reads_blocked);
        if !self.observed.get() {
            summary
                .errors
                .push("did not observe the reconnect barrier".into());
        }
        summary
    }
}

async fn exercise(ctx: LiveNodeContext, account: String, oid: Option<String>) -> Result<()> {
    ctx.wait_until_running(Duration::from_secs(75)).await?;
    ready(&ctx).await?;
    verify(&ctx, &account, oid.as_deref()).await?;
    ensure!(
        !ctx.execution.risk_gate.is_paused(),
        "unexpected initial pause"
    );
    let btc = InstrumentId::from(BTC);
    let adapter = ctx.venue.adapter.as_ref().unwrap();
    let gate = ctx.venue.connection_gate.as_ref().unwrap();
    let before = gate.state().generation;
    emit(json!({"stage":"preflight","oid":oid,"generation":before,"positions":0,"active_twaps":0}));
    let probe = Rc::new(ReconnectOnFreeze {
        ctx: ctx.clone(),
        observed: Cell::new(false),
    });
    let participant: Rc<dyn EmergencyStopParticipant> = probe.clone();
    ctx.register_emergency_participant(Rc::downgrade(&participant));
    let report = ctx
        .nuke_manager()
        .execute_nuke(false, true, Some(btc))
        .await
        .map_err(|_| anyhow::anyhow!("scoped nuke failed"))?;
    drop(participant);
    let stale = report
        .failure_reasons
        .iter()
        .any(|s| s.contains("account_generation"));
    let safe = report.state == NukeTaskState::HaltedForManualReview
        && stale
        && report.verified_at_ms.is_none()
        && report.latched
        && ctx.execution.risk_gate.is_paused()
        && report.close_attempts.is_empty()
        && report.instrument_scope.as_deref() == Some(BTC)
        && report.force_close_all
        && probe.observed.get()
        && report
            .canceled_orders
            .iter()
            .all(|o| o.venue_order_id.as_deref() == oid.as_deref());
    emit(
        json!({"stage":"nuke","state":report.state,"latched":report.latched,
        "attempts": report.close_attempts.len(),"stale_account":stale,"safe":safe,
        "cancellations":report.canceled_orders.iter().map(|o|(&o.venue_order_id,&o.status)).collect::<Vec<_>>()}),
    );
    drop(probe);
    ready(&ctx).await?;
    ensure!(
        gate.state().ready
            && gate.state().generation != before
            && ctx.execution.risk_gate.is_paused(),
        "recovery did not preserve the halt"
    );
    emit(
        json!({"stage":"recovered","generation":gate.state().generation,"ready":true,"paused":true}),
    );
    let mut cancel_ack = true;
    if let Some(id) = oid.as_deref() {
        let status = adapter
            .query_order_status(id)
            .await?
            .context("missing order after recovery")?;
        if !status.order_status.is_closed() {
            // Only a fresh, unchanged, account-wide proof permits a targeted cleanup.
            verify(&ctx, &account, Some(id)).await?;
            let cached = ctx
                .query_order_status(id, Some(btc))?
                .context("missing cached order")?;
            ensure!(
                cached.venue_order_id.as_str() == id
                    && cached.account_id == ctx.account_id
                    && !cached.order_status.is_closed()
                    && cached.filled_qty.is_zero()
                    && ctx.execution.risk_gate.is_paused(),
                "cached cancel target changed"
            );
            // Use the same engine dispatch and event confirmation as 'cancel -s BTC'.
            // A transport-level success does not confirm cancellation in the local cache.
            let reply = ctx
                .execute_manual_command(
                    &Command::Cancel {
                        order_id: id.to_owned(),
                        symbol: Some("BTC".into()),
                    },
                    None,
                )
                .await;
            cancel_ack = matches!(
                reply.as_ref().ok().and_then(|r| r.exchange.as_ref()),
                Some(ExchangeResult::Cancel(c)) if c.order_id == id
            );
            emit(json!({"stage":"targeted_cancel","oid":id,"ack":cancel_ack,
                "error":reply.as_ref().err().map(|e| &e.code)}));
        }
        let mut last = serde_json::Value::Null;
        let mut reconciled = false;
        timeout(Duration::from_secs(30), async {
            loop {
                let venue = adapter.query_order_status(id).await;
                let cache = ctx.query_order_status(id, Some(btc));
                let open = ctx.query_open_orders_from_cache(None);
                let venue_row = venue.as_ref().ok().and_then(Option::as_ref);
                let cached_row = cache.as_ref().ok().and_then(Option::as_ref);
                let canceled = |o: &nautilus_model::reports::OrderStatusReport| {
                    o.order_status == OrderStatus::Canceled && o.venue_order_id.as_str() == id
                        && o.instrument_id == btc && o.account_id == ctx.account_id
                        && o.filled_qty.is_zero()
                };
                let venue_ok = venue_row.is_some_and(canceled);
                let local_ok = cached_row.is_some_and(canceled) && open.as_ref().is_ok_and(Vec::is_empty);
                let sample = json!({"stage":"cancel_check","oid":id,
                    "venue":venue_row.map(|o| o.order_status),"venue_error":venue.is_err(),
                    "venue_unfilled":venue_row.map(|o| o.filled_qty.is_zero()),
                    "cache":cached_row.map(|o| o.order_status),"cache_error":cache.as_ref().err().map(|e| &e.code),
                    "open":open.as_ref().ok().map(Vec::len),"recovery":ctx.recovery_status().state,
                    "generation":gate.state().generation,"venue_ok":venue_ok,"local_ok":local_ok});
                if sample != last {
                    emit(sample.clone());
                    last = sample;
                }
                if venue_ok && local_ok {
                    break;
                }
                // A terminal venue report can race a delayed private stream.
                // Resolve discrepancies through the normal account recovery path,
                // never by replaying a cancel or editing the cache. A missing
                // manual ACK still fails the test even if reconciliation succeeds.
                if venue_ok && !local_ok && !reconciled {
                    reconciled = true;
                    let result = ctx.reconcile_account_recovery().await;
                    emit(json!({"stage":"cancel_reconcile","ok":result.is_ok()}));
                }
                sleep(Duration::from_millis(900)).await;
            }
        })
        .await
        .inspect_err(|_| emit(json!({"stage":"cancel_timeout","last":last})))
        .context("unconfirmed cancellation")?;

        // Each full account check subscribes and unsubscribes for every perp DEX.
        // Subsequent reads can otherwise exhaust the shared WS budget mid-batch
        // and fall back to hundreds of individual REST calls. Wait only after
        // confirming cancellation on both sides, never on the emergency path.
        let generation = gate.state().generation;
        ensure!(
            ctx.execution.risk_gate.is_paused(),
            "pause lost before final check"
        );
        emit(json!({"stage":"snapshot_cooldown","seconds":65,"generation":generation}));
        sleep(Duration::from_secs(65)).await;
        ensure!(
            gate.state().generation == generation && ctx.execution.risk_gate.is_paused(),
            "account connection or pause changed during settlement"
        );
    }
    ready(&ctx).await?;
    verify(&ctx, &account, None).await?;
    ensure!(
        ctx.execution.risk_gate.is_paused()
            && ctx
                .execution
                .risk_gate
                .status()
                .total_open_notional
                .is_zero(),
        "missing pause or residual reservation"
    );
    emit(
        json!({"stage":"final","oid":oid,"flat":true,"paused":true,"reservation":0,"safe":safe && cancel_ack}),
    );
    ensure!(
        cancel_ack,
        "manual cancellation was not confirmed by the local execution engine"
    );
    ensure!(safe, "nuke failed to preserve the safety barrier");
    Ok(())
}

#[test]
#[ignore = "real testnet execution connection, explicit account and order required"]
fn nuke_disconnect_reconnect_testnet() -> Result<()> {
    ensure!(
        env::var("VELO_NUKE_DISCONNECT").as_deref() == Ok("execute-testnet"),
        "missing testnet opt-in"
    );
    ensure!(
        !velo_venues::HYPERLIQUID_LOOPBACK_ONLY,
        "this build is offline-only"
    );
    for name in [
        "HYPERLIQUID_TESTNET_VAULT",
        "HYPERLIQUID_PK",
        "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS",
        "VELO_TESTNET_HTTP_URL",
        "VELO_TESTNET_WS_URL",
    ] {
        ensure!(
            env::var_os(name).is_none(),
            "unexpected account or endpoint override"
        );
    }
    let account = env::var("VELO_NUKE_ACCOUNT")?;
    ensure!(
        account.len() == 42
            && account.starts_with("0x")
            && account[2..].bytes().all(|b| b.is_ascii_hexdigit())
            && env::var("HYPERLIQUID_ACCOUNT_ADDRESS")?.eq_ignore_ascii_case(&account),
        "invalid testnet account"
    );
    let oid = env::var("VELO_NUKE_OID")?;
    let expected = if oid == "flat" {
        None
    } else {
        ensure!(
            oid.parse::<u64>()
                .is_ok_and(|n| n > 0 && n.to_string() == oid),
            "invalid order ID"
        );
        Some(oid)
    };
    let credentials = VenueCredentials {
        api_secret: env::var("HYPERLIQUID_TESTNET_PK")?,
        account_address: Some(account.clone()),
        api_key: None,
        vault_address: None,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    tokio::task::LocalSet::new().block_on(&rt, async move {
        let account_id = AccountId::from("HYPERLIQUID-001");
        let host = LiveNodeHost::build(LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-TESTNET"),
            venue: HyperliquidAdapter::venue_id(),
            venue_env: VenueEnvironment::Testnet,
            account_id,
            live_options: HyperliquidLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(account_id),
                connect_execution: true,
                scheduled_cancel_timeout_secs: None,
                ..Default::default()
            },
            credentials: Some(credentials),
            risk_config_store: None,
            audit_log: None,
            max_order_notional: Some(Decimal::from(16)),
            max_market_exposure: Some(Decimal::from(30)),
            max_account_exposure: Some(Decimal::from(55)),
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        })?;
        let success = Rc::new(Cell::new(false));
        let done = success.clone();
        host.run_hosted(move |ctx| async move {
            exercise(ctx, account, expected).await?;
            done.set(true);
            Ok(())
        })
        .await?;
        ensure!(success.get(), "node stopped early");
        Ok(())
    })
}
