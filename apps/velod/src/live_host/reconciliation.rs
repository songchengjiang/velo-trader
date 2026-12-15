use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use nautilus_common::{
    cache::Cache,
    msgbus::{self, switchboard, typed_handler::TypedHandler},
};
use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderStatus},
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::time::{Instant, timeout};
use velo_command::protocol::{
    CommandError, NATIVE_TWAP_PRICE_NOTICE, RecoveryStatus, TwapCancelResult, TwapPlacedResult,
};
use velo_engine_core::risk_gate::{
    AccountPositionSync, NativeTwap, OrderBookFreshness, RiskAdmissionGate,
    extract_opening_price_checks,
};
use velo_storage::{deterministic_cloid_hex, persisted_to_parent};
use velo_venues::{OrderDenial, OrderGate, OrderGuard, VenueTwapParams};

use super::{LiveNodeContext, VENUE_QUERY_TIMEOUT, venue_err_to_cmd};

/// Minimum floor for account-wide multi-clearinghouse position snapshot reconciliation (covers
/// 1–16 DEXes and normal `allDexsClearinghouseState` WS snapshots). Larger DEX counts scale by
/// wave count (`4s WS + ceil(dexes / 16) * 6s + 5s`) so high-fan-out HTTP fallbacks complete
/// cleanly instead of looping on a fixed 20s timeout.
const ACCOUNT_RECONCILE_POSITION_TIMEOUT: Duration = Duration::from_secs(20);
/// Headroom reserved before `startup_deadline` so `initial_ready_tx` always fires strictly prior
/// to `connect`'s timeout when baseline startup consumes most of the budget.
const READY_SIGNAL_HEADROOM: Duration = Duration::from_secs(1);
/// Wave concurrency matching `velo-venues`'s multi-DEX HTTP fallback concurrency.
const POSITION_SNAPSHOT_WAVE_CONCURRENCY: usize = 16;
/// Per-wave worst-case HTTP budget matching `velo-venues`'s per-DEX timeout (6s).
const POSITION_SNAPSHOT_PER_WAVE_SECS: u64 = 6;
/// WS primary attempt timeout (4s) + safety cushion (5s) added to wave-scaled HTTP fallback budget.
const POSITION_SNAPSHOT_WS_AND_CUSHION_SECS: u64 = 4 + 5;

pub(crate) fn compute_effective_reconcile_grace(
    configured_grace: Duration,
    startup_deadline: Option<Instant>,
    now: Instant,
) -> Duration {
    let Some(deadline) = startup_deadline else {
        return configured_grace;
    };
    let remaining = deadline.saturating_duration_since(now);
    if remaining <= READY_SIGNAL_HEADROOM {
        return Duration::ZERO;
    }
    let headroom = READY_SIGNAL_HEADROOM.min(remaining / 4);
    configured_grace.min(remaining.saturating_sub(headroom))
}

pub(crate) fn count_clearinghouse_dexes(instruments: &[InstrumentAny]) -> usize {
    let mut dexes: std::collections::HashSet<Option<String>> = std::collections::HashSet::new();
    for inst in instruments {
        if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
            let raw = inst.raw_symbol();
            let raw_str = raw.as_str();
            let dex = if raw_str.starts_with("vntls:") {
                None
            } else {
                raw_str
                    .split_once(':')
                    .and_then(|(d, _)| (!d.is_empty()).then(|| d.to_string()))
            };
            dexes.insert(dex);
        }
    }
    dexes.len().max(1)
}

pub(crate) fn position_snapshot_timeout_for_dexes(dex_count: usize) -> Duration {
    let waves = dex_count
        .max(1)
        .div_ceil(POSITION_SNAPSHOT_WAVE_CONCURRENCY);
    ACCOUNT_RECONCILE_POSITION_TIMEOUT.max(Duration::from_secs(
        POSITION_SNAPSHOT_WS_AND_CUSHION_SECS + (waves as u64) * POSITION_SNAPSHOT_PER_WAVE_SECS,
    ))
}

pub(crate) fn position_snapshot_timeout_for_instruments(instruments: &[InstrumentAny]) -> Duration {
    super::position_snapshot_timeout_for_dexes(super::count_clearinghouse_dexes(instruments))
}

/// Invalidate the queued request on a bad quote, even if a tight quote follows it.
/// The local message bus owns the callback and only the thread-safe gate crosses to the writer.
struct NativeTwapBookWatch {
    topic: String,
    handler: TypedHandler<QuoteTick>,
    gate: OrderGate,
}

impl NativeTwapBookWatch {
    fn subscribe(instrument_id: InstrumentId, risk: RiskAdmissionGate) -> Self {
        let gate = OrderGate::new(OrderDenial::BookInvalidated);
        gate.open(gate.state().generation);
        let update_gate = gate.clone();
        let handler = TypedHandler::from(move |quote: &QuoteTick| {
            let now = get_atomic_clock_realtime().get_time_ns().as_u64();
            let book = OrderBookFreshness::healthy(Some(*quote), now);
            if risk.check_native_twap_book(instrument_id, &book).is_err() {
                update_gate.close();
            }
        });
        let topic = switchboard::get_quotes_topic(instrument_id).to_string();
        msgbus::subscribe_quotes(topic.as_str().into(), handler.clone(), None);
        Self {
            topic,
            handler,
            gate,
        }
    }
}

impl Drop for NativeTwapBookWatch {
    fn drop(&mut self) {
        msgbus::unsubscribe_quotes(self.topic.as_str().into(), &self.handler);
    }
}

pub(super) fn native_twap_diagnostic(mut err: CommandError) -> CommandError {
    err.message.push(' ');
    err.message.push_str(NATIVE_TWAP_PRICE_NOTICE);
    err
}

impl LiveNodeContext {
    /// Explicitly resolves an unconfirmed `OutcomeUnknown` native TWAP attempt after operator
    /// verification against venue `twapHistory`:
    ///
    /// - `Some(venue_twap_id)`: persists `venue_order_id` to SQLite, promotes the unknown
    ///   reservation into a tracked `ActiveNativeTwap::Running` entry under `venue_twap_id`, and
    ///   runs authoritative `twapHistory` + quiescent post-terminal position-sync reconciliation.
    /// - `None`: persists `"operator_confirmed_not_accepted"` to SQLite and clears the unknown
    ///   reservation.
    pub async fn resolve_unknown_native_twap(
        &self,
        attempt_seq: i64,
        twap_id: Option<u64>,
        instrument_hint: Option<&str>,
    ) -> Result<RecoveryStatus, CommandError> {
        let Some(db) = self.intent_db.clone() else {
            return Err(CommandError::new(
                "unsupported_command",
                "Intent database is not configured in this mode",
            ));
        };
        let pending = {
            let _guard = self.enter_blocking_db_op();
            let db_for_read = db.clone();
            tokio::task::spawn_blocking(move || db_for_read.pending_native_attempts())
                .await
                .map_err(|e| {
                    CommandError::new("journal_error", format!("journal task failed: {e}"))
                })?
                .map_err(|e| CommandError::new("journal_error", e.to_string()))?
        };
        let attempt = pending
            .into_iter()
            .find(|a| a.sequence == attempt_seq)
            .ok_or_else(|| {
                CommandError::new(
                    "not_found",
                    format!(
                        "No pending OutcomeUnknown native attempt found for sequence {attempt_seq}"
                    ),
                )
            })?;
        if !attempt.intent.starts_with("twap ") {
            return Err(CommandError::new(
                "invalid_input",
                format!("Pending attempt {attempt_seq} is not a native TWAP attempt"),
            ));
        }
        let cid = ClientOrderId::from(format!("TWAP-UNKNOWN-{attempt_seq}").as_str());

        match twap_id {
            Some(tid) => {
                let known_ids = {
                    let _guard = self.enter_blocking_db_op();
                    let db_for_read = db.clone();
                    tokio::task::spawn_blocking(move || db_for_read.known_native_venue_order_ids())
                        .await
                        .map_err(|e| {
                            CommandError::new("journal_error", format!("journal task failed: {e}"))
                        })?
                        .map_err(|e| CommandError::new("journal_error", e.to_string()))?
                };
                if known_ids.contains(&tid.to_string()) {
                    return Err(CommandError::new(
                        "invalid_input",
                        format!("Venue TWAP id {tid} is already bound to another attempt"),
                    ));
                }
                let inst = if let Ok(inst_id) = attempt.instrument_id.parse::<InstrumentId>() {
                    self.cache
                        .borrow()
                        .instrument(&inst_id)
                        .cloned()
                        .ok_or_else(|| {
                            CommandError::new(
                                "unknown_instrument",
                                format!("Instrument {inst_id} not loaded in cache"),
                            )
                        })?
                } else {
                    self.resolve_instrument(instrument_hint.unwrap_or("BTC"))?
                };
                {
                    let _guard = self.enter_blocking_db_op();
                    let db_for_write = db.clone();
                    let tid_str = tid.to_string();
                    tokio::task::spawn_blocking(move || {
                        db_for_write.resolve_native_accepted(attempt_seq, &tid_str)
                    })
                    .await
                    .map_err(|e| {
                        CommandError::new("journal_error", format!("journal task failed: {e}"))
                    })?
                    .map_err(|e| CommandError::new("journal_error", e.to_string()))?;
                }
                if let Some(owner) = self
                    .strategy_pending_native_twaps
                    .borrow_mut()
                    .remove(&attempt_seq)
                {
                    self.strategy_native_twaps
                        .borrow_mut()
                        .insert((owner.identity.owner_strategy_id, tid), owner);
                }
                self.risk_gate.bind_unknown_native_twap(&cid, tid);
                self.reconcile_active_native_twaps(&inst).await;
            }
            None => {
                {
                    let _guard = self.enter_blocking_db_op();
                    let db_for_write = db.clone();
                    tokio::task::spawn_blocking(move || {
                        db_for_write
                            .resolve_native_rejected(attempt_seq, "operator_confirmed_not_accepted")
                    })
                    .await
                    .map_err(|e| {
                        CommandError::new("journal_error", format!("journal task failed: {e}"))
                    })?
                    .map_err(|e| CommandError::new("journal_error", e.to_string()))?;
                }
                self.strategy_pending_native_twaps
                    .borrow_mut()
                    .remove(&attempt_seq);
                self.risk_gate.dismiss_unknown_native_twap(&cid);
            }
        }

        Ok(self.recovery_status_async().await)
    }

    /// Persists a confirmed zero-send or venue-rejected native TWAP rejection to SQLite,
    /// strictly awaiting and verifying that `resolve_native_rejected` committed to that exact
    /// SQLite row BEFORE clearing `strategy_pending_native_twaps` and releasing `twap_cid`.
    ///
    /// If `resolve_native_rejected` fails to commit even after bounded retry, preserves
    /// `OutcomeUnknown` pending reconciliation (keeping `strategy_pending_native_twaps` and
    /// fail-closed unknown TWAP risk exposure intact) instead of silently ignoring the write
    /// error.
    #[expect(clippy::too_many_arguments)]
    async fn finalize_confirmed_rejected_native_twap(
        &self,
        inst: &InstrumentAny,
        twap_cid: ClientOrderId,
        attempt_seq: Option<i64>,
        qty: Quantity,
        exposure_price: Option<Decimal>,
        reduce_only: bool,
        reason: &str,
    ) -> Result<(), String> {
        const MAX_REJECT_PERSIST_ATTEMPTS: usize = 3;
        if let (Some(db), Some(seq)) = (self.intent_db.clone(), attempt_seq) {
            let mut last_err = None;
            for attempt in 0..MAX_REJECT_PERSIST_ATTEMPTS {
                let res = {
                    let _guard = self.enter_blocking_db_op();
                    let db_for_write = db.clone();
                    let reason_owned = reason.to_owned();
                    tokio::task::spawn_blocking(move || {
                        db_for_write.resolve_native_rejected(seq, &reason_owned)
                    })
                    .await
                };
                match res {
                    Ok(Ok(())) => {
                        last_err = None;
                        break;
                    }
                    Ok(Err(err)) => {
                        last_err = Some(err.to_string());
                    }
                    Err(join_err) => {
                        last_err = Some(format!("rejection persistence task failed: {join_err}"));
                    }
                }
                if attempt + 1 < MAX_REJECT_PERSIST_ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
            if let Some(err_msg) = last_err {
                // Fail-closed: SQLite did NOT commit the rejection row, so preserve
                // `OutcomeUnknown` pending reconciliation and keep exposure reserved.
                if !reduce_only {
                    let unknown_cid = ClientOrderId::from(format!("TWAP-UNKNOWN-{seq}").as_str());
                    self.risk_gate.mark_reserved_native_twap_unknown(
                        twap_cid,
                        crate::risk_gate::UnknownNativeTwapInput {
                            cid: unknown_cid,
                            attempt_seq: Some(seq),
                            instrument_id: inst.id(),
                            qty: Some(qty.as_decimal()),
                            fallback_ref_px: exposure_price.expect("opening TWAP has a valuation"),
                        },
                    );
                }
                return Err(err_msg);
            }
            self.strategy_pending_native_twaps.borrow_mut().remove(&seq);
        }
        self.risk_gate.release(&twap_cid);
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn execute_native_twap(
        &self,
        inst: &InstrumentAny,
        side: OrderSide,
        qty: Quantity,
        minutes: u32,
        randomize: bool,
        reduce_only: bool,
        strategy_owner: Option<super::NativeTwapOwner>,
    ) -> Result<TwapPlacedResult, CommandError> {
        let ext = self.require_extension(inst.id().venue)?;
        let quote = self.query_quote(inst).await.ok();
        let twap_cid =
            ClientOrderId::from(format!("TWAP-{}", nautilus_core::UUID4::new()).as_str());
        let twap = NativeTwap {
            client_order_id: twap_cid,
            instrument_id: inst.id(),
            side,
            quantity: qty.as_decimal(),
            reduce_only,
        };
        // Only native twapOrder lacks a limit-price field. Quote prices value exposure only.
        let admitted = self
            .admit_core_with_reconcile(inst, !reduce_only, |cache| {
                let book = self.order_book_freshness(inst.id(), quote);
                self.risk_gate.admit_native_twap(cache, &twap, &book)
            })
            .await?;
        let mut exposure_price = admitted.map(|v| v.exposure_price);

        // Persist native attempt before dispatch for crash recovery, offloaded onto
        // `spawn_blocking` so the single-threaded `LocalSet` stays responsive while strictly
        // preserving persist-before-send.
        let attempt_intent = if reduce_only {
            format!("twap {side} {qty} {minutes}m reduce")
        } else {
            format!("twap {side} {qty} {minutes}m")
        };
        let attempt_seq = match self.intent_db.clone() {
            Some(db) => {
                let _guard = self.enter_blocking_db_op();
                let inst_id = inst.id();
                let intent_owned = attempt_intent.clone();
                match tokio::task::spawn_blocking(move || {
                    db.record_native_attempt(inst_id, &intent_owned)
                })
                .await
                {
                    Ok(Ok(seq)) => Some(seq),
                    Ok(Err(e)) => {
                        self.risk_gate.release(&twap_cid);
                        return Err(CommandError::new("journal_error", e.to_string()));
                    }
                    Err(join_err) => {
                        self.risk_gate.release(&twap_cid);
                        return Err(CommandError::new(
                            "journal_error",
                            format!("intent persistence task failed: {join_err}"),
                        ));
                    }
                }
            }
            None => None,
        };
        if let (Some(owner), Some(seq)) = (strategy_owner.as_ref(), attempt_seq) {
            self.strategy_pending_native_twaps
                .borrow_mut()
                .insert(seq, owner.clone());
        }

        // Post-SQLite pre-send re-validation: SQLite WAL write contention can delay commit past
        // the quote freshness budget or while spread/connection/exposure changes. Re-validate
        // strictly BEFORE calling the venue so stale/wide/disconnected/over-limit opening TWAPs
        // perform ZERO venue sends and cleanly resolve their persisted native attempt row.
        // Anchor before sampling the wall clock. The gate returns the smaller of the
        // venue and receipt lifetimes, and time spent validating must count against it.
        let checked_at = Instant::now();
        let pre_send = self.check_execution_connection().and_then(|()| {
            let cache = self.cache.borrow();
            let book = self.order_book_freshness(inst.id(), cache.quote(&inst.id()).copied());
            let Some(valuation) = self
                .risk_gate
                .recheck_native_twap_pre_send(&cache, &twap, &book)?
            else {
                return Ok(None);
            };
            exposure_price = Some(valuation.exposure_price);
            let watch = NativeTwapBookWatch::subscribe(inst.id(), self.risk_gate.clone());
            let deadline = checked_at
                .checked_add(valuation.remaining_freshness)
                .unwrap_or(checked_at);
            let gates = std::iter::once(watch.gate.clone()).chain(self.market_gate.clone());
            let guard = OrderGuard::acquire(gates)
                .and_then(|g| g.with_pre_send_deadline(deadline, OrderDenial::QuoteStale))
                .map_err(|err| venue_err_to_cmd(err.into()))?;
            Ok(Some((watch, guard)))
        });
        let (_book_watch, pre_send_guard) = match pre_send {
            Ok(Some((watch, guard))) => (Some(watch), Some(guard)),
            Ok(None) => (None, None),
            Err(err) => {
                let reason = format!("pre_send_rejected:{}:{}", err.code, err.message);
                if let Err(journal_err) = self
                    .finalize_confirmed_rejected_native_twap(
                        inst,
                        twap_cid,
                        attempt_seq,
                        qty,
                        exposure_price,
                        reduce_only,
                        &reason,
                    )
                    .await
                {
                    return Err(CommandError::new(
                        "journal_error",
                        format!(
                            "Native TWAP was not sent ({}) but failed to persist rejection to SQLite; preserving OutcomeUnknown pending reconciliation: {journal_err}",
                            err.message
                        ),
                    ));
                }
                return Err(err);
            }
        };

        match ext
            .submit_native_twap_with_pre_send_guard(
                inst,
                VenueTwapParams {
                    side,
                    quantity: qty,
                    minutes,
                    reduce_only,
                    randomize,
                },
                pre_send_guard,
            )
            .await
        {
            Ok(twap_id) => {
                if let Some(seq) = attempt_seq {
                    self.strategy_pending_native_twaps.borrow_mut().remove(&seq);
                }
                if let Some(owner) = strategy_owner {
                    self.strategy_native_twaps
                        .borrow_mut()
                        .insert((owner.identity.owner_strategy_id, twap_id), owner);
                }
                if !reduce_only {
                    // Conservatively reserve full opening TWAP quantity × live ref price
                    // until authoritative `twapHistory` confirms terminal status (and
                    // post-terminal venue position sync if `executed_qty > 0`).
                    self.risk_gate.bind_native_twap(
                        &twap_cid,
                        twap_id,
                        inst.id(),
                        qty.as_decimal(),
                        exposure_price.expect("opening TWAP has a valuation"),
                    );
                }
                if let (Some(db), Some(seq)) = (self.intent_db.clone(), attempt_seq) {
                    let _guard = self.enter_blocking_db_op();
                    let tid_str = twap_id.to_string();
                    let _ = tokio::task::spawn_blocking(move || {
                        db.resolve_native_accepted(seq, &tid_str)
                    })
                    .await;
                }
                Ok(TwapPlacedResult {
                    price_protection: NATIVE_TWAP_PRICE_NOTICE.into(),
                    twap_id,
                    instrument: inst.id(),
                    side,
                    quantity: qty,
                    minutes,
                    reduce_only,
                    randomize,
                })
            }
            Err(err) => {
                if matches!(err, velo_venues::VenueError::OutcomeUnknown { .. }) {
                    if !reduce_only {
                        // Fail-closed: preserve unknown-receipt opening TWAP exposure
                        // across live calls and restarts until an operator explicitly
                        // resolves it via `resolve twap <seq> <twap-id|none>`.
                        let unknown_cid = attempt_seq
                            .map(|seq| ClientOrderId::from(format!("TWAP-UNKNOWN-{seq}").as_str()))
                            .unwrap_or(twap_cid);
                        self.risk_gate.mark_reserved_native_twap_unknown(
                            twap_cid,
                            crate::risk_gate::UnknownNativeTwapInput {
                                cid: unknown_cid,
                                attempt_seq,
                                instrument_id: inst.id(),
                                qty: Some(qty.as_decimal()),
                                fallback_ref_px: exposure_price
                                    .expect("opening TWAP has a valuation"),
                            },
                        );
                    }
                    Err(venue_err_to_cmd(err))
                } else {
                    let reason = err.to_string();
                    if let Err(journal_err) = self
                        .finalize_confirmed_rejected_native_twap(
                            inst,
                            twap_cid,
                            attempt_seq,
                            qty,
                            exposure_price,
                            reduce_only,
                            &reason,
                        )
                        .await
                    {
                        return Err(CommandError::new(
                            "journal_error",
                            format!(
                                "Native TWAP was rejected ({reason}) but failed to persist rejection to SQLite; preserving OutcomeUnknown pending reconciliation: {journal_err}"
                            ),
                        ));
                    }
                    Err(venue_err_to_cmd(err))
                }
            }
        }
    }

    pub(super) async fn execute_cancel_native_twap(
        &self,
        inst: &InstrumentAny,
        twap_id: u64,
    ) -> Result<TwapCancelResult, CommandError> {
        let ext = self.require_extension(inst.id().venue)?;
        ext.cancel_native_twap(inst, twap_id)
            .await
            .map_err(venue_err_to_cmd)?;
        // Cancel ACK carries no cumulative executed quantity — keep full reservation
        // until authoritative `twapHistory` confirms terminal status (and post-terminal
        // venue position sync if `executed_qty > 0`).
        self.risk_gate.mark_native_twap_cancel_requested(twap_id);
        Ok(TwapCancelResult { twap_id })
    }

    pub(super) fn prune_terminal_strategy_native_twaps(
        &self,
        rows: &[velo_venues::VenueTwapHistoryEntry],
    ) {
        let mut tracked = self.strategy_native_twaps.borrow_mut();
        if tracked.is_empty() {
            return;
        }
        for entry in rows {
            if let Some(tid) = entry.twap_id
                && matches!(
                    entry.status,
                    velo_venues::VenueTwapStatus::Finished
                        | velo_venues::VenueTwapStatus::Terminated
                        | velo_venues::VenueTwapStatus::Stopped
                        | velo_venues::VenueTwapStatus::Error
                )
            {
                tracked.retain(|(_, tracked_id), _| *tracked_id != tid);
            }
        }
    }

    /// Manual and strategy orders with execution prices must pass both price and spread checks.
    pub(super) async fn admit_with_price_guard_and_reconcile(
        &self,
        inst: &InstrumentAny,
        orders: &[OrderAny],
        params: Option<&Params>,
        quote: Option<QuoteTick>,
        risk: &[crate::risk_gate::ProposedRiskOrder],
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let price_checks = extract_opening_price_checks(orders, params, inst, quote);
        self.admit_core_with_reconcile(inst, risk.iter().any(|r| !r.reduce_only), |cache| {
            let book = self.order_book_freshness(inst.id(), quote);
            self.risk_gate
                .admit_with_price_guard(cache, risk, &price_checks, &book, leg_count)
        })
        .await
    }

    fn check_execution_connection(&self) -> Result<(), CommandError> {
        if self
            .connection_gate
            .as_ref()
            .is_some_and(|g| !g.state().ready)
        {
            return Err(CommandError::new(
                "execution_disconnected",
                "Execution client is disconnected; refusing order submission.",
            ));
        }
        Ok(())
    }

    async fn admit_core_with_reconcile<T>(
        &self,
        inst: &InstrumentAny,
        opening: bool,
        admit: impl Fn(&Cache) -> Result<T, CommandError>,
    ) -> Result<T, CommandError> {
        let try_admit = || {
            self.check_execution_connection()?;
            admit(&self.cache.borrow())
        };
        let first_attempt = try_admit();
        match first_attempt {
            Ok(result) => Ok(result),
            Err(err)
                if err.code == "reconciliation_required"
                    && opening
                    && self.live_execution_enabled =>
            {
                // Reachable on-demand account-wide recovery retry when no reconciliation sweep is
                // currently in flight; fails closed immediately if background reconciliation is
                // already running.
                let _ = self.try_reconcile_account_recovery_if_needed().await;
                try_admit()
            }
            Err(err)
                if (err.code == "risk_market_limit" || err.code == "risk_account_limit")
                    && opening
                    && self.risk_gate.has_active_native_twaps(inst.id()) =>
            {
                if self.risk_gate.needs_account_twap_reconcile() {
                    let _ = self.try_reconcile_account_recovery_if_needed().await;
                } else {
                    self.reconcile_active_native_twaps(inst).await;
                }
                try_admit()
            }
            Err(err) => Err(err),
        }
    }

    /// Attempts to complete account-wide post-restore reconciliation across all primary-venue
    /// instruments and clearinghouses (handling zero active TWAPs and missing exposure limits).
    ///
    /// Returns `true` if `restored_requires_reconcile` is now cleared (both in memory and durably
    /// in SQLite `db_meta`), or `false` if reconciliation still fails closed.
    pub async fn try_complete_restored_reconciliation(&self) -> bool {
        if !self.risk_gate.restored_reconcile_required() {
            return true;
        }
        if !self.live_execution_enabled {
            return false;
        }
        let _ = self.reconcile_account_recovery_if_needed().await;
        !self.risk_gate.restored_reconcile_required()
    }

    /// Runs a single-flight account-wide startup/restore reconciliation across all venue
    /// instruments and clearinghouses. Only clears `restored_requires_reconcile` (in memory and
    /// durably in SQLite `db_meta`) on explicit full success.
    pub async fn reconcile_account_recovery(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        self.run_account_recovery_locked(false).await
    }

    pub(super) async fn reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        if !self.risk_gate.restored_reconcile_required()
            && !self.risk_gate.needs_account_twap_reconcile()
            && !self.risk_gate.startup_intent_cleanup_blocked()
            && !self.risk_gate.orphan_reconcile_required()
        {
            return Ok(());
        }
        self.run_account_recovery_locked(false).await
    }

    pub(super) async fn try_reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let Ok(_guard) = self.reconcile_lock.try_lock() else {
            return Err("Account reconciliation is currently in progress".to_owned());
        };
        if !self.risk_gate.restored_reconcile_required()
            && !self.risk_gate.needs_account_twap_reconcile()
            && !self.risk_gate.startup_intent_cleanup_blocked()
            && !self.risk_gate.orphan_reconcile_required()
        {
            return Ok(());
        }
        self.run_account_recovery_locked(true).await
    }

    async fn run_account_recovery_locked(&self, interactive: bool) -> Result<(), String> {
        if !self.live_execution_enabled {
            return Ok(());
        }
        // Only release the startup latch after all three components have succeeded.
        let generation = self
            .connection_gate
            .as_ref()
            .map(|gate| gate.state().generation);
        if self
            .connection_gate
            .as_ref()
            .is_some_and(|g| !g.state().ready)
        {
            self.risk_gate.set_orphan_reconcile_required(true);
            return Err("Execution disconnected before account reconciliation".into());
        }
        if self
            .opening_gate
            .as_ref()
            .is_some_and(|g| !g.account_snapshot_current())
        {
            self.risk_gate.set_orphan_reconcile_required(true);
        }
        let cursor = crate::risk_gate::AccountOrderCursor::capture(&self.cache.borrow());
        let (all_instrument_ids, all_instruments): (Vec<InstrumentId>, Vec<InstrumentAny>) = {
            let cache = self.cache.borrow();
            let insts: Vec<InstrumentAny> = cache
                .instruments(&self.primary_venue, None)
                .into_iter()
                .cloned()
                .collect();
            let ids = insts.iter().map(Instrument::id).collect();
            (ids, insts)
        };
        if self.risk_gate.startup_intent_cleanup_blocked()
            && let Err(err) = self.cleanup_startup_terminal_order_intents().await
        {
            self.risk_gate
                .sync_to_risk_engine(&self.risk_engine, &all_instrument_ids);
            *self.last_reconcile_error.borrow_mut() = Some(err.clone());
            return Err(err);
        }

        let fail_closed = |err: &String| {
            self.risk_gate.set_orphan_reconcile_required(true);
            *self.last_reconcile_error.borrow_mut() = Some(err.clone());
        };
        let collect = async {
            let dexes = if let Some(ext) = self.extensions.get(&self.primary_venue) {
                ext.account_dexes(&all_instruments)
                    .await
                    .map_err(|err| format!("Account DEX discovery failed: {err}"))
                    .inspect_err(fail_closed)?
            } else {
                vec![None]
            };
            // Latch each error in the poll that observes it, without waiting for
            // unrelated slow branches or discarding their recovery diagnostics.
            let (orders, positions, account) = tokio::join!(
                async {
                    self.reconcile_startup_open_orders(&all_instruments, &dexes)
                        .await
                        .inspect_err(fail_closed)
                },
                async {
                    self.reconcile_startup_native_twaps(&all_instruments, &dexes)
                        .await
                        .inspect_err(fail_closed)
                },
                async { self.fetch_account_balance().await.inspect_err(fail_closed) },
            );
            Ok::<_, String>((orders, positions, account))
        };
        // A user command may help retry a failed read, but must not inherit
        // minutes of DEX rate-limit waits. Bound only reads, never a restore
        // commit. The watcher will perform a full retry while we remain closed.
        let (orders, positions, account) = if interactive {
            timeout(Duration::from_secs(5), collect)
                .await
                .map_err(|_| "Account read exceeded interactive retry budget".to_owned())
                .inspect_err(fail_closed)??
        } else {
            collect.await?
        };
        let complete = orders.and_then(|orders| {
            let positions = positions?;
            let account = account?;
            if let Some(gate) = &self.connection_gate {
                let now = gate.state();
                if !now.ready || Some(now.generation) != generation {
                    return Err("Connection changed during account reconciliation".into());
                }
            }
            if let (Some(gate), Some(generation)) = (&self.opening_gate, generation) {
                gate.confirm_account_snapshot(generation);
            }
            if !self.risk_gate.apply_account_snapshot(
                &self.cache.borrow(),
                cursor,
                orders,
                positions,
            ) {
                self.risk_gate.set_twap_reconcile_required(true);
                return Err(
                    "Local position cache drifted during reconciliation snapshot".to_owned(),
                );
            }
            Ok(account)
        });
        match complete {
            Ok(account) => {
                if let Some(state) = account {
                    self.portfolio.borrow_mut().update_account(&state);
                }
                if self.risk_gate.restored_reconcile_required() {
                    if self.risk_gate.needs_account_twap_reconcile()
                        || self.risk_gate.orphan_reconcile_required()
                    {
                        let msg = "account reconciliation is still required".to_owned();
                        *self.last_reconcile_error.borrow_mut() = Some(msg.clone());
                        return Err(msg);
                    }
                    let _guard = self.enter_blocking_db_op();
                    let connection = self.connection_gate.clone();
                    let db = self.intent_db.clone();
                    let clear_res = tokio::task::spawn_blocking(move || {
                        let current = move || {
                            connection.as_ref().is_none_or(|g| {
                                let state = g.state();
                                state.ready && Some(state.generation) == generation
                            })
                        };
                        let Some(db) = db else { return Ok(current()) };
                        let check = current.clone();
                        let committed = db
                            .write_restored_reconcile_flag(false, check)
                            .map_err(|e| e.to_string())?;
                        if committed && !current() {
                            db.write_restored_reconcile_flag(true, || true)
                                .map_err(|e| e.to_string())?;
                            return Ok(false);
                        }
                        Ok::<_, String>(committed)
                    })
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|result| result);
                    if let Err(err) = clear_res.and_then(|committed| {
                        if committed {
                            Ok(())
                        } else {
                            Err("Connection changed during restore".to_owned())
                        }
                    }) {
                        self.risk_gate.set_orphan_reconcile_required(true);
                        *self.last_reconcile_error.borrow_mut() = Some(err.clone());
                        return Err(err);
                    }
                    if self.connection_gate.as_ref().is_some_and(|g| {
                        let state = g.state();
                        !state.ready || Some(state.generation) != generation
                    }) {
                        self.risk_gate.set_orphan_reconcile_required(true);
                        if let Some(db) = self.intent_db.clone() {
                            tokio::task::spawn_blocking(move || {
                                db.write_restored_reconcile_flag(true, || true)
                            })
                            .await
                            .map_err(|e| e.to_string())?
                            .map_err(|e| e.to_string())?;
                        }
                        return Err("Connection changed after restore commit".into());
                    }
                    self.risk_gate.set_restored_reconcile_required(false);
                }
                self.risk_gate
                    .sync_to_risk_engine(&self.risk_engine, &all_instrument_ids);
                *self.last_reconcile_error.borrow_mut() = None;
                if !self.complete_pending_resume_if_ready()
                    && !self.risk_gate.account_reconcile_blocking()
                    && let Some(mgr) = self.smart_order_manager()
                {
                    let _ = mgr.complete_deferred_startup_recovery(self);
                }
                Ok(())
            }
            Err(err) => {
                self.risk_gate.set_orphan_reconcile_required(true);
                self.risk_gate
                    .sync_to_risk_engine(&self.risk_engine, &all_instrument_ids);
                *self.last_reconcile_error.borrow_mut() = Some(err.clone());
                Err(err)
            }
        }
    }

    pub(super) async fn fetch_account_balance(
        &self,
    ) -> Result<Option<nautilus_model::events::AccountState>, String> {
        if self.extensions.is_empty() {
            return Ok(None);
        }
        let ext = self
            .require_extension(self.primary_venue)
            .map_err(|e| e.to_string())?;
        let state = timeout(VENUE_QUERY_TIMEOUT, ext.query_account_state())
            .await
            .map_err(|_| "Account balance query timed out".to_owned())?
            .map_err(|e| format!("Account balance query failed: {e}"))?;
        if state.account_id != self.account_id || state.balances.is_empty() {
            return Err("Missing or mismatched account balance snapshot".into());
        }
        Ok(Some(state))
    }

    /// One account-wide open-order snapshot. Intent identity only matters when recovering
    /// from a restored database or a latched emergency operation.
    async fn reconcile_startup_open_orders(
        &self,
        instruments: &[InstrumentAny],
        dexes: &[Option<String>],
    ) -> Result<Vec<OrderStatusReport>, String> {
        let Ok(ext) = self.require_extension(self.primary_venue) else {
            // Pure offline simulated test harnesses without a venue extension skip venue query.
            if self.extensions.is_empty() {
                return Ok(Vec::new());
            }
            self.risk_gate.set_orphan_reconcile_required(true);
            return Err("Venue extension unavailable during open-order reconciliation".to_owned());
        };

        // The venue bounds discovery and each batch of requests. Only it knows the full
        // DEX set (which may exceed the cache) and the cost of open orders vs positions.
        let risk = &self.risk_gate;
        let open_orders = match ext
            .orders_in_dexes(instruments, dexes, &|| {
                risk.set_orphan_reconcile_required(true)
            })
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                self.risk_gate.set_orphan_reconcile_required(true);
                let count = self.risk_gate.orphan_open_order_count();
                if count > 0 {
                    return Err(format!(
                        "Venue open-order reconciliation failed while external orphan open orders remain active (reason=orphan_open_orders count={count}): {err}"
                    ));
                }
                return Err(format!(
                    "Venue open-order query failed during reconciliation: {err}"
                ));
            }
        };

        if open_orders.is_empty() {
            return Ok(Vec::new());
        }
        if open_orders
            .iter()
            .any(|o| o.instrument_id.venue != self.primary_venue)
        {
            return Err("Open-order snapshot contains a different venue".into());
        }

        let strict = self.risk_gate.restored_reconcile_required()
            || self.is_nuke_in_progress()
            || self
                .latest_nuke_report()
                .is_some_and(|report| report.latched);
        // Collect strictly same-type reliable regular-order identifiers from SQLite
        // (`order_intents` and `smart_order_parents`) scoped to `(environment, account, venue)`.
        // NEVER mix native TWAP `twapId` receipts from `native_order_attempts` into regular
        // `frontendOpenOrders` `oid` attribution — those live in separate venue ID namespaces.
        let primary_venue = self.primary_venue;
        let (known_regular_cloids, known_regular_cids) = if let Some(db) =
            self.intent_db.clone().filter(|_| strict)
        {
            let _guard = self.enter_blocking_db_op();
            let load_res = tokio::task::spawn_blocking(move || -> Result<_, String> {
                let mut known_cloids: HashSet<String> = HashSet::new();
                let mut known_cids: HashSet<ClientOrderId> = HashSet::new();
                let intents = db.list_order_intents().map_err(|err| {
                    format!(
                        "Failed to read local order_intents during orphan reconciliation: {err}"
                    )
                })?;
                for intent in intents {
                    if intent.instrument_id.venue != primary_venue {
                        continue;
                    }
                    known_cids.insert(intent.client_order_id);
                    known_cloids.insert(intent.cloid.to_ascii_lowercase());
                    known_cloids.insert(
                        deterministic_cloid_hex(intent.client_order_id).to_ascii_lowercase(),
                    );
                }
                let parents = db.load_smart_order_parents(usize::MAX).map_err(|err| {
                    format!(
                        "Failed to read local smart_order_parents during orphan reconciliation: {err}"
                    )
                })?;
                for row in parents {
                    if !row
                        .instrument_id
                        .parse::<InstrumentId>()
                        .is_ok_and(|id| id.venue == primary_venue)
                    {
                        continue;
                    }
                    if let Ok(parent) = persisted_to_parent(&row)
                        && let Some(active_cid) = parent.active_child_id.as_deref()
                    {
                        let cid = ClientOrderId::from(active_cid);
                        known_cids.insert(cid);
                        known_cloids.insert(deterministic_cloid_hex(cid).to_ascii_lowercase());
                    }
                }
                Ok((known_cloids, known_cids))
            })
            .await;
            match load_res {
                Ok(Ok(sets)) => sets,
                Ok(Err(err)) => {
                    self.risk_gate.set_orphan_reconcile_required(true);
                    return Err(err);
                }
                Err(join_err) => {
                    self.risk_gate.set_orphan_reconcile_required(true);
                    return Err(format!(
                        "Local orphan reconciliation SQLite task failed: {join_err}"
                    ));
                }
            }
        } else {
            (HashSet::new(), HashSet::new())
        };

        let cache = self.cache.borrow();
        let mut seen = HashSet::new();
        let mut reports = Vec::with_capacity(open_orders.len());
        let mut orphan_count: u32 = 0;
        for order in open_orders {
            let oid = VenueOrderId::new_checked(&order.venue_order_id)
                .map_err(|err| format!("Invalid venue order ID: {err}"))?;
            if !seen.insert(oid) {
                return Err(format!("Duplicate open order {oid}"));
            }
            let cached = cache
                .client_order_id(&oid)
                .and_then(|cid| cache.order(cid))
                .filter(|o| {
                    o.account_id() == Some(self.account_id)
                        && o.instrument_id() == order.instrument_id
                        && o.venue_order_id() == Some(oid)
                });
            if strict
                && !cached
                    .as_ref()
                    .is_some_and(|o| known_regular_cids.contains(&o.client_order_id()))
                && !order
                    .cloid
                    .as_ref()
                    .is_some_and(|id| known_regular_cloids.contains(&id.to_ascii_lowercase()))
            {
                orphan_count = orphan_count.saturating_add(1);
                continue;
            }
            let Some(inst) = cache.instrument(&order.instrument_id) else {
                orphan_count = orphan_count.saturating_add(1);
                continue;
            };
            let remaining = order
                .quantity
                .checked_sub(order.filled_qty)
                .ok_or_else(|| format!("Invalid remaining quantity for {oid}"))?;
            let priced = order
                .limit_price
                .max(order.trigger_price)
                .is_some_and(|price| {
                    price > Decimal::ZERO && remaining.checked_mul(price).is_some()
                });
            if order.filled_qty < Decimal::ZERO
                || remaining < Decimal::ZERO
                || (!order.reduce_only && (!priced || remaining.is_zero()))
            {
                orphan_count = orphan_count.saturating_add(1);
                continue;
            }
            let quantity = |value: Decimal| {
                Quantity::from_decimal_dp(value, inst.size_precision())
                    .ok()
                    .filter(|qty| qty.as_decimal() == value)
                    .ok_or_else(|| format!("Invalid quantity for {oid}: {value}"))
            };
            let price = |value: Decimal| {
                Price::from_decimal_dp(value, inst.price_precision())
                    .ok()
                    .filter(|px| px.as_decimal() == value && value > Decimal::ZERO)
                    .ok_or_else(|| format!("Invalid price for {oid}: {value}"))
            };
            let cid = match cached {
                Some(local) => Some(local.client_order_id()),
                None => order
                    .cloid
                    .as_deref()
                    .map(ClientOrderId::new_checked)
                    .transpose()
                    .map_err(|err| format!("Invalid CLOID for {oid}: {err}"))?,
            };
            let status = if order.filled_qty.is_zero() {
                OrderStatus::Accepted
            } else {
                OrderStatus::PartiallyFilled
            };
            let now = get_atomic_clock_realtime().get_time_ns();
            let mut report = OrderStatusReport::new(
                self.account_id,
                order.instrument_id,
                cid,
                oid,
                Some(order.side),
                order.order_type,
                order.time_in_force,
                status,
                quantity(order.quantity)?,
                quantity(order.filled_qty)?,
                order.ts_accepted,
                now,
                now,
                None,
            )
            .with_reduce_only(order.reduce_only)
            .with_post_only(order.post_only);
            report.price = order.limit_price.map(price).transpose()?;
            report.trigger_price = order.trigger_price.map(price).transpose()?;
            reports.push(report);
        }
        if orphan_count > 0 {
            self.risk_gate
                .apply_authoritative_orphan_open_orders(orphan_count);
            return Err(format!(
                "Unresolved open orders detected on venue (reason=orphan_open_orders count={orphan_count})"
            ));
        }
        Ok(reports)
    }

    async fn reconcile_active_native_twaps(&self, inst: &InstrumentAny) {
        if !self.live_execution_enabled || !self.risk_gate.has_active_native_twaps(inst.id()) {
            return;
        }
        let Ok(ext) = self.require_extension(inst.id().venue) else {
            return;
        };
        if let Ok(Ok(rows)) = timeout(
            VENUE_QUERY_TIMEOUT,
            ext.query_twap_history(inst, Some(usize::MAX)),
        )
        .await
        {
            let statuses = crate::engine_adapters::venue_twap_statuses(&rows);
            self.risk_gate.apply_native_twap_history_statuses(&statuses);
            self.prune_terminal_strategy_native_twaps(&rows);
            if self.risk_gate.has_position_sync_targets(inst.id()) {
                self.sync_terminal_twap_positions(inst).await;
            }
        }
    }

    /// Queries an authoritative post-terminal venue position snapshot (`clearinghouseState`)
    /// strictly AFTER capturing the exact `(target, state_version)` set awaiting position sync on
    /// `inst`, releasing ONLY those pre-captured entries whose `state_version` still matches when
    /// local `Cache` signed net position is quiescent and synced with the venue snapshot.
    pub(super) async fn sync_terminal_twap_positions(&self, inst: &InstrumentAny) {
        let captured = self.risk_gate.capture_position_sync_targets(inst.id());
        if captured.is_empty() {
            return;
        }
        let Ok(ext) = self.require_extension(inst.id().venue) else {
            return;
        };
        let cache_before_signed_qty = {
            let cache = self.cache.borrow();
            self.risk_gate
                .observed_signed_position_qty(&cache, inst.id())
        };
        let Ok(Ok(details)) = timeout(
            VENUE_QUERY_TIMEOUT,
            ext.query_position_details(Some(inst), std::slice::from_ref(inst)),
        )
        .await
        else {
            return;
        };
        let venue_signed_qty: Decimal = details
            .into_iter()
            .filter(|d| d.position.instrument_id == inst.id())
            .map(|d| d.position.signed_decimal_qty)
            .fold(Decimal::ZERO, |acc, q| acc + q);
        let cache = self.cache.borrow();
        self.risk_gate.release_position_sync_targets_if_synced(
            &cache,
            inst.id(),
            cache_before_signed_qty,
            venue_signed_qty,
            &captured,
        );
    }

    /// Startup (and account-wide retry) reconciliation restoring ALL active opening native TWAPs
    /// across all venue clearinghouses (default perpetuals + HIP-3) from `twapHistory`, loading
    /// unconfirmed `OutcomeUnknown` SQLite attempts conservatively (NEVER heuristically claiming
    /// them), and verifying a complete post-`twapHistory` authoritative position snapshot across
    /// ALL supported clearinghouses BEFORE returning `Ok(())`.
    ///
    /// Returns an explicit `Err` on ANY DB read failure, missing extension, `twapHistory` timeout
    /// or error, position snapshot failure, incomplete clearinghouse coverage, or cache drift —
    /// regardless of whether `max_market_exposure` is configured.
    async fn reconcile_startup_native_twaps(
        &self,
        instruments: &[InstrumentAny],
        dexes: &[Option<String>],
    ) -> Result<Option<AccountPositionSync>, String> {
        if !self.live_execution_enabled || self.extensions.is_empty() {
            return Ok(None);
        }
        let pending_attempts = match self.intent_db.clone() {
            Some(db) => {
                let res = if self.is_blocking_db_op_in_flight() {
                    let _guard = self.enter_blocking_db_op();
                    match tokio::task::spawn_blocking(move || db.pending_native_attempts()).await {
                        Ok(res) => res,
                        Err(join_err) => Err(anyhow::anyhow!(
                            "Failed to read pending native attempts (task failed): {join_err}"
                        )),
                    }
                } else {
                    db.pending_native_attempts()
                };
                match res {
                    Ok(rows) => rows,
                    Err(err) => {
                        self.risk_gate.set_twap_reconcile_required(true);
                        return Err(format!("Failed to read pending native attempts: {err}"));
                    }
                }
            }
            None => Vec::new(),
        };
        // 1. Load any unconfirmed `OutcomeUnknown` opening TWAP attempts from SQLite fail-closed.
        //    These are NEVER heuristically auto-claimed from `twapHistory`; operators explicitly
        //    resolve them via `resolve twap <seq> <twap-id|none>`.
        for attempt in pending_attempts {
            if !attempt.intent.starts_with("twap ") || attempt.intent.ends_with(" reduce") {
                continue;
            }
            let Ok(inst_id) = attempt.instrument_id.parse::<InstrumentId>() else {
                continue;
            };
            let parsed_qty = parse_native_twap_intent_qty(&attempt.intent);
            let ref_px = self.resolve_twap_startup_ref_px(inst_id, None).await;
            self.risk_gate
                .mark_native_twap_unknown(crate::risk_gate::UnknownNativeTwapInput {
                    cid: ClientOrderId::from(format!("TWAP-UNKNOWN-{}", attempt.sequence).as_str()),
                    attempt_seq: Some(attempt.sequence),
                    instrument_id: inst_id,
                    qty: parsed_qty,
                    fallback_ref_px: ref_px,
                });
        }

        // 2. Fetch account-wide `twapHistory` across ALL supported clearinghouses (default + HIP-3).
        let ext = match self.require_extension(self.primary_venue) {
            Ok(ext) => ext,
            Err(err) => {
                self.risk_gate.set_twap_reconcile_required(true);
                return Err(format!(
                    "Venue extension unavailable during reconciliation: {err}"
                ));
            }
        };
        let rows = match timeout(VENUE_QUERY_TIMEOUT, ext.query_all_twap_history(instruments)).await
        {
            Ok(Ok(rows)) => rows,
            Ok(Err(err)) => {
                self.risk_gate.set_twap_reconcile_required(true);
                return Err(format!(
                    "Venue twapHistory query failed during reconciliation: {err}"
                ));
            }
            Err(_) => {
                self.risk_gate.set_twap_reconcile_required(true);
                return Err(format!(
                    "Venue twapHistory query timed out during reconciliation (budget {}s)",
                    VENUE_QUERY_TIMEOUT.as_secs()
                ));
            }
        };

        let mut terminal_ids = std::collections::HashSet::new();
        for row in &rows {
            if let Some(twap_id) = row.twap_id
                && matches!(
                    row.status,
                    velo_venues::VenueTwapStatus::Finished
                        | velo_venues::VenueTwapStatus::Terminated
                        | velo_venues::VenueTwapStatus::Stopped
                        | velo_venues::VenueTwapStatus::Error
                )
            {
                terminal_ids.insert(twap_id);
            }
        }
        let mut restored_ids = std::collections::HashSet::new();
        let mut restored = Vec::new();
        for row in &rows {
            let Some(twap_id) = row.twap_id else {
                continue;
            };
            if row.reduce_only || terminal_ids.contains(&twap_id) || !restored_ids.insert(twap_id) {
                continue;
            }
            if matches!(
                row.status,
                velo_venues::VenueTwapStatus::Activated
                    | velo_venues::VenueTwapStatus::WaitingForTrigger
                    | velo_venues::VenueTwapStatus::Unknown
            ) {
                let ref_px = self
                    .resolve_twap_startup_ref_px(row.instrument_id, Some(row))
                    .await;
                restored.push(crate::risk_gate::RestoredNativeTwap {
                    twap_id,
                    instrument_id: row.instrument_id,
                    reserved_qty: row.quantity.as_decimal(),
                    fallback_ref_px: ref_px,
                });
            }
        }

        let statuses = crate::engine_adapters::venue_twap_statuses(&rows);
        // Stage active TWAPs & terminal transitions BEFORE capturing position-sync targets so
        // the post-`twapHistory` authoritative position snapshot causally covers them.
        self.risk_gate
            .stage_account_twap_history(&restored, &statuses);

        // 3. Post-`twapHistory` authoritative position snapshot across ALL supported clearinghouses
        //    (default perpetuals + every HIP-3 dex) STRICTLY AFTER `twapHistory`!
        for _attempt in 0..2 {
            let mut captured_by_inst = HashMap::with_capacity(instruments.len());
            let mut cache_before_by_inst = HashMap::with_capacity(instruments.len());
            {
                let cache = self.cache.borrow();
                for inst in instruments {
                    let id = inst.id();
                    captured_by_inst.insert(id, self.risk_gate.capture_position_sync_targets(id));
                    cache_before_by_inst
                        .insert(id, self.risk_gate.observed_signed_position_qty(&cache, id));
                }
            }

            let snapshot_budget = position_snapshot_timeout_for_instruments(instruments)
                .max(position_snapshot_timeout_for_dexes(dexes.len()));
            let risk = &self.risk_gate;
            let snapshot = match timeout(
                snapshot_budget,
                ext.positions_in_dexes(instruments, dexes, &|| {
                    risk.set_orphan_reconcile_required(true)
                }),
            )
            .await
            {
                Ok(Ok(snapshot)) => snapshot,
                Ok(Err(err)) => {
                    self.risk_gate.set_twap_reconcile_required(true);
                    return Err(format!(
                        "Venue position snapshot failed during reconciliation: {err}"
                    ));
                }
                Err(_) => {
                    self.risk_gate.set_twap_reconcile_required(true);
                    return Err(format!(
                        "Venue position snapshot timed out during reconciliation (budget {}s across {} instruments)",
                        snapshot_budget.as_secs(),
                        instruments.len()
                    ));
                }
            };

            let mut venue_by_inst: HashMap<InstrumentId, (Decimal, Option<Decimal>)> =
                HashMap::new();
            for d in snapshot.positions {
                let id = d.position.instrument_id;
                if d.position.account_id != self.account_id
                    || id.venue != self.primary_venue
                    || !snapshot.covered_instruments.contains(&id)
                    || venue_by_inst.contains_key(&id)
                {
                    return Err(format!("Unexpected or duplicate position for {id}"));
                }
                let px = d
                    .mark_price
                    .map(|p| p.as_decimal())
                    .or(d.position.avg_px_open)
                    .filter(|p| *p > Decimal::ZERO);
                venue_by_inst.insert(id, (d.position.signed_decimal_qty, px));
            }

            // Completeness check: ONLY treat an instrument as flat if its clearinghouse snapshot
            // actually succeeded (`covered_instruments.contains(&id)`), and ONLY clear the
            // account-level `twap_reconcile_required` gate if EVERY clearinghouse succeeded and
            // EVERY perpetual instrument is covered!
            let complete_coverage = snapshot.failed_clearinghouses.is_empty()
                && instruments
                    .iter()
                    .filter(|i| matches!(i, InstrumentAny::CryptoPerpetual(_)))
                    .all(|i| snapshot.covered_instruments.contains(&i.id()));
            // Cache drift can retry a complete read. It must never discard
            // evidence that a required clearinghouse failed.
            if !complete_coverage {
                self.risk_gate.set_twap_reconcile_required(true);
                let detail = if !snapshot.failed_clearinghouses.is_empty() {
                    format!(
                        "failed {} clearinghouse(s): {}",
                        snapshot.failed_clearinghouses.len(),
                        snapshot.failed_clearinghouses.join(", ")
                    )
                } else {
                    let uncovered = instruments
                        .iter()
                        .filter(|i| {
                            matches!(i, InstrumentAny::CryptoPerpetual(_))
                                && !snapshot.covered_instruments.contains(&i.id())
                        })
                        .count();
                    format!("{uncovered} perpetual instrument(s) uncovered")
                };
                return Err(format!(
                    "Incomplete clearinghouse position snapshot coverage during reconciliation ({detail})"
                ));
            }

            let mut synced_captured_by_inst = HashMap::new();
            let mut position_lags = Vec::new();
            let cache = self.cache.borrow();
            for inst in instruments {
                let id = inst.id();
                if !snapshot.covered_instruments.contains(&id) {
                    // Uncovered clearinghouse -> NEVER treat as flat or release pre-captured targets!
                    continue;
                }
                let before_qty = cache_before_by_inst
                    .get(&id)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                let (venue_qty, venue_px) = venue_by_inst
                    .get(&id)
                    .copied()
                    .unwrap_or((Decimal::ZERO, None));
                if (before_qty == venue_qty || venue_qty.is_zero())
                    && let Some(captured) = captured_by_inst.remove(&id)
                    && !captured.is_empty()
                {
                    synced_captured_by_inst.insert(id, captured);
                }
                if before_qty != venue_qty {
                    let fallback_ref_px = venue_px
                        .or_else(|| {
                            cache
                                .quote(&id)
                                .map(|q| {
                                    (q.bid_price.as_decimal() + q.ask_price.as_decimal())
                                        / Decimal::TWO
                                })
                                .filter(|p| *p > Decimal::ZERO)
                        })
                        .or_else(|| venue_qty.is_zero().then_some(Decimal::ZERO))
                        .ok_or_else(|| format!("Missing reference price for position on {id}"))?;
                    position_lags.push(crate::risk_gate::StartupPositionLagInput {
                        instrument_id: id,
                        venue_qty,
                        fallback_ref_px,
                    });
                }
            }

            if cache_before_by_inst.iter().any(|(&id, &before)| {
                self.risk_gate.observed_signed_position_qty(&cache, id) != before
            }) {
                continue;
            }
            return Ok(Some(AccountPositionSync {
                cache_before: cache_before_by_inst,
                synced_targets: synced_captured_by_inst,
                differences: position_lags,
            }));
        }

        // If `Cache` kept drifting across both attempts, remain fail-closed until next retry.
        self.risk_gate.set_twap_reconcile_required(true);
        Err("Local position cache drifted during reconciliation snapshot".to_owned())
    }

    async fn resolve_twap_startup_ref_px(
        &self,
        inst_id: InstrumentId,
        row: Option<&velo_venues::VenueTwapHistoryEntry>,
    ) -> Decimal {
        {
            let cache = self.cache.borrow();
            if let Some(q) = cache.quote(&inst_id) {
                return (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
            }
            if let Some(pos) = cache
                .positions_open(None, Some(&inst_id), None, None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                && pos.avg_px_open > Decimal::ZERO
            {
                return pos.avg_px_open;
            }
        }
        let inst_opt = self.cache.borrow().instrument(&inst_id).cloned();
        if let Some(inst) = inst_opt
            && let Ok(q) = self.query_quote(&inst).await
        {
            return (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
        }
        if let Some(r) = row
            && r.executed_qty.as_decimal() > Decimal::ZERO
            && r.executed_notional > Decimal::ZERO
        {
            return r.executed_notional / r.executed_qty.as_decimal();
        }
        Decimal::ONE
    }
}

/// Parses contract quantity from a persisted native TWAP intent (`"twap <SIDE> <QTY> <MIN>m[ reduce]"`).
fn parse_native_twap_intent_qty(intent: &str) -> Option<Decimal> {
    let mut parts = intent.split_whitespace();
    if parts.next()? != "twap" {
        return None;
    }
    let _side = parts.next()?;
    let qty_str = parts.next()?;
    Decimal::from_str_exact(qty_str)
        .ok()
        .filter(|q| *q > Decimal::ZERO)
}
