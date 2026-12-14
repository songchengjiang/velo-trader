//! Fail-closed startup recovery cleanup of authoritatively terminal persisted `order_intents`.
//!
//! During Nautilus 0.69.0 startup reconciliation (`LiveNode::perform_startup_reconciliation`),
//! authoritative venue terminal order statuses and fills are applied into `Cache` BEFORE the
//! trader enters `Running` state, so strategy terminal callbacks (`on_order_canceled`,
//! `on_order_filled`, etc.) do not run for those reconciled rows.
//!
//! This module:
//! 1. Captures the exact account-scoped `order_intents` snapshot reloaded during this startup pass
//!    BEFORE `LiveNode` starts (so newly submitted live rows can never be targeted).
//! 2. Subscribes to Nautilus's raw reconciliation `OrderStatusReport` and `FillReport` topics
//!    during startup reconciliation, then detaches and freezes that snapshot once `NodeState::Running`
//!    is reached.
//! 3. Verifies EVERY candidate fail-closed against the captured authoritative reports AND `Cache`
//!    (account ownership, full `client_order_id` + `cloid` + `venue_order_id` identity chain,
//!    uniqueness across reports and cache, authoritative terminal status, and complete application
//!    of all authoritative fills).
//! 4. Deletes each verified row one-by-one, idempotently, through `VeloIntentDatabase`'s FIFO
//!    writer, awaiting confirmed SQLite WAL commit per row BEFORE publishing recovery-complete or
//!    opening the trading admission gate. Any write error keeps `opening_gate` closed/blocked with
//!    explicit diagnostics.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::intent_db::{PersistedOrderIntent, deterministic_cloid_hex};
use nautilus_common::{
    cache::Cache,
    msgbus::{
        self,
        mstr::{MStr, Pattern},
        switchboard::MessagingSwitchboard,
        typed_handler::ShareableMessageHandler,
    },
};
use nautilus_model::{
    enums::{OrderStatus, OrderType, TimeInForce},
    events::OrderEventAny,
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    instruments::Instrument,
    orders::Order,
    reports::{FillReport, OrderStatusReport},
};
use rust_decimal::Decimal;

use super::LiveNodeContext;

/// Explicit fail-closed reason why a startup-reloaded `order_intents` candidate was retained.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartupIntentRetentionReason {
    AccountMismatch,
    CloidMismatch,
    AmbiguousCandidate,
    MissingAuthoritativeOrderReport,
    AmbiguousOrderReports,
    ClientOrderIdMismatch,
    InstrumentMismatch,
    InvalidVenueOrderId,
    AmbiguousVenueOrderId,
    NonTerminalStatus(OrderStatus),
    MissingFromCache,
    CacheAccountMismatch,
    CacheInstrumentMismatch,
    CacheStatusMismatch,
    CacheVenueOrderIdMismatch,
    CacheIndexMismatch,
    AmbiguousCacheVenueOrderId,
    MismatchedFillAttribution,
    ConflictingFillReports,
    ClampedVenueFilledQty,
    IncompleteOrMismatchedFills,
    IncompleteFilledOrder,
    MismatchedCacheFillEvent,
    ConflictingCacheFillEvents,
    UnappliedFillsInCache,
    UnbackedCacheFill,
}

/// Verified startup-reloaded terminal `order_intents` row eligible for per-row FIFO deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VerifiedStartupTerminalIntent {
    pub(crate) client_order_id: ClientOrderId,
    pub(crate) cloid: String,
    pub(crate) venue_order_id: VenueOrderId,
    pub(crate) order_status: OrderStatus,
    pub(crate) filled_qty: Decimal,
}

/// Output of evaluating the startup-reloaded candidate snapshot against authoritative startup
/// reconciliation reports and `Cache`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct StartupIntentCleanupEvaluation {
    pub(crate) verified: Vec<VerifiedStartupTerminalIntent>,
    pub(crate) retained: Vec<(ClientOrderId, StartupIntentRetentionReason)>,
}

#[derive(Default)]
struct StartupReconciliationCapture {
    order_reports: Vec<OrderStatusReport>,
    fill_reports: Vec<FillReport>,
    clamped_raw_filled_qty: HashMap<(InstrumentId, VenueOrderId), Decimal>,
    frozen: bool,
}

struct StartupCaptureSubscriptions {
    order_pattern: MStr<Pattern>,
    order_handler: ShareableMessageHandler,
    fill_pattern: MStr<Pattern>,
    fill_handler: ShareableMessageHandler,
}

impl StartupCaptureSubscriptions {
    fn unsubscribe(&self) {
        if msgbus::try_get_message_bus().is_some() {
            msgbus::unsubscribe_any(self.order_pattern, &self.order_handler);
            msgbus::unsubscribe_any(self.fill_pattern, &self.fill_handler);
        }
    }
}

impl Drop for StartupCaptureSubscriptions {
    fn drop(&mut self) {
        self.unsubscribe();
    }
}

/// Non-blocking snapshot of startup terminal `order_intents` cleanup progress and diagnostics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StartupIntentCleanupDiagnostics {
    pub in_flight: bool,
    pub delete_attempts: u64,
    pub delete_failures: u64,
    pub remaining_candidates: usize,
    pub last_error: Option<String>,
}

/// Per-`LiveNodeContext` startup terminal `order_intents` cleanup state.
#[derive(Default)]
pub(crate) struct StartupIntentCleanupState {
    // Nautilus tracks the venue leg. Velo also needs to distinguish it from
    // a recovered submission, even after the FIFO cleanup has completed.
    pub(super) venue_only_iocs:
        HashMap<(InstrumentId, ClientOrderId, VenueOrderId), OrderStatusReport>,
    candidates: Vec<PersistedOrderIntent>,
    snapshot_error: Option<String>,
    capture: Rc<RefCell<StartupReconciliationCapture>>,
    subscriptions: Option<StartupCaptureSubscriptions>,
    in_flight: bool,
    deferred_staged_risk_limit_commit: bool,
    deferred_risk_presets_consumed: Option<Arc<AtomicBool>>,
    delete_attempts: u64,
    delete_failures: u64,
    last_error: Option<String>,
}

struct CleanupInFlightGuard {
    state: Rc<RefCell<StartupIntentCleanupState>>,
}

impl CleanupInFlightGuard {
    fn enter(state: Rc<RefCell<StartupIntentCleanupState>>) -> Self {
        state.borrow_mut().in_flight = true;
        Self { state }
    }
}

impl Drop for CleanupInFlightGuard {
    fn drop(&mut self) {
        self.state.borrow_mut().in_flight = false;
    }
}

/// Returns `true` only for authoritative venue terminal order statuses reconciled during startup.
#[must_use]
pub(crate) const fn is_authoritative_terminal_status(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Filled | OrderStatus::Canceled | OrderStatus::Rejected | OrderStatus::Expired
    )
}

/// Pure, fail-closed evaluator deciding which startup-reloaded `order_intents` rows have complete,
/// unambiguous, authoritative terminal order status AND complete fill reconciliation in `Cache`.
///
/// Any ambiguity, missing authoritative report, account/CID/cloid/OID mismatch, non-terminal
/// status, or incomplete/unapplied/unbacked fill retains the row.
#[must_use]
pub(crate) fn evaluate_startup_terminal_order_intents(
    account_id: AccountId,
    candidates: &[PersistedOrderIntent],
    raw_order_reports: &[OrderStatusReport],
    raw_fill_reports: &[FillReport],
    clamped_raw_filled_qty: &HashMap<(InstrumentId, VenueOrderId), Decimal>,
    cache: &Cache,
) -> StartupIntentCleanupEvaluation {
    let mut evaluation = StartupIntentCleanupEvaluation::default();
    if candidates.is_empty() {
        return evaluation;
    }

    // Count CID and lowercase CLOID occurrences across the startup candidate set so duplicates
    // are always treated as ambiguous and retained.
    let mut cid_counts: HashMap<ClientOrderId, usize> = HashMap::with_capacity(candidates.len());
    let mut cloid_counts: HashMap<String, usize> = HashMap::with_capacity(candidates.len());
    for row in candidates {
        *cid_counts.entry(row.client_order_id).or_insert(0) += 1;
        *cloid_counts
            .entry(row.cloid.to_ascii_lowercase())
            .or_insert(0) += 1;
    }

    // Map every VenueOrderId present in Cache to all ClientOrderIds claiming it so OID collisions
    // across distinct orders fail closed.
    let mut cache_oid_owners: HashMap<VenueOrderId, HashSet<ClientOrderId>> = HashMap::new();
    for cached in cache.orders(None, None, None, None, None) {
        let cid = cached.client_order_id();
        if let Some(oid) = cached.venue_order_id() {
            cache_oid_owners.entry(oid).or_default().insert(cid);
        }
        for oid in cached.venue_order_ids() {
            cache_oid_owners.entry(*oid).or_default().insert(cid);
        }
    }

    for row in candidates {
        match verify_single_candidate(
            account_id,
            row,
            &cid_counts,
            &cloid_counts,
            raw_order_reports,
            raw_fill_reports,
            clamped_raw_filled_qty,
            cache,
            &cache_oid_owners,
        ) {
            Ok(verified) => evaluation.verified.push(verified),
            Err(reason) => evaluation.retained.push((row.client_order_id, reason)),
        }
    }

    evaluation
}

#[allow(clippy::too_many_arguments)]
fn verify_single_candidate(
    account_id: AccountId,
    row: &PersistedOrderIntent,
    cid_counts: &HashMap<ClientOrderId, usize>,
    cloid_counts: &HashMap<String, usize>,
    raw_order_reports: &[OrderStatusReport],
    raw_fill_reports: &[FillReport],
    clamped_raw_filled_qty: &HashMap<(InstrumentId, VenueOrderId), Decimal>,
    cache: &Cache,
    cache_oid_owners: &HashMap<VenueOrderId, HashSet<ClientOrderId>>,
) -> Result<VerifiedStartupTerminalIntent, StartupIntentRetentionReason> {
    if row.account_id != account_id {
        return Err(StartupIntentRetentionReason::AccountMismatch);
    }

    let expected_cloid = deterministic_cloid_hex(row.client_order_id);
    if !row.cloid.eq_ignore_ascii_case(&expected_cloid) {
        return Err(StartupIntentRetentionReason::CloidMismatch);
    }

    if cid_counts.get(&row.client_order_id).copied().unwrap_or(0) != 1
        || cloid_counts
            .get(&row.cloid.to_ascii_lowercase())
            .copied()
            .unwrap_or(0)
            != 1
    {
        return Err(StartupIntentRetentionReason::AmbiguousCandidate);
    }

    // 1. Unique authoritative OrderStatusReport matching CID / cloid.
    let mut matching_reports = raw_order_reports.iter().filter(|report| {
        report.client_order_id == Some(row.client_order_id)
            || report
                .client_order_id
                .is_some_and(|id| id.as_str().eq_ignore_ascii_case(&row.cloid))
    });
    let Some(report) = matching_reports.next() else {
        return Err(StartupIntentRetentionReason::MissingAuthoritativeOrderReport);
    };
    if matching_reports.next().is_some() {
        return Err(StartupIntentRetentionReason::AmbiguousOrderReports);
    }

    if report.client_order_id != Some(row.client_order_id) {
        return Err(StartupIntentRetentionReason::ClientOrderIdMismatch);
    }
    if report.account_id != account_id {
        return Err(StartupIntentRetentionReason::AccountMismatch);
    }
    if report.instrument_id != row.instrument_id {
        return Err(StartupIntentRetentionReason::InstrumentMismatch);
    }

    let oid = report.venue_order_id;
    let oid_str = oid.as_str();
    if oid_str.is_empty() || oid_str.starts_with("S-") {
        return Err(StartupIntentRetentionReason::InvalidVenueOrderId);
    }

    // Reject if ANY other raw OrderStatusReport claims this same venue_order_id.
    let oid_report_count = raw_order_reports
        .iter()
        .filter(|r| r.venue_order_id == oid)
        .count();
    if oid_report_count != 1 {
        return Err(StartupIntentRetentionReason::AmbiguousVenueOrderId);
    }

    if !is_authoritative_terminal_status(report.order_status) {
        return Err(StartupIntentRetentionReason::NonTerminalStatus(
            report.order_status,
        ));
    }

    // 2. Verify reconciled Cache order identity, terminal status, and bidirectional OID index.
    let Some(cached_order) = cache.order(&row.client_order_id) else {
        return Err(StartupIntentRetentionReason::MissingFromCache);
    };
    if cached_order.client_order_id() != row.client_order_id {
        return Err(StartupIntentRetentionReason::ClientOrderIdMismatch);
    }
    if cached_order.account_id() != Some(account_id) {
        return Err(StartupIntentRetentionReason::CacheAccountMismatch);
    }
    if cached_order.instrument_id() != row.instrument_id {
        return Err(StartupIntentRetentionReason::CacheInstrumentMismatch);
    }
    if !cached_order.is_closed() || cached_order.status() != report.order_status {
        return Err(StartupIntentRetentionReason::CacheStatusMismatch);
    }
    if row.reduce_only
        && cached_order.time_in_force() == TimeInForce::Ioc
        && (!cached_order.is_reduce_only()
            || !report.reduce_only
            || report.time_in_force != TimeInForce::Ioc
            || Decimal::from_str_exact(&row.qty).ok() != Some(report.quantity.as_decimal())
            || cached_order.quantity() != report.quantity
            || report.order_side != Some(cached_order.order_side())
            || row.side != cached_order.order_side().to_string())
    {
        return Err(StartupIntentRetentionReason::IncompleteOrMismatchedFills);
    }
    if cached_order.venue_order_id() != Some(oid) {
        return Err(StartupIntentRetentionReason::CacheVenueOrderIdMismatch);
    }
    if cache.venue_order_id(&row.client_order_id) != Some(&oid)
        || cache.client_order_id(&oid) != Some(&row.client_order_id)
    {
        return Err(StartupIntentRetentionReason::CacheIndexMismatch);
    }
    let Some(oid_owners) = cache_oid_owners.get(&oid) else {
        return Err(StartupIntentRetentionReason::CacheVenueOrderIdMismatch);
    };
    if oid_owners.len() != 1 || !oid_owners.contains(&row.client_order_id) {
        return Err(StartupIntentRetentionReason::AmbiguousCacheVenueOrderId);
    }

    // 3. Verify authoritative fill reports and complete application in Cache.
    let mut reported_fills: HashMap<TradeId, Decimal> = HashMap::new();
    for fill in raw_fill_reports {
        let matches_cid_or_cloid = fill.client_order_id.is_some_and(|cid| {
            cid == row.client_order_id || cid.as_str().eq_ignore_ascii_case(&row.cloid)
        });
        if matches_cid_or_cloid
            && (fill.venue_order_id != oid
                || fill.account_id != account_id
                || fill.instrument_id != row.instrument_id)
        {
            return Err(StartupIntentRetentionReason::MismatchedFillAttribution);
        }
        if fill.venue_order_id != oid {
            continue;
        }
        if fill.account_id != account_id
            || fill.instrument_id != row.instrument_id
            || fill.order_side != cached_order.order_side()
        {
            return Err(StartupIntentRetentionReason::MismatchedFillAttribution);
        }
        if let Some(fill_cid) = fill.client_order_id
            && fill_cid != row.client_order_id
            && !fill_cid.as_str().eq_ignore_ascii_case(&row.cloid)
        {
            return Err(StartupIntentRetentionReason::MismatchedFillAttribution);
        }
        let qty = fill.last_qty.as_decimal();
        if qty < Decimal::ZERO {
            return Err(StartupIntentRetentionReason::ConflictingFillReports);
        }
        if let Some(existing) = reported_fills.insert(fill.trade_id, qty)
            && existing != qty
        {
            return Err(StartupIntentRetentionReason::ConflictingFillReports);
        }
    }

    let reported_fills_qty = reported_fills
        .values()
        .copied()
        .fold(Decimal::ZERO, |acc, q| acc + q);

    // Fail closed if the venue adapter down-clamped a reduce-only Filled / remainder-canceled IOC
    // report relative to the venue's raw `origSz - remainingSz` executed quantity and `userFills`
    // does not prove that full raw executed quantity.
    if let Some(&raw_venue_filled_qty) = clamped_raw_filled_qty.get(&(report.instrument_id, oid))
        && reported_fills_qty != raw_venue_filled_qty
    {
        return Err(StartupIntentRetentionReason::ClampedVenueFilledQty);
    }

    let report_filled_qty = report.filled_qty.as_decimal();
    let cached_filled_qty = cached_order.filled_qty().as_decimal();

    if report_filled_qty < Decimal::ZERO
        || cached_filled_qty != report_filled_qty
        || reported_fills_qty != report_filled_qty
    {
        return Err(StartupIntentRetentionReason::IncompleteOrMismatchedFills);
    }

    if report.order_status == OrderStatus::Filled
        && (report_filled_qty <= Decimal::ZERO
            || cached_filled_qty != report.quantity.as_decimal()
            || cached_filled_qty != cached_order.quantity().as_decimal())
    {
        return Err(StartupIntentRetentionReason::IncompleteFilledOrder);
    }

    let mut applied_fills: HashMap<TradeId, Decimal> = HashMap::new();
    for event in cached_order.events() {
        let OrderEventAny::Filled(fill_event) = event else {
            continue;
        };
        if fill_event.client_order_id != row.client_order_id
            || fill_event.venue_order_id != oid
            || fill_event.account_id != account_id
            || fill_event.instrument_id != row.instrument_id
        {
            return Err(StartupIntentRetentionReason::MismatchedCacheFillEvent);
        }
        let qty = fill_event.last_qty.as_decimal();
        if qty < Decimal::ZERO || applied_fills.insert(fill_event.trade_id, qty).is_some() {
            return Err(StartupIntentRetentionReason::ConflictingCacheFillEvents);
        }
    }

    let applied_fills_qty = applied_fills
        .values()
        .copied()
        .fold(Decimal::ZERO, |acc, q| acc + q);
    if applied_fills_qty != report_filled_qty {
        return Err(StartupIntentRetentionReason::UnappliedFillsInCache);
    }

    for (&trade_id, &reported_qty) in &reported_fills {
        if reported_qty > Decimal::ZERO && applied_fills.get(&trade_id) != Some(&reported_qty) {
            return Err(StartupIntentRetentionReason::UnappliedFillsInCache);
        }
    }
    for (&trade_id, &applied_qty) in &applied_fills {
        if applied_qty > Decimal::ZERO && reported_fills.get(&trade_id) != Some(&applied_qty) {
            return Err(StartupIntentRetentionReason::UnbackedCacheFill);
        }
    }

    Ok(VerifiedStartupTerminalIntent {
        client_order_id: row.client_order_id,
        cloid: row.cloid.clone(),
        venue_order_id: oid,
        order_status: report.order_status,
        filled_qty: report_filled_qty,
    })
}

impl LiveNodeContext {
    /// Captures the persisted `order_intents` snapshot for `self.account_id` and attaches raw
    /// reconciliation report listeners BEFORE `LiveNode::run_with_mode` starts.
    ///
    /// Because this runs strictly before live trading admission opens, no newly submitted live
    /// order row can ever enter the startup candidate set.
    pub(super) fn prepare_startup_intent_cleanup(&self) {
        if !self.live_execution_enabled {
            return;
        }
        let Some(db) = &self.intent_db else {
            return;
        };

        let mut state = self.startup_intent_cleanup.borrow_mut();
        state.venue_only_iocs.clear();
        state.subscriptions = None;
        state.in_flight = false;
        state.deferred_staged_risk_limit_commit = false;
        state.deferred_risk_presets_consumed = None;
        state.delete_attempts = 0;
        state.delete_failures = 0;
        state.last_error = None;
        state.snapshot_error = None;
        state.candidates.clear();
        {
            let mut capture = state.capture.borrow_mut();
            capture.order_reports.clear();
            capture.fill_reports.clear();
            capture.clamped_raw_filled_qty.clear();
            capture.frozen = false;
        }

        match db.list_order_intents() {
            Ok(rows) => {
                let account_rows: Vec<PersistedOrderIntent> = rows
                    .into_iter()
                    .filter(|row| row.account_id == self.account_id)
                    .collect();
                if account_rows.is_empty() {
                    self.risk_gate.set_startup_intent_cleanup_blocked(false);
                    return;
                }
                state.candidates = account_rows;
                self.risk_gate.set_startup_intent_cleanup_blocked(true);
            }
            Err(err) => {
                let msg = format!(
                    "Startup terminal order_intents cleanup failed: unable to read startup order_intents snapshot: {err}"
                );
                eprintln!("velod live_host: {msg}");
                state.snapshot_error = Some(msg.clone());
                state.last_error = Some(msg.clone());
                self.risk_gate.set_startup_intent_cleanup_blocked(true);
                *self.last_reconcile_error.borrow_mut() = Some(msg);
                return;
            }
        }

        if msgbus::try_get_message_bus().is_some() {
            let order_pattern = MStr::<Pattern>::from(
                MessagingSwitchboard::reconciliation_raw_order_status_report_topic().as_str(),
            );
            let fill_pattern = MStr::<Pattern>::from(
                MessagingSwitchboard::reconciliation_raw_fill_report_topic().as_str(),
            );

            let capture_for_orders = Rc::clone(&state.capture);
            let order_handler = ShareableMessageHandler::from_typed::<OrderStatusReport, _>(
                move |report: &OrderStatusReport| {
                    let mut cap = capture_for_orders.borrow_mut();
                    if !cap.frozen {
                        cap.order_reports.push(report.clone());
                    }
                },
            );

            let capture_for_fills = Rc::clone(&state.capture);
            let fill_handler =
                ShareableMessageHandler::from_typed::<FillReport, _>(move |fill: &FillReport| {
                    let mut cap = capture_for_fills.borrow_mut();
                    if !cap.frozen {
                        cap.fill_reports.push(fill.clone());
                    }
                });

            msgbus::subscribe_any(order_pattern, order_handler.clone(), None);
            msgbus::subscribe_any(fill_pattern, fill_handler.clone(), None);
            state.subscriptions = Some(StartupCaptureSubscriptions {
                order_pattern,
                order_handler,
                fill_pattern,
                fill_handler,
            });
        }
    }

    /// Returns `true` while a per-row startup cleanup FIFO delete is actively awaiting SQLite commit.
    #[must_use]
    pub fn is_startup_intent_cleanup_in_flight(&self) -> bool {
        self.startup_intent_cleanup.borrow().in_flight
    }

    /// Defers committing staged risk limits to SQLite until background startup intent cleanup
    /// finishes committing, so `connect` never stalls on a write-locked SQLite writer while
    /// `Ready` remains withheld until both cleanup and staged risk limits commit durably.
    ///
    /// If `presets_consumed` is provided, it is set to `true` ONLY AFTER SQLite persistence
    /// commits with `Ok(())` so a `disconnect` cancelling the watcher before commit leaves
    /// one-shot startup presets unconsumed for the next `connect`.
    pub fn defer_staged_risk_limit_commit_until_cleanup(
        &self,
        presets_consumed: Option<Arc<AtomicBool>>,
    ) {
        let mut state = self.startup_intent_cleanup.borrow_mut();
        state.deferred_staged_risk_limit_commit = true;
        state.deferred_risk_presets_consumed = presets_consumed;
    }

    /// Returns a pure in-memory diagnostic snapshot of startup terminal `order_intents` cleanup.
    #[doc(hidden)]
    #[must_use]
    pub fn startup_intent_cleanup_diagnostics(&self) -> StartupIntentCleanupDiagnostics {
        let state = self.startup_intent_cleanup.borrow();
        StartupIntentCleanupDiagnostics {
            in_flight: state.in_flight,
            delete_attempts: state.delete_attempts,
            delete_failures: state.delete_failures,
            remaining_candidates: state.candidates.len(),
            last_error: state.last_error.clone(),
        }
    }

    /// Freezes the captured raw startup reconciliation reports and unsubscribes from `msgbus` so
    /// post-startup reports never enter the startup cleanup snapshot.
    pub(super) fn freeze_startup_reconciliation_capture(&self) {
        let clamped_raw_filled_qty = self
            .extension(None)
            .map(|ext| ext.reconciliation_clamped_order_raw_filled_qty())
            .unwrap_or_default();
        let mut state = self.startup_intent_cleanup.borrow_mut();
        // A reconciliation-initialized order has no submitted quantity. Even
        // complete trades prove only that the venue leg executed. A reloaded
        // intent retains its local Initialized event and never enters this set.
        let cache = self.cache.borrow();
        for order in cache.orders(
            Some(&self.primary_venue),
            None,
            None,
            Some(&self.account_id),
            None,
        ) {
            if self.primary_venue
                == velo_venues::VenuePlugin::venue(&velo_venues::HyperliquidPlugin)
                && order.init_event().reconciliation
                && order.is_reduce_only()
                && order.time_in_force() == TimeInForce::Ioc
                && order.order_type() == OrderType::Limit
                && order.status() == OrderStatus::Filled
                && let Some(oid) = order.venue_order_id()
                && let Some(mut outcome) = super::order_to_status_report(&order, self.account_id)
            {
                // The v7 terminal representation for an IOC with an unknown
                // submitted size. Any unexecuted remainder is canceled.
                outcome.order_status = OrderStatus::Canceled;
                outcome.cancel_reason =
                    Some(velo_command::protocol::ORIGINAL_QUANTITY_UNKNOWN.into());
                state.venue_only_iocs.insert(
                    (order.instrument_id(), order.client_order_id(), oid),
                    outcome,
                );
            }
        }
        {
            let mut capture = state.capture.borrow_mut();
            capture.clamped_raw_filled_qty = clamped_raw_filled_qty;
            capture.frozen = true;
        }
        state.subscriptions = None;
    }

    /// Detaches any active startup reconciliation `msgbus` subscriptions during teardown/abort.
    pub(super) fn detach_startup_reconciliation_capture(&self) {
        let mut state = self.startup_intent_cleanup.borrow_mut();
        state.capture.borrow_mut().frozen = true;
        state.subscriptions = None;
    }

    /// Verifies and cleans startup-reloaded authoritatively terminal `order_intents` rows
    /// one-by-one via `VeloIntentDatabase`'s FIFO writer, awaiting confirmed SQLite WAL commit
    /// for each row before clearing `startup_intent_cleanup_blocked`.
    pub(super) async fn cleanup_startup_terminal_order_intents(&self) -> Result<usize, String> {
        if !self.live_execution_enabled {
            return Ok(0);
        }

        let instrument_ids: Vec<InstrumentId> = {
            let cache = self.cache.borrow();
            cache
                .instruments(&self.primary_venue, None)
                .into_iter()
                .map(Instrument::id)
                .collect()
        };

        let (snapshot_error, candidates, order_reports, fill_reports, clamped_raw_filled_qty) = {
            let state = self.startup_intent_cleanup.borrow();
            let capture = state.capture.borrow();
            (
                state.snapshot_error.clone(),
                state.candidates.clone(),
                capture.order_reports.clone(),
                capture.fill_reports.clone(),
                capture.clamped_raw_filled_qty.clone(),
            )
        };

        if let Some(err) = snapshot_error {
            self.risk_gate.set_startup_intent_cleanup_blocked(true);
            self.risk_gate
                .sync_to_risk_engine(&self.risk_engine, &instrument_ids);
            *self.last_reconcile_error.borrow_mut() = Some(err.clone());
            self.startup_intent_cleanup.borrow_mut().last_error = Some(err.clone());
            return Err(err);
        }

        let Some(db) = self.intent_db.clone() else {
            self.risk_gate.set_startup_intent_cleanup_blocked(false);
            self.risk_gate
                .sync_to_risk_engine(&self.risk_engine, &instrument_ids);
            return Ok(0);
        };

        if candidates.is_empty() {
            self.commit_deferred_staged_risk_limits(&instrument_ids)
                .await?;
            self.risk_gate.set_startup_intent_cleanup_blocked(false);
            self.risk_gate
                .sync_to_risk_engine(&self.risk_engine, &instrument_ids);
            self.startup_intent_cleanup.borrow_mut().last_error = None;
            return Ok(0);
        }

        let evaluation = {
            let cache = self.cache.borrow();
            evaluate_startup_terminal_order_intents(
                self.account_id,
                &candidates,
                &order_reports,
                &fill_reports,
                &clamped_raw_filled_qty,
                &cache,
            )
        };

        let mut deleted_count = 0usize;
        for verified in evaluation.verified {
            let cid = verified.client_order_id;
            let db_for_write = db.clone();
            self.startup_intent_cleanup.borrow_mut().delete_attempts += 1;
            let commit_result = {
                let _in_flight =
                    CleanupInFlightGuard::enter(Rc::clone(&self.startup_intent_cleanup));
                tokio::task::spawn_blocking(move || {
                    db_for_write.remove_order_intent_committed(&cid)
                })
                .await
            };

            match commit_result {
                Ok(Ok(_deleted)) => {
                    deleted_count += 1;
                    self.startup_intent_cleanup
                        .borrow_mut()
                        .candidates
                        .retain(|row| row.client_order_id != cid);
                }
                Ok(Err(err)) => {
                    let msg = format!(
                        "Startup terminal order_intents cleanup failed for {} (cloid={}, oid={}): {err}",
                        verified.client_order_id, verified.cloid, verified.venue_order_id
                    );
                    eprintln!("velod live_host: {msg}");
                    self.risk_gate.set_startup_intent_cleanup_blocked(true);
                    self.risk_gate
                        .sync_to_risk_engine(&self.risk_engine, &instrument_ids);
                    *self.last_reconcile_error.borrow_mut() = Some(msg.clone());
                    {
                        let mut state = self.startup_intent_cleanup.borrow_mut();
                        state.delete_failures += 1;
                        state.last_error = Some(msg.clone());
                    }
                    return Err(msg);
                }
                Err(join_err) => {
                    let msg = format!(
                        "Startup terminal order_intents cleanup task failed for {} (cloid={}, oid={}): {join_err}",
                        verified.client_order_id, verified.cloid, verified.venue_order_id
                    );
                    eprintln!("velod live_host: {msg}");
                    self.risk_gate.set_startup_intent_cleanup_blocked(true);
                    self.risk_gate
                        .sync_to_risk_engine(&self.risk_engine, &instrument_ids);
                    *self.last_reconcile_error.borrow_mut() = Some(msg.clone());
                    {
                        let mut state = self.startup_intent_cleanup.borrow_mut();
                        state.delete_failures += 1;
                        state.last_error = Some(msg.clone());
                    }
                    return Err(msg);
                }
            }
        }

        // All verified terminal rows committed cleanly; commit any staged risk limits deferred
        // by degraded `connect` before lifting the startup cleanup latch.
        self.commit_deferred_staged_risk_limits(&instrument_ids)
            .await?;
        {
            let mut state = self.startup_intent_cleanup.borrow_mut();
            state.candidates.clear();
            state.last_error = None;
        }
        self.risk_gate.set_startup_intent_cleanup_blocked(false);
        self.risk_gate
            .sync_to_risk_engine(&self.risk_engine, &instrument_ids);
        let should_clear_err = self
            .last_reconcile_error
            .borrow()
            .as_deref()
            .is_some_and(|e| e.starts_with("Startup terminal order_intents cleanup"));
        if should_clear_err {
            *self.last_reconcile_error.borrow_mut() = None;
        }

        Ok(deleted_count)
    }

    async fn commit_deferred_staged_risk_limits(
        &self,
        instrument_ids: &[InstrumentId],
    ) -> Result<(), String> {
        let (should_commit, presets_consumed) = {
            let state = self.startup_intent_cleanup.borrow();
            (
                state.deferred_staged_risk_limit_commit,
                state.deferred_risk_presets_consumed.clone(),
            )
        };
        if !should_commit {
            return Ok(());
        }
        let risk_gate = self.risk_gate.clone();
        let commit_res = {
            let _guard = self.enter_blocking_db_op();
            tokio::task::spawn_blocking(move || {
                risk_gate.commit_staged_risk_limits()?;
                if let Some(flag) = presets_consumed {
                    flag.store(true, Ordering::Release);
                }
                Ok::<(), anyhow::Error>(())
            })
            .await
        };
        match commit_res {
            Ok(Ok(())) => {
                let mut state = self.startup_intent_cleanup.borrow_mut();
                state.deferred_staged_risk_limit_commit = false;
                state.deferred_risk_presets_consumed = None;
                Ok(())
            }
            Ok(Err(err)) => {
                let msg = format!(
                    "Startup terminal order_intents cleanup failed committing staged risk limits: {err}"
                );
                eprintln!("velod live_host: {msg}");
                self.risk_gate.set_startup_intent_cleanup_blocked(true);
                self.risk_gate
                    .sync_to_risk_engine(&self.risk_engine, instrument_ids);
                *self.last_reconcile_error.borrow_mut() = Some(msg.clone());
                self.startup_intent_cleanup.borrow_mut().last_error = Some(msg.clone());
                Err(msg)
            }
            Err(join_err) => {
                let msg = format!(
                    "Startup terminal order_intents cleanup staged risk-limit task failed: {join_err}"
                );
                eprintln!("velod live_host: {msg}");
                self.risk_gate.set_startup_intent_cleanup_blocked(true);
                self.risk_gate
                    .sync_to_risk_engine(&self.risk_engine, instrument_ids);
                *self.last_reconcile_error.borrow_mut() = Some(msg.clone());
                self.startup_intent_cleanup.borrow_mut().last_error = Some(msg.clone());
                Err(msg)
            }
        }
    }

    /// Test-only helper injecting a startup candidate + captured raw reports into this context
    /// so unit tests can exercise `cleanup_startup_terminal_order_intents()` deterministically.
    #[cfg(test)]
    pub(crate) fn seed_startup_intent_cleanup_for_test(
        &self,
        candidates: Vec<PersistedOrderIntent>,
        order_reports: Vec<OrderStatusReport>,
        fill_reports: Vec<FillReport>,
    ) {
        let mut state = self.startup_intent_cleanup.borrow_mut();
        state.candidates = candidates;
        state.snapshot_error = None;
        state.in_flight = false;
        state.delete_attempts = 0;
        state.delete_failures = 0;
        state.last_error = None;
        let mut cap = state.capture.borrow_mut();
        cap.order_reports = order_reports;
        cap.fill_reports = fill_reports;
        cap.clamped_raw_filled_qty.clear();
        cap.frozen = true;
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::cache::database::CacheDatabaseAdapter;
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide, OrderStatus, OrderType, TimeInForce, TradingState},
        events::{OrderAccepted, OrderCanceled, OrderEventAny, OrderFilled, OrderSubmitted},
        identifiers::{
            AccountId, ClientOrderId, InstrumentId, StrategyId, Symbol, TradeId, TraderId, Venue,
            VenueOrderId,
        },
        orders::{LimitOrder, Order, OrderAny},
        reports::{FillReport, OrderStatusReport},
        types::{Currency, Money, Price, Quantity},
    };
    use rusqlite::Connection;
    use rust_decimal::Decimal;
    use tempfile::tempdir;
    use tokio::{runtime::Builder, task::LocalSet};
    use velo_command::protocol::RecoveryState;
    use velo_venues::{OrderDenial, OrderGate, VenueRegistry};

    use super::*;
    use crate::{
        intent_db::{PersistedOrderIntent, VeloIntentDatabase, deterministic_cloid_hex},
        live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost},
        risk_gate::ProposedRiskOrder,
    };

    const TEST_ACCOUNT: &str = "HYPERLIQUID-001";

    fn test_account_id() -> AccountId {
        AccountId::from(TEST_ACCOUNT)
    }

    fn test_instrument_id() -> InstrumentId {
        InstrumentId::new(Symbol::from("BTC-USD-PERP"), Venue::from("HYPERLIQUID"))
    }

    fn make_reduce_only_ioc_order(cid: &str, qty: &str, px: &str) -> OrderAny {
        OrderAny::Limit(LimitOrder::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("VELO-MANUAL-001"),
            test_instrument_id(),
            ClientOrderId::from(cid),
            OrderSide::Sell,
            Quantity::from(qty),
            Price::from(px),
            TimeInForce::Ioc,
            None,
            false,
            true,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
        ))
    }

    fn persisted_row_for(order: &OrderAny, account_id: AccountId) -> PersistedOrderIntent {
        PersistedOrderIntent {
            client_order_id: order.client_order_id(),
            cloid: deterministic_cloid_hex(order.client_order_id()),
            instrument_id: order.instrument_id(),
            side: order.order_side().to_string(),
            qty: order.quantity().to_string(),
            price: order.price().map(|p| p.to_string()),
            order_type: order.order_type().to_string(),
            reduce_only: order.is_reduce_only(),
            account_id,
            client_id: None,
        }
    }

    fn apply_reconciled_partial_fill_canceled(
        order: &mut OrderAny,
        account_id: AccountId,
        oid: VenueOrderId,
        fill_qty: &str,
        trade_id: &str,
    ) {
        let ts = UnixNanos::from(1_700_000_001_000_000_000u64);
        order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                account_id,
                UUID4::new(),
                ts,
                ts,
            )))
            .unwrap();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                oid,
                account_id,
                UUID4::new(),
                ts,
                ts,
                true,
            )))
            .unwrap();
        if Decimal::from_str_exact(fill_qty).unwrap() > Decimal::ZERO {
            order
                .apply(OrderEventAny::Filled(OrderFilled::new(
                    order.trader_id(),
                    order.strategy_id(),
                    order.instrument_id(),
                    order.client_order_id(),
                    oid,
                    account_id,
                    TradeId::from(trade_id),
                    order.order_side(),
                    order.order_type(),
                    Quantity::from(fill_qty),
                    Price::from("50000.0"),
                    Currency::USDC(),
                    LiquiditySide::Taker,
                    UUID4::new(),
                    ts,
                    ts,
                    true,
                    None,
                    Some(Money::from("0.18 USDC")),
                    None,
                )))
                .unwrap();
        }
        order
            .apply(OrderEventAny::Canceled(OrderCanceled::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                UUID4::new(),
                ts,
                ts,
                true,
                Some(oid),
                Some(account_id),
                None,
            )))
            .unwrap();
    }

    fn make_order_report(
        account_id: AccountId,
        cid: Option<ClientOrderId>,
        oid: VenueOrderId,
        status: OrderStatus,
        qty: &str,
        filled_qty: &str,
    ) -> OrderStatusReport {
        let ts = UnixNanos::from(1_700_000_001_000_000_000u64);
        OrderStatusReport::new(
            account_id,
            test_instrument_id(),
            cid,
            oid,
            Some(OrderSide::Sell),
            OrderType::Limit,
            TimeInForce::Ioc,
            status,
            Quantity::from(qty),
            Quantity::from(filled_qty),
            ts,
            ts,
            ts,
            None,
        )
        .with_reduce_only(true)
    }

    fn make_fill_report(
        account_id: AccountId,
        cid: Option<ClientOrderId>,
        oid: VenueOrderId,
        trade_id: &str,
        last_qty: &str,
    ) -> FillReport {
        let ts = UnixNanos::from(1_700_000_001_000_000_000u64);
        FillReport::new(
            account_id,
            test_instrument_id(),
            oid,
            TradeId::from(trade_id),
            OrderSide::Sell,
            Quantity::from(last_qty),
            Price::from("50000.0"),
            Money::from("0.18 USDC"),
            LiquiditySide::Taker,
            cid,
            None,
            ts,
            ts,
            None,
        )
    }

    #[test]
    fn verifier_accepts_authoritative_partial_fill_canceled_reduce_only_ioc() {
        let account_id = test_account_id();
        let mut order = make_reduce_only_ioc_order("VELO-S6-POS-1", "0.01000", "49900.0");
        let row = persisted_row_for(&order, account_id);
        let oid = VenueOrderId::from("10000");
        apply_reconciled_partial_fill_canceled(
            &mut order,
            account_id,
            oid,
            "0.00743",
            "fill-10000",
        );

        let mut cache = Cache::default();
        cache.add_order(order.clone(), None, None, false).unwrap();
        cache
            .index_venue_order_id(&order.client_order_id(), &oid)
            .unwrap();

        let order_reports = vec![make_order_report(
            account_id,
            Some(order.client_order_id()),
            oid,
            OrderStatus::Canceled,
            "0.01000",
            "0.00743",
        )];
        let fill_reports = vec![make_fill_report(
            account_id,
            Some(order.client_order_id()),
            oid,
            "fill-10000",
            "0.00743",
        )];

        for (reduce_only, tif) in [(false, TimeInForce::Ioc), (true, TimeInForce::Gtc)] {
            let mut conflict = order_reports[0].clone();
            conflict.reduce_only = reduce_only;
            conflict.time_in_force = tif;
            let rejected = evaluate_startup_terminal_order_intents(
                account_id,
                std::slice::from_ref(&row),
                &[conflict],
                &fill_reports,
                &HashMap::new(),
                &cache,
            );
            assert!(rejected.verified.is_empty());
            assert_eq!(rejected.retained.len(), 1);
        }
        let eval = evaluate_startup_terminal_order_intents(
            account_id,
            &[row],
            &order_reports,
            &fill_reports,
            &HashMap::new(),
            &cache,
        );
        assert_eq!(eval.verified.len(), 1);
        assert!(eval.retained.is_empty());
        assert_eq!(eval.verified[0].client_order_id, order.client_order_id());
        assert_eq!(eval.verified[0].venue_order_id, oid);
        assert_eq!(
            eval.verified[0].filled_qty,
            Decimal::from_str_exact("0.00743").unwrap()
        );
    }

    #[test]
    fn verifier_retains_open_pending_and_missing_orders() {
        let account_id = test_account_id();

        // 1. Open / Accepted order (non-terminal)
        let mut open_order = make_reduce_only_ioc_order("VELO-S6-OPEN-1", "0.01000", "51000.0");
        let open_row = persisted_row_for(&open_order, account_id);
        let open_oid = VenueOrderId::from("10001");
        let ts = UnixNanos::from(1_700_000_001_000_000_000u64);
        open_order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                open_order.trader_id(),
                open_order.strategy_id(),
                open_order.instrument_id(),
                open_order.client_order_id(),
                account_id,
                UUID4::new(),
                ts,
                ts,
            )))
            .unwrap();
        open_order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                open_order.trader_id(),
                open_order.strategy_id(),
                open_order.instrument_id(),
                open_order.client_order_id(),
                open_oid,
                account_id,
                UUID4::new(),
                ts,
                ts,
                true,
            )))
            .unwrap();

        // 2. Missing from authoritative reports (even if absent from open orders)
        let mut missing_order =
            make_reduce_only_ioc_order("VELO-S6-MISSING-1", "0.01000", "49900.0");
        let missing_row = persisted_row_for(&missing_order, account_id);
        apply_reconciled_partial_fill_canceled(
            &mut missing_order,
            account_id,
            VenueOrderId::from("10002"),
            "0.00000",
            "unused",
        );

        let mut cache = Cache::default();
        cache
            .add_order(open_order.clone(), None, None, false)
            .unwrap();
        cache
            .index_venue_order_id(&open_order.client_order_id(), &open_oid)
            .unwrap();
        cache
            .add_order(missing_order.clone(), None, None, false)
            .unwrap();
        cache
            .index_venue_order_id(
                &missing_order.client_order_id(),
                &VenueOrderId::from("10002"),
            )
            .unwrap();

        let order_reports = vec![make_order_report(
            account_id,
            Some(open_order.client_order_id()),
            open_oid,
            OrderStatus::Accepted,
            "0.01000",
            "0.00000",
        )];

        let eval = evaluate_startup_terminal_order_intents(
            account_id,
            &[open_row, missing_row],
            &order_reports,
            &[],
            &HashMap::new(),
            &cache,
        );
        assert!(eval.verified.is_empty());
        assert_eq!(
            eval.retained,
            vec![
                (
                    open_order.client_order_id(),
                    StartupIntentRetentionReason::NonTerminalStatus(OrderStatus::Accepted),
                ),
                (
                    missing_order.client_order_id(),
                    StartupIntentRetentionReason::MissingAuthoritativeOrderReport,
                ),
            ]
        );
    }

    #[test]
    fn verifier_retains_ambiguous_or_mismatched_identity_chains() {
        let account_id = test_account_id();

        // Case A: persisted row cloid tampered / mismatched
        let mut bad_cloid_order =
            make_reduce_only_ioc_order("VELO-S6-CLOID-1", "0.01000", "49900.0");
        let mut bad_cloid_row = persisted_row_for(&bad_cloid_order, account_id);
        bad_cloid_row.cloid = "0x0000000000000000000000000000dead".to_owned();
        let oid_a = VenueOrderId::from("20001");
        apply_reconciled_partial_fill_canceled(
            &mut bad_cloid_order,
            account_id,
            oid_a,
            "0.00500",
            "fill-a",
        );

        // Case B: duplicate/ambiguous OrderStatusReports for the same CID
        let mut dup_order = make_reduce_only_ioc_order("VELO-S6-DUP-1", "0.01000", "49900.0");
        let dup_row = persisted_row_for(&dup_order, account_id);
        let oid_b = VenueOrderId::from("20002");
        apply_reconciled_partial_fill_canceled(
            &mut dup_order,
            account_id,
            oid_b,
            "0.00500",
            "fill-b",
        );

        // Case C: OID mismatch between OrderStatusReport and Cache
        let mut oid_mismatch_order =
            make_reduce_only_ioc_order("VELO-S6-OID-1", "0.01000", "49900.0");
        let oid_mismatch_row = persisted_row_for(&oid_mismatch_order, account_id);
        let oid_c_cache = VenueOrderId::from("20003");
        let oid_c_report = VenueOrderId::from("29999");
        apply_reconciled_partial_fill_canceled(
            &mut oid_mismatch_order,
            account_id,
            oid_c_cache,
            "0.00500",
            "fill-c",
        );

        // Case D: fill report attributed to wrong OID for same CID
        let mut bad_fill_order =
            make_reduce_only_ioc_order("VELO-S6-FILLID-1", "0.01000", "49900.0");
        let bad_fill_row = persisted_row_for(&bad_fill_order, account_id);
        let oid_d = VenueOrderId::from("20004");
        apply_reconciled_partial_fill_canceled(
            &mut bad_fill_order,
            account_id,
            oid_d,
            "0.00500",
            "fill-d",
        );

        let mut cache = Cache::default();
        for (ord, oid) in [
            (&bad_cloid_order, oid_a),
            (&dup_order, oid_b),
            (&oid_mismatch_order, oid_c_cache),
            (&bad_fill_order, oid_d),
        ] {
            cache.add_order(ord.clone(), None, None, false).unwrap();
            cache
                .index_venue_order_id(&ord.client_order_id(), &oid)
                .unwrap();
        }

        let order_reports = vec![
            make_order_report(
                account_id,
                Some(bad_cloid_order.client_order_id()),
                oid_a,
                OrderStatus::Canceled,
                "0.01000",
                "0.00500",
            ),
            make_order_report(
                account_id,
                Some(dup_order.client_order_id()),
                oid_b,
                OrderStatus::Canceled,
                "0.01000",
                "0.00500",
            ),
            make_order_report(
                account_id,
                Some(dup_order.client_order_id()),
                VenueOrderId::from("20099"),
                OrderStatus::Canceled,
                "0.01000",
                "0.00500",
            ),
            make_order_report(
                account_id,
                Some(oid_mismatch_order.client_order_id()),
                oid_c_report,
                OrderStatus::Canceled,
                "0.01000",
                "0.00500",
            ),
            make_order_report(
                account_id,
                Some(bad_fill_order.client_order_id()),
                oid_d,
                OrderStatus::Canceled,
                "0.01000",
                "0.00500",
            ),
        ];
        let fill_reports = vec![
            make_fill_report(
                account_id,
                Some(bad_cloid_order.client_order_id()),
                oid_a,
                "fill-a",
                "0.00500",
            ),
            make_fill_report(
                account_id,
                Some(dup_order.client_order_id()),
                oid_b,
                "fill-b",
                "0.00500",
            ),
            make_fill_report(
                account_id,
                Some(oid_mismatch_order.client_order_id()),
                oid_c_report,
                "fill-c",
                "0.00500",
            ),
            make_fill_report(
                account_id,
                Some(bad_fill_order.client_order_id()),
                VenueOrderId::from("99999"),
                "fill-d",
                "0.00500",
            ),
        ];

        let eval = evaluate_startup_terminal_order_intents(
            account_id,
            &[bad_cloid_row, dup_row, oid_mismatch_row, bad_fill_row],
            &order_reports,
            &fill_reports,
            &HashMap::new(),
            &cache,
        );
        assert!(eval.verified.is_empty());
        assert_eq!(
            eval.retained,
            vec![
                (
                    bad_cloid_order.client_order_id(),
                    StartupIntentRetentionReason::CloidMismatch,
                ),
                (
                    dup_order.client_order_id(),
                    StartupIntentRetentionReason::AmbiguousOrderReports,
                ),
                (
                    oid_mismatch_order.client_order_id(),
                    StartupIntentRetentionReason::CacheVenueOrderIdMismatch,
                ),
                (
                    bad_fill_order.client_order_id(),
                    StartupIntentRetentionReason::MismatchedFillAttribution,
                ),
            ]
        );
    }

    #[test]
    fn verifier_retains_when_fills_incomplete_or_unbacked() {
        let account_id = test_account_id();

        // Case A: report claims 0.00743 filled, Cache only applied 0.00300 (incomplete fills)
        let mut short_cache_order =
            make_reduce_only_ioc_order("VELO-S6-SHORT-1", "0.01000", "49900.0");
        let short_cache_row = persisted_row_for(&short_cache_order, account_id);
        let oid_short = VenueOrderId::from("30001");
        apply_reconciled_partial_fill_canceled(
            &mut short_cache_order,
            account_id,
            oid_short,
            "0.00300",
            "fill-short-1",
        );

        // Case B: report & Cache show 0.00743, but Cache trade_id is synthetic/inferred (not in FillReports)
        let mut inferred_order =
            make_reduce_only_ioc_order("VELO-S6-SYNTH-1", "0.01000", "49900.0");
        let inferred_row = persisted_row_for(&inferred_order, account_id);
        let oid_inferred = VenueOrderId::from("30002");
        apply_reconciled_partial_fill_canceled(
            &mut inferred_order,
            account_id,
            oid_inferred,
            "0.00743",
            "synthetic-uuid-trade",
        );

        let mut cache = Cache::default();
        for (ord, oid) in [
            (&short_cache_order, oid_short),
            (&inferred_order, oid_inferred),
        ] {
            cache.add_order(ord.clone(), None, None, false).unwrap();
            cache
                .index_venue_order_id(&ord.client_order_id(), &oid)
                .unwrap();
        }

        let order_reports = vec![
            make_order_report(
                account_id,
                Some(short_cache_order.client_order_id()),
                oid_short,
                OrderStatus::Canceled,
                "0.01000",
                "0.00743",
            ),
            make_order_report(
                account_id,
                Some(inferred_order.client_order_id()),
                oid_inferred,
                OrderStatus::Canceled,
                "0.01000",
                "0.00743",
            ),
        ];
        let fill_reports = vec![
            make_fill_report(
                account_id,
                Some(short_cache_order.client_order_id()),
                oid_short,
                "fill-short-1",
                "0.00300",
            ),
            make_fill_report(
                account_id,
                Some(short_cache_order.client_order_id()),
                oid_short,
                "fill-short-2",
                "0.00443",
            ),
            make_fill_report(
                account_id,
                Some(inferred_order.client_order_id()),
                oid_inferred,
                "venue-authoritative-tid",
                "0.00743",
            ),
        ];

        let eval = evaluate_startup_terminal_order_intents(
            account_id,
            &[short_cache_row, inferred_row],
            &order_reports,
            &fill_reports,
            &HashMap::new(),
            &cache,
        );
        assert!(eval.verified.is_empty());
        assert_eq!(
            eval.retained,
            vec![
                (
                    short_cache_order.client_order_id(),
                    StartupIntentRetentionReason::IncompleteOrMismatchedFills,
                ),
                (
                    inferred_order.client_order_id(),
                    StartupIntentRetentionReason::UnappliedFillsInCache,
                ),
            ]
        );
    }

    #[test]
    fn cleanup_never_deletes_newly_submitted_live_row_and_is_idempotent() {
        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let dir = tempdir().unwrap();
            let db_path = dir.path().join("intents.sqlite");
            let account_id = test_account_id();
            let db = VeloIntentDatabase::open(
                &db_path,
                velo_command::protocol::Environment::Testnet,
                account_id,
            )
            .unwrap();

            // Old persisted row captured during startup
            let old_init = make_reduce_only_ioc_order("VELO-S6-OLD-1", "0.01000", "49900.0");
            db.add_order(&old_init, None).unwrap();
            db.flush_writes().unwrap();
            let startup_snapshot = db.list_order_intents().unwrap();
            assert_eq!(startup_snapshot.len(), 1);

            // Newly submitted live row written AFTER startup snapshot capture
            let live_init = make_reduce_only_ioc_order("VELO-S6-LIVE-NEW-1", "0.01000", "49900.0");
            db.add_order(&live_init, None).unwrap();
            db.flush_writes().unwrap();
            assert_eq!(db.list_order_intents().unwrap().len(), 2);

            let host = LiveNodeHost::build_offline_live_for_test(
                &VenueRegistry::with_defaults(),
                TraderId::from("TRADER-001"),
                Venue::from("HYPERLIQUID"),
                account_id,
                true,
                None,
                Some(db.clone()),
                None,
                None,
                false,
                false,
                None,
                None,
            )
            .unwrap();

            let oid_old = VenueOrderId::from("40001");
            let mut old_reconciled = old_init.clone();
            apply_reconciled_partial_fill_canceled(
                &mut old_reconciled,
                account_id,
                oid_old,
                "0.00743",
                "fill-old-1",
            );

            // Even if the live row also happened to be terminal in Cache & reports, it is NOT in
            // the startup-reloaded snapshot and MUST NOT be deleted by startup cleanup!
            let oid_live = VenueOrderId::from("40002");
            let mut live_reconciled = live_init.clone();
            apply_reconciled_partial_fill_canceled(
                &mut live_reconciled,
                account_id,
                oid_live,
                "0.00743",
                "fill-live-1",
            );

            {
                let mut cache = host.ctx.cache.borrow_mut();
                cache
                    .add_order(old_reconciled.clone(), None, None, false)
                    .unwrap();
                cache
                    .index_venue_order_id(&old_reconciled.client_order_id(), &oid_old)
                    .unwrap();
                cache
                    .add_order(live_reconciled.clone(), None, None, false)
                    .unwrap();
                cache
                    .index_venue_order_id(&live_reconciled.client_order_id(), &oid_live)
                    .unwrap();
            }

            host.ctx.seed_startup_intent_cleanup_for_test(
                startup_snapshot,
                vec![
                    make_order_report(
                        account_id,
                        Some(old_reconciled.client_order_id()),
                        oid_old,
                        OrderStatus::Canceled,
                        "0.01000",
                        "0.00743",
                    ),
                    make_order_report(
                        account_id,
                        Some(live_reconciled.client_order_id()),
                        oid_live,
                        OrderStatus::Canceled,
                        "0.01000",
                        "0.00743",
                    ),
                ],
                vec![
                    make_fill_report(
                        account_id,
                        Some(old_reconciled.client_order_id()),
                        oid_old,
                        "fill-old-1",
                        "0.00743",
                    ),
                    make_fill_report(
                        account_id,
                        Some(live_reconciled.client_order_id()),
                        oid_live,
                        "fill-live-1",
                        "0.00743",
                    ),
                ],
            );

            let deleted = host
                .ctx
                .cleanup_startup_terminal_order_intents()
                .await
                .unwrap();
            assert_eq!(deleted, 1);

            let remaining = db.list_order_intents().unwrap();
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].client_order_id, live_init.client_order_id());

            // Second/repeated call is cleanly idempotent (0 deleted, 0 errors).
            let deleted_again = host
                .ctx
                .cleanup_startup_terminal_order_intents()
                .await
                .unwrap();
            assert_eq!(deleted_again, 0);
            assert!(!host.ctx.risk_gate.startup_intent_cleanup_blocked());

            drop(host);
        }));
    }

    #[test]
    fn fifo_delete_failure_keeps_opening_gate_closed_and_surfaces_diagnostics() {
        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let dir = tempdir().unwrap();
            let db_path = dir.path().join("intents_fail.sqlite");
            let account_id = test_account_id();
            let db = VeloIntentDatabase::open(
                &db_path,
                velo_command::protocol::Environment::Testnet,
                account_id,
            )
            .unwrap();

            let old_init = make_reduce_only_ioc_order("VELO-S6-FAIL-1", "0.01000", "49900.0");
            db.add_order(&old_init, None).unwrap();
            db.flush_writes().unwrap();
            let startup_snapshot = db.list_order_intents().unwrap();
            assert_eq!(startup_snapshot.len(), 1);

            // Install a SQLite trigger that forces DELETE FROM order_intents to fail atomically.
            {
                let conn = Connection::open(&db_path).unwrap();
                conn.execute_batch(
                    "CREATE TRIGGER block_order_intent_delete
                     BEFORE DELETE ON order_intents
                     BEGIN
                         SELECT RAISE(ABORT, 'simulated_fifo_delete_fault');
                     END;",
                )
                .unwrap();
            }

            let host = LiveNodeHost::build_offline_live_for_test(
                &VenueRegistry::with_defaults(),
                TraderId::from("TRADER-001"),
                Venue::from("HYPERLIQUID"),
                account_id,
                true,
                None,
                Some(db.clone()),
                None,
                None,
                false,
                false,
                None,
                None,
            )
            .unwrap();

            let opening_gate = OrderGate::new(OrderDenial::RiskPaused);
            opening_gate.open(opening_gate.state().generation);
            host.ctx.risk_gate.register_opening_gate(
                crate::engine_adapters::VenueOpeningGate::into_arc(opening_gate.clone()),
            );
            host.ctx.risk_gate.set_startup_intent_cleanup_blocked(true);
            assert!(!opening_gate.state().ready);

            let oid = VenueOrderId::from("50001");
            let mut reconciled = old_init.clone();
            apply_reconciled_partial_fill_canceled(
                &mut reconciled,
                account_id,
                oid,
                "0.00743",
                "fill-fail-1",
            );
            {
                let mut cache = host.ctx.cache.borrow_mut();
                cache
                    .add_order(reconciled.clone(), None, None, false)
                    .unwrap();
                cache
                    .index_venue_order_id(&reconciled.client_order_id(), &oid)
                    .unwrap();
            }
            host.ctx.seed_startup_intent_cleanup_for_test(
                startup_snapshot,
                vec![make_order_report(
                    account_id,
                    Some(reconciled.client_order_id()),
                    oid,
                    OrderStatus::Canceled,
                    "0.01000",
                    "0.00743",
                )],
                vec![make_fill_report(
                    account_id,
                    Some(reconciled.client_order_id()),
                    oid,
                    "fill-fail-1",
                    "0.00743",
                )],
            );

            let err = host
                .ctx
                .cleanup_startup_terminal_order_intents()
                .await
                .unwrap_err();
            assert!(err.contains("Startup terminal order_intents cleanup failed"));
            assert!(err.contains("simulated_fifo_delete_fault"));
            assert!(host.ctx.risk_gate.startup_intent_cleanup_blocked());
            assert!(host.ctx.risk_gate.account_reconcile_blocking());
            assert!(!opening_gate.state().ready);
            assert_eq!(
                host.ctx.risk_engine.borrow().trading_state(),
                TradingState::Reducing
            );
            assert_eq!(
                host.ctx.recovery_status().last_error.as_deref(),
                Some(err.as_str())
            );
            assert_ne!(host.ctx.recovery_status().state, RecoveryState::Ready);

            // Opening order is blocked fail-closed while reduce-only remains allowed.
            let cache = host.ctx.cache.borrow();
            let open_err = host
                .ctx
                .risk_gate
                .admit_with_leg_count(
                    &cache,
                    &[ProposedRiskOrder {
                        client_order_id: ClientOrderId::from("VELO-PROBE-OPEN"),
                        instrument_id: test_instrument_id(),
                        reduce_only: false,
                        notional: Some(Decimal::from(100)),
                    }],
                    1,
                )
                .unwrap_err();
            assert_eq!(open_err.code, "reconciliation_required");
            host.ctx
                .risk_gate
                .admit_with_leg_count(
                    &cache,
                    &[ProposedRiskOrder {
                        client_order_id: ClientOrderId::from("VELO-PROBE-REDUCE"),
                        instrument_id: test_instrument_id(),
                        reduce_only: true,
                        notional: Some(Decimal::from(100)),
                    }],
                    1,
                )
                .unwrap();
            drop(cache);

            // Row remains persisted in SQLite because the FIFO delete commit failed.
            assert_eq!(db.list_order_intents().unwrap().len(), 1);

            drop(host);
        }));
    }

    #[test]
    fn verifier_retains_down_clamped_reduce_only_report_when_fills_below_raw_venue_executed() {
        let account_id = test_account_id();
        let mut order = make_reduce_only_ioc_order("VELO-S6-CLAMPED-1", "0.01000", "49900.0");
        let row = persisted_row_for(&order, account_id);
        let oid = VenueOrderId::from("60001");
        // #27 normalization down-clamped report and Cache to the 0.00300 fill from userFills,
        // while the venue's raw `origSz - sz` executed size was 0.00743.
        apply_reconciled_partial_fill_canceled(
            &mut order,
            account_id,
            oid,
            "0.00300",
            "fill-60001",
        );

        let mut cache = Cache::default();
        cache.add_order(order.clone(), None, None, false).unwrap();
        cache
            .index_venue_order_id(&order.client_order_id(), &oid)
            .unwrap();

        let order_reports = vec![make_order_report(
            account_id,
            Some(order.client_order_id()),
            oid,
            OrderStatus::Canceled,
            "0.01000",
            "0.00300",
        )];
        let fill_reports = vec![make_fill_report(
            account_id,
            Some(order.client_order_id()),
            oid,
            "fill-60001",
            "0.00300",
        )];

        let mut clamped_raw = HashMap::new();
        clamped_raw.insert(
            (test_instrument_id(), oid),
            Decimal::from_str_exact("0.00743").unwrap(),
        );

        let eval = evaluate_startup_terminal_order_intents(
            account_id,
            &[row],
            &order_reports,
            &fill_reports,
            &clamped_raw,
            &cache,
        );
        assert!(eval.verified.is_empty());
        assert_eq!(
            eval.retained,
            vec![(
                order.client_order_id(),
                StartupIntentRetentionReason::ClampedVenueFilledQty,
            )]
        );
    }
}
