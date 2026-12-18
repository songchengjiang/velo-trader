//! Native plans execute on Hyperliquid, independently of the daemon and ordinary order cache.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use nautilus_common::cache::Cache;
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_execution::reconciliation::{
    RECONCILIATION_ORDER_TAG, inferred_reconciliation_trade_ids,
};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
    events::{OrderEventAny, OrderFilled},
    identifiers::{ClientOrderId, InstrumentId, PositionId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::Position,
    reports::ExecutionMassStatus,
};
use rust_decimal::Decimal;
use tokio::time::Instant;
use velo_command::{
    command::{Amount, Side, TWAP_MAX_MINUTES, TWAP_MIN_MINUTES, TwapArgs, TwapCmd},
    protocol::{CommandError, ExchangeResult, TwapCancel, TwapHistoryEntry, TwapPlaced},
};
use velo_engine_core::risk_guard::{OpeningPriceCheck, ProposedRiskOrder, quote_budget_remaining};
use velo_storage::{AuditEvent, AuditRecord};
use velo_venues::{OrderDenial, VenueError, VenueTwap, VenueTwapRequest};

use super::{LiveNodeContext, venue_err_to_cmd, venue_query};

fn invalid(reason: impl std::fmt::Display) -> CommandError {
    CommandError::new("invalid_input", reason.to_string())
}

#[derive(Default)]
pub(super) struct TwapBook {
    // Local reservation keys never go on the wire. Keep the original key
    // through recovery, even when the first venue ID arrives via history.
    pending: Option<PendingTwap>,
    live: HashMap<u64, TwapHold>,
    // A terminal observation alone cannot retire a reservation.
    terminal: HashSet<u64>,
    // This book belongs to one execution account. The venue ID and
    // immutable plan identity must agree across all reads on that account.
    progress: HashMap<u64, PlanProgress>,
    // Signed net at the covered quantities, including pre-existing positions.
    position_basis: HashMap<String, PositionBasis>,
    observation: u64,
    readers: usize,
}

// A history read can be waiting for slice fills even after the exchange
// has returned the raw candidates. Cancellation must retire the reader too.
struct HistoryRead<'a>(&'a LiveNodeContext);

impl Drop for HistoryRead<'_> {
    fn drop(&mut self) {
        let mut book = self.0.execution.twaps.borrow_mut();
        book.readers -= 1;
    }
}

struct PositionBasis {
    net: Decimal,
    // Cumulative signed fills, keyed by local order, at the same boundary as net.
    ordinary: HashMap<ClientOrderId, Decimal>,
    owner: Option<ReductionOwner>,
}

#[derive(Clone, Copy)]
struct ReductionOwner {
    pid: PositionId,
    opening: ClientOrderId,
    since_ns: u64,
    adjustment: Decimal,
    last_repair: Option<ClientOrderId>,
}

// Claimed venue orders also have reconciliation=true, and without a CLOID
// their CID equals the OID. Even the initial fill can be inferred. Only the
// native position-repair tag AND a verified synthetic fill exempt an order.
fn position_repair(order: &OrderAny) -> Result<Option<&OrderFilled>, String> {
    if !order.init_event().reconciliation
        || !order
            .tags()
            .is_some_and(|tags| tags.iter().any(|t| t.as_str() == RECONCILIATION_ORDER_TAG))
    {
        return Ok(None);
    }
    let invalid = || {
        format!(
            "Cannot verify synthetic position repair {}",
            order.client_order_id()
        )
    };
    let OrderEventAny::Filled(fill) = order.last_event() else {
        return Err(invalid());
    };
    if order.order_type() != OrderType::Market
        || order.time_in_force() != TimeInForce::Gtc
        || order.status() != OrderStatus::Filled
        || order.is_reduce_only()
        || order.quantity() != fill.last_qty
        || order.filled_qty() != fill.last_qty
        || order.client_order_id() != fill.client_order_id
        || order.venue_order_id() != Some(fill.venue_order_id)
        || fill.venue_order_id.as_str() != fill.client_order_id.as_str()
        || order.account_id() != Some(fill.account_id)
        || order.instrument_id() != fill.instrument_id
        || order.strategy_id() != fill.strategy_id
        || order.order_side() != fill.order_side
        || order.position_id() != fill.position_id
        || fill.position_id.is_none()
        || inferred_reconciliation_trade_ids(order).map_err(|_| invalid())? != [fill.trade_id]
    {
        return Err(invalid());
    }
    Ok(Some(fill))
}

impl ReductionOwner {
    // Check every fill both when recording the offset and before routing
    // a close. A real manual fill and a later repair can share one PID.
    fn repair_id(&self, cache: &Cache, p: &Position) -> Option<ClientOrderId> {
        if p.id == self.pid
            || p.strategy_id.as_str() != crate::manual_desk::MANUAL_DESK_STRATEGY_ID
            || p.signed_decimal_qty() != self.adjustment
            || p.opening_order_id != p.events.first()?.client_order_id
        {
            return None;
        }
        for e in &p.events {
            let order = cache.order(&e.client_order_id)?;
            if e.ts_init.as_u64() < self.since_ns
                || e.account_id != p.account_id
                || e.instrument_id != p.instrument_id
                || e.strategy_id != p.strategy_id
                || e.position_id != Some(p.id)
                || (e.order_side == OrderSide::Buy) != self.adjustment.is_sign_positive()
                || position_repair(&order).ok().flatten() != Some(e)
            {
                return None;
            }
        }
        Some(p.events.last()?.client_order_id)
    }
}

impl PositionBasis {
    fn ordinary_delta(&self, current: &HashMap<ClientOrderId, Decimal>) -> Result<Decimal, String> {
        // Do not infer a reverse trade from a missing order or a reset CID.
        for (cid, previous) in &self.ordinary {
            if !current.get(cid).is_some_and(|qty| {
                qty.is_sign_positive() == previous.is_sign_positive() && qty.abs() >= previous.abs()
            }) {
                return Err(format!("Cannot verify prior ordinary fill {cid}"));
            }
        }
        Ok(current
            .iter()
            .map(|(cid, qty)| *qty - self.ordinary.get(cid).copied().unwrap_or_default())
            .sum())
    }
}

struct PlanProgress {
    highest: VenueTwap,
    // Only advanced by a successfully verified account image.
    covered: Decimal,
}

impl PlanProgress {
    fn delta(&self) -> Decimal {
        let qty = self.highest.executed_quantity - self.covered;
        if self.highest.side == OrderSide::Buy {
            qty
        } else {
            -qty
        }
    }
}

struct TwapHold {
    order: ProposedRiskOrder,
    coin: String,
    minutes: u32,
    randomize: bool,
    last: Option<VenueTwap>,
    local: bool,
}

impl TwapHold {
    fn matches(&self, row: &VenueTwap) -> bool {
        row.coin == self.coin
            && row.quantity == self.order.quantity
            && row.side == self.order.side
            && row.reduce_only == self.order.reduce_only
            && row.minutes == self.minutes
            && row.randomize == self.randomize
            && self.last.as_ref().is_none_or(|prev| {
                prev.started_at_ms == row.started_at_ms
                    && prev.updated_at_ms <= row.updated_at_ms
                    && prev.executed_quantity <= row.executed_quantity
            })
    }
}

struct PendingTwap {
    hold: TwapHold,
    before: HashSet<u64>,
    candidates: HashSet<u64>,
    submitted_ms: u64,
    unknown_ms: Option<u64>,
    cancel_on_ack: bool,
}

impl PendingTwap {
    fn candidate(&self, row: &VenueTwap, until: u64) -> bool {
        row.twap_id != 0
            && !self.before.contains(&row.twap_id)
            && (self.submitted_ms..=until).contains(&row.started_at_ms)
            && self.hold.matches(row)
    }
}

fn same_plan(a: &VenueTwap, b: &VenueTwap) -> bool {
    a.started_at_ms == b.started_at_ms
        && a.coin == b.coin
        && a.side == b.side
        && a.quantity == b.quantity
        && a.reduce_only == b.reduce_only
        && a.minutes == b.minutes
        && a.randomize == b.randomize
}

impl TwapBook {
    // Evidence belongs to the attempt. Recording an observation never consumes
    // the attempt or releases risk, even if the following account read fails.
    fn observe(&mut self, history: &[VenueTwap]) {
        for row in history {
            if let Some(p) = &mut self.pending
                && p.candidate(
                    row,
                    p.unknown_ms
                        .unwrap_or_else(|| get_atomic_clock_realtime().get_time_ms()),
                )
                && p.candidates.insert(row.twap_id)
            {
                self.observation += 1;
            }
            let Some(progress) = self.progress.get_mut(&row.twap_id) else {
                self.progress.insert(
                    row.twap_id,
                    PlanProgress {
                        highest: row.clone(),
                        covered: Decimal::ZERO,
                    },
                );
                self.observation += 1;
                continue;
            };
            let prev = &mut progress.highest;
            if !same_plan(prev, row) {
                // Invalidate an in-flight read without mixing two identities.
                self.observation += 1;
                continue;
            }
            let advanced = row.executed_quantity > prev.executed_quantity;
            let ended = prev.is_active() && !row.is_active();
            if advanced {
                prev.executed_quantity = row.executed_quantity;
                prev.executed_notional = row.executed_notional;
            }
            if ended {
                prev.status.clone_from(&row.status);
            }
            if advanced || ended {
                prev.updated_at_ms = prev.updated_at_ms.max(row.updated_at_ms);
                self.observation += 1;
            }
        }
    }

    fn has_uncovered_terminal(&self) -> bool {
        self.progress
            .values()
            .any(|p| !p.highest.is_active() && !p.delta().is_zero())
    }

    pub(super) fn unconfirmed_count(&self) -> u32 {
        self.pending.is_some().into()
    }

    fn mark_for_cancel(&mut self, scope: Option<InstrumentId>) -> bool {
        if let Some(pending) = &mut self.pending
            && scope.is_none_or(|id| id == pending.hold.order.instrument_id)
        {
            pending.cancel_on_ack = true;
            return true;
        }
        false
    }

    // Hyperliquid has no TWAP CLOID. Never match on market, price or quantity
    // alone. Only consider IDs new to this serialized submission, with every
    // immutable request field and venue start inside the dispatch interval.
    fn recovery_binding(&self, history: &[VenueTwap]) -> Option<(ClientOrderId, u64)> {
        let pending = self.pending.as_ref()?;
        let until = pending.unknown_ms?;
        let mut candidates = history.iter().filter(|row| {
            pending.candidate(row, until)
                && pending.candidates.iter().all(|&id| id == row.twap_id)
                && !self.live.contains_key(&row.twap_id)
                && !self.terminal.contains(&row.twap_id)
        });
        let row = candidates.next()?;
        candidates
            .next()
            .is_none()
            .then_some((pending.hold.order.client_order_id, row.twap_id))
    }

    fn changed(&self, history: &[VenueTwap]) -> bool {
        self.has_uncovered_terminal()
            || self.recovery_binding(history).is_some()
            || history.iter().any(|row| {
                if self.terminal.contains(&row.twap_id) {
                    return !same_plan(&self.progress[&row.twap_id].highest, row);
                }
                self.live.get(&row.twap_id).map_or_else(
                    || row.is_active(),
                    |hold| !row.is_active() || !hold.matches(row),
                )
            })
    }
}

pub(super) struct TwapSnapshot {
    history: Vec<VenueTwap>,
    restored: HashMap<u64, ProposedRiskOrder>,
    binding: Option<(ClientOrderId, u64)>,
    observation: u64,
    settled: HashMap<String, PositionBasis>,
}

impl TwapSnapshot {
    pub(super) fn needs_fresh_positions(&self, snapshot_ms: u64) -> bool {
        // TWAP event times have one-second resolution. Do not reuse a startup
        // snapshot that might precede the last fill of a newly finished plan.
        // A zero in the terminal row does not exclude a racing slice fill.
        self.history
            .iter()
            .any(|r| !r.is_active() && r.updated_at_ms.saturating_add(999) >= snapshot_ms)
    }
}

fn attempt_id() -> ClientOrderId {
    ClientOrderId::from(format!("TWAP-{}", UUID4::new()).as_str())
}

fn check_position(
    side: OrderSide,
    qty: Decimal,
    position: Option<(OrderSide, Decimal)>,
) -> Result<(), CommandError> {
    let Some((direction, size)) = position else {
        return Err(CommandError::new(
            "no_open_position",
            "Reduce-only TWAP requires an open position",
        ));
    };
    if direction == side || qty > size {
        return Err(invalid(
            "Reduce-only TWAP must oppose the position and cannot exceed its size",
        ));
    }
    Ok(())
}

fn check_quote(
    quote: QuoteTick,
    id: InstrumentId,
    now: u64,
    budget: Duration,
) -> Result<Duration, CommandError> {
    if quote.instrument_id != id
        || !quote.bid_price.is_positive()
        || quote.bid_price > quote.ask_price
        || quote.ts_event.as_u64() > now
    {
        return Err(CommandError::new(
            "quote_invalid",
            "Invalid TWAP reference quote",
        ));
    }
    quote_budget_remaining(&quote, now, budget)
        .filter(|left| !left.is_zero())
        .ok_or_else(|| CommandError::new("quote_stale", "TWAP reference quote expired"))
}

fn plan_size(
    inst: &InstrumentAny,
    amount: Amount,
    quote: QuoteTick,
    side: OrderSide,
) -> Result<Decimal, CommandError> {
    let price = if side == OrderSide::Buy {
        quote.ask_price
    } else {
        quote.bid_price
    };
    let base = match amount {
        Amount::Base(n) => Some(n),
        Amount::QuoteUsd(n) => n.checked_div(price.as_decimal()),
        Amount::Percent(_) => None,
    }
    .filter(|n| *n > Decimal::ZERO)
    .ok_or_else(|| invalid("TWAP requires a positive quantity or USD amount"))?;
    let qty = inst
        .try_make_qty_from_decimal(base, Some(true))
        .map_err(invalid)?;
    let size = qty.as_decimal();
    if qty.is_zero()
        || (matches!(amount, Amount::Base(_)) && size != base)
        || inst.min_quantity().is_some_and(|min| qty < min)
        || inst.max_quantity().is_some_and(|max| qty > max)
    {
        return Err(invalid(
            "TWAP quantity must be on the instrument size grid and within its limits",
        ));
    }
    if size
        .checked_mul(price.as_decimal())
        .is_none_or(|n| n < Decimal::from(100))
    {
        return Err(invalid(
            "Native TWAP requires at least 100 USD after rounding to the quantity step",
        ));
    }
    Ok(size)
}

fn proposed(
    quote: QuoteTick,
    request: VenueTwapRequest,
) -> Result<ProposedRiskOrder, CommandError> {
    // Reserve the whole schedule with the venue's 3% slice slippage allowance.
    // A TWAP has no fixed price for the full duration.
    let price = if request.side == OrderSide::Buy {
        quote.ask_price
    } else {
        quote.bid_price
    };
    let notional = price
        .as_decimal()
        .checked_mul(Decimal::new(103, 2))
        .and_then(|p| p.checked_mul(request.quantity))
        .ok_or_else(|| invalid("TWAP notional overflow"))?;
    Ok(ProposedRiskOrder {
        client_order_id: attempt_id(),
        instrument_id: quote.instrument_id,
        strategy_id: None,
        side: request.side,
        price,
        quantity: request.quantity,
        reduce_only: request.reduce_only,
        notional: Some(notional),
        is_resting_limit: false,
    })
}

impl LiveNodeContext {
    // Native schedules are absent from the ordinary open-order endpoint.
    // Check for an external exit that arrived since the last account sync.
    pub(super) async fn unverified_close_twaps(&self) -> Result<HashSet<String>, CommandError> {
        if !self.venue.live_execution_enabled || self.venue.adapter.is_none() {
            return Ok(HashSet::new());
        }
        let history = self.twap_history().await?;
        let book = self.execution.twaps.borrow();
        let unverified = history
            .iter()
            .filter(|row| {
                row.reduce_only
                    && row.is_active()
                    && !book
                        .live
                        .get(&row.twap_id)
                        .is_some_and(|hold| hold.local && hold.matches(row))
                    && !(book.terminal.contains(&row.twap_id)
                        && same_plan(&book.progress[&row.twap_id].highest, row))
            })
            .map(|r| r.coin.clone())
            .collect();
        if book.has_uncovered_terminal() {
            self.request_twap_sync();
        }
        Ok(unverified)
    }

    pub(super) fn local_reduce_twaps(
        &self,
        id: InstrumentId,
        side: OrderSide,
    ) -> HashMap<ClientOrderId, Decimal> {
        let book = self.execution.twaps.borrow();
        book.live
            .iter()
            .map(|(id, hold)| {
                (
                    hold,
                    book.progress.get(id).map_or(Decimal::ZERO, |p| p.covered),
                )
            })
            .chain(book.pending.iter().map(|p| (&p.hold, Decimal::ZERO)))
            .filter(|(h, _)| {
                h.local
                    && h.order.instrument_id == id
                    && h.order.side == side
                    && h.order.reduce_only
            })
            // An observed slice still competes with other exits until the
            // corresponding position movement has been verified.
            .map(|(h, covered)| (h.order.client_order_id, h.order.quantity - covered))
            .collect()
    }

    pub(crate) fn twap_in_flight(&self) -> bool {
        self.execution.twaps.borrow().pending.is_some()
    }

    pub(crate) fn cancel_pending_twap(&self, scope: Option<InstrumentId>) -> bool {
        self.execution.twaps.borrow_mut().mark_for_cancel(scope)
    }

    fn require_live_twap(&self) -> Result<(), CommandError> {
        if !self.venue.live_execution_enabled || self.venue.adapter.is_none() {
            return Err(CommandError::new(
                "unsupported_venue",
                "Native TWAP requires a live Hyperliquid account",
            ));
        }
        Ok(())
    }

    fn start_history_read(&self) -> HistoryRead<'_> {
        let mut book = self.execution.twaps.borrow_mut();
        book.readers += 1;
        book.observation += 1;
        HistoryRead(self)
    }

    async fn twap_history(&self) -> Result<Vec<VenueTwap>, CommandError> {
        self.require_live_twap()?;
        let _reading = self.start_history_read();
        let history = venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_twap_history(),
            "exchange_query_timeout",
            "TWAP history timed out",
        )
        .await?;
        self.record_twap_evidence(&history);
        Ok(history)
    }

    pub(super) async fn query_twaps(
        &self,
        instrument: Option<&InstrumentAny>,
        id: Option<u64>,
    ) -> Result<Vec<TwapHistoryEntry>, CommandError> {
        if id == Some(0) {
            return Err(invalid("TWAP ID must be positive"));
        }
        self.require_live_twap()?;
        let _reading = self.start_history_read();
        let history = venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_twap_progress_observed(|rows| {
                    self.record_twap_evidence(rows);
                    self.request_sync_if_changed(rows);
                }),
            "exchange_query_timeout",
            "TWAP progress query timed out",
        )
        .await?;
        self.record_twap_evidence(&history);
        self.request_sync_if_changed(&history);
        Ok(history
            .into_iter()
            .filter(|r| {
                id.is_none_or(|id| id == r.twap_id)
                    && instrument.is_none_or(|i| i.raw_symbol().as_str() == r.coin)
            })
            .take(50)
            .map(|r| TwapHistoryEntry {
                twap_id: r.twap_id,
                coin: r.coin,
                status: r.status,
                side: if r.side == OrderSide::Buy {
                    Side::Buy
                } else {
                    Side::Sell
                },
                size: r.quantity,
                executed_size: r.executed_quantity,
                executed_notional: r.executed_notional,
                minutes: r.minutes,
                randomize: r.randomize,
                reduce_only: r.reduce_only,
                ts_ms: r.updated_at_ms,
            })
            .collect())
    }

    pub(super) async fn execute_twap(
        &self,
        cmd: &TwapCmd,
        inst: &InstrumentAny,
    ) -> Result<ExchangeResult, CommandError> {
        self.require_live_twap()?;
        match cmd {
            TwapCmd::Buy(args) => self.place_twap(inst, Side::Buy, args).await,
            TwapCmd::Sell(args) => self.place_twap(inst, Side::Sell, args).await,
            TwapCmd::Cancel { twap_id, .. } => self.cancel_twap(inst, *twap_id).await,
        }
    }

    fn admit_twap(
        &self,
        quote: QuoteTick,
        request: VenueTwapRequest,
        book: &velo_engine_core::risk_guard::OrderBookFreshness,
    ) -> Result<ProposedRiskOrder, CommandError> {
        let risk = proposed(quote, request)?;
        let check = OpeningPriceCheck {
            instrument_id: risk.instrument_id,
            side: risk.side,
            quantity: request.quantity,
            reduce_only: request.reduce_only,
            worst_exec_price: risk.price.as_decimal()
                * Decimal::new(
                    if request.side == OrderSide::Buy {
                        103
                    } else {
                        97
                    },
                    2,
                ),
        };
        self.execution.risk_gate.admit_with_price_guard(
            std::slice::from_ref(&risk),
            &[check],
            Some(book),
            1,
        )?;
        Ok(risk)
    }

    async fn place_twap(
        &self,
        inst: &InstrumentAny,
        side: Side,
        args: &TwapArgs,
    ) -> Result<ExchangeResult, CommandError> {
        if !(TWAP_MIN_MINUTES..=TWAP_MAX_MINUTES).contains(&args.minutes) {
            return Err(invalid("TWAP duration must be 5 to 10080 whole minutes"));
        }
        self.require_current_account()?;
        let adapter = self.venue.require_adapter(self.primary_venue)?;
        let handle = adapter.execution_handle().ok_or_else(|| {
            CommandError::new("execution_unavailable", "Missing TWAP execution connection")
        })?;
        let quote = self.query_venue_quote(inst).await?;
        // Serialize admission and binding with account snapshots. Never hold a
        // Cache or TWAP book borrow across the exchange acknowledgement.
        let _lock = self.execution.reconcile_lock.lock().await;
        self.require_current_account()?;
        if self.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Emergency stop in progress",
            ));
        }
        if let Some(pending) = &self.execution.twaps.borrow().pending {
            let reason = if pending.candidates.len() > 1 {
                "Multiple venue plans match this request and its identity remains ambiguous."
            } else {
                "Unconfirmed TWAP submission."
            };
            return Err(CommandError::new(
                "twap_unconfirmed",
                format!("{reason} Check query twap and positions. Do not resubmit automatically."),
            ));
        }
        let history = self.twap_history().await?;
        self.request_sync_if_changed(&history);
        let before = {
            let book = self.execution.twaps.borrow();
            book.progress
                .keys()
                .chain(book.live.keys())
                .copied()
                .collect()
        };
        self.require_current_account()?;
        if self.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Emergency stop in progress",
            ));
        }
        let book = self.order_book_freshness(inst.id(), Some(quote));
        let remaining = check_quote(
            quote,
            inst.id(),
            book.now_ns,
            self.execution
                .risk_gate
                .price_freshness_budget()
                .unwrap_or(Duration::from_secs(10)),
        )?;
        let deadline = Instant::now() + remaining;
        let size = plan_size(inst, args.amount, quote, side.into())?;
        if args.reduce_only {
            check_position(
                side.into(),
                size,
                self.sizing_inputs(inst, false, true)?.position,
            )?;
        }
        let request = VenueTwapRequest {
            side: side.into(),
            quantity: size,
            reduce_only: args.reduce_only,
            minutes: args.minutes,
            randomize: args.randomize,
        };
        let guard = handle
            .gates
            .acquire_order_guard(!args.reduce_only)
            .and_then(|guard| guard.with_pre_send_deadline(deadline, OrderDenial::QuoteStale))
            .map_err(|e| venue_err_to_cmd(e.into()))?;
        // Validate the baseline before reserving risk. The private stream
        // may already have advanced by the time the ACK arrives.
        let basis = if self
            .execution
            .twaps
            .borrow()
            .live
            .values()
            .any(|h| h.order.instrument_id == inst.id())
        {
            None
        } else {
            let cache = self.node.cache.borrow();
            let positions = cache.positions_open_refs(
                None,
                Some(&inst.id()),
                None,
                Some(&self.account_id),
                None,
            );
            let net = positions.iter().map(|p| p.signed_decimal_qty()).sum();
            let owner = match positions.as_slice() {
                [p] if args.reduce_only
                    && velo_engine_core::risk_guard::verified_position_owner(&cache, p) =>
                {
                    Some(ReductionOwner {
                        pid: p.id,
                        opening: p.opening_order_id,
                        since_ns: get_atomic_clock_realtime().get_time_ns().as_u64(),
                        adjustment: Decimal::ZERO,
                        last_repair: None,
                    })
                }
                _ => None,
            };
            Some(PositionBasis {
                net,
                ordinary: self
                    .ordinary_fills(inst.id())
                    .map_err(|e| CommandError::new("recovery_in_progress", e))?,
                owner,
            })
        };
        let risk = self.admit_twap(quote, request, &book)?;
        let cid = risk.client_order_id;
        if let Some(basis) = basis {
            self.execution
                .twaps
                .borrow_mut()
                .position_basis
                .insert(inst.raw_symbol().to_string(), basis);
        }
        self.execution.twaps.borrow_mut().pending = Some(PendingTwap {
            hold: TwapHold {
                order: risk,
                coin: inst.raw_symbol().to_string(),
                minutes: args.minutes,
                randomize: args.randomize,
                last: None,
                local: true,
            },
            before,
            submitted_ms: get_atomic_clock_realtime().get_time_ms(),
            candidates: HashSet::new(),
            unknown_ms: None,
            cancel_on_ack: false,
        });
        let audit = |action: &str, id| {
            self.execution
                .audit_log
                .record(AuditRecord::now(AuditEvent::NativeTwap {
                    action: action.to_owned(),
                    attempt_id: Some(cid.to_string()),
                    twap_id: id,
                    instrument_id: inst.id().to_string(),
                    side: side.to_string(),
                    qty: size.to_string(),
                    minutes: args.minutes,
                    randomize: args.randomize,
                    reduce_only: args.reduce_only,
                }))
        };
        audit("submit", None);
        let id = match adapter.submit_twap(inst, request, guard).await {
            Ok(id) => id,
            Err(err) => {
                if matches!(err, VenueError::OutcomeUnknown { .. }) {
                    self.execution
                        .twaps
                        .borrow_mut()
                        .pending
                        .as_mut()
                        .expect("serialized TWAP")
                        .unknown_ms = Some(get_atomic_clock_realtime().get_time_ms());
                    audit("unknown", None);
                    self.request_twap_sync();
                } else {
                    self.execution.twaps.borrow_mut().pending = None;
                    self.execution.risk_gate.release(&cid);
                    audit("rejected", None);
                }
                return Err(venue_err_to_cmd(err));
            }
        };
        let canceled_during_submission = {
            let mut book = self.execution.twaps.borrow_mut();
            let pending = book.pending.take().expect("serialized TWAP");
            if book.live.contains_key(&id)
                || book.terminal.contains(&id)
                || pending.before.contains(&id)
            {
                book.pending = Some(pending);
                audit("conflicting_ack", Some(id));
                self.request_twap_sync();
                return Err(CommandError::new(
                    "twap_unconfirmed",
                    "Venue returned an already known TWAP ID",
                ));
            }
            book.live.insert(id, pending.hold);
            pending.cancel_on_ack
        };
        audit("accepted", Some(id));
        // The emergency sweep may predate the first visible history row, or
        // may even have finished by the time this acknowledgement arrives.
        if canceled_during_submission {
            let result = adapter.cancel_twap(inst, id).await;
            self.request_twap_sync();
            let outcome = if result.is_ok() {
                "cancel acknowledged"
            } else {
                "cancel unconfirmed"
            };
            audit(outcome, Some(id));
            return Err(CommandError::new(
                "twap_interrupted",
                format!(
                    "TWAP {id} was accepted during an emergency stop ({outcome}). Check query twap {id} and positions."
                ),
            ));
        }
        Ok(ExchangeResult::TwapPlaced(TwapPlaced {
            twap_id: id,
            instrument: inst.id(),
            side,
            size,
            minutes: args.minutes,
            randomize: args.randomize,
            reduce_only: args.reduce_only,
        }))
    }

    async fn cancel_twap(
        &self,
        inst: &InstrumentAny,
        id: u64,
    ) -> Result<ExchangeResult, CommandError> {
        if id == 0 {
            return Err(invalid("TWAP ID must be positive"));
        }
        let local = self
            .execution
            .twaps
            .borrow()
            .live
            .get(&id)
            .map(|hold| hold.order.instrument_id);
        let matches_market = if let Some(instrument) = local {
            instrument == inst.id()
        } else {
            let history = self.twap_history().await?;
            self.request_sync_if_changed(&history);
            let row = history.iter().find(|r| r.twap_id == id).ok_or_else(|| {
                CommandError::new("twap_not_found", "TWAP ID not found on this account")
            })?;
            if !row.is_active() {
                return Err(CommandError::new(
                    "twap_terminal",
                    "The TWAP has already ended",
                ));
            }
            row.coin == inst.raw_symbol().as_str()
        };
        if !matches_market {
            return Err(CommandError::new(
                "instrument_mismatch",
                "TWAP belongs to another instrument",
            ));
        }
        self.execution.risk_gate.admit_cancel(1)?;
        self.venue
            .require_adapter(self.primary_venue)?
            .cancel_twap(inst, id)
            .await
            .map_err(venue_err_to_cmd)?;
        self.execution
            .audit_log
            .record(AuditRecord::now(AuditEvent::NativeTwapCancel {
                instrument_id: inst.id().to_string(),
                twap_id: id,
            }));
        // ACK alone says nothing about fills racing the cancellation.
        self.request_twap_sync();
        Ok(ExchangeResult::TwapCancel(TwapCancel {
            twap_id: id,
            instrument: inst.id(),
        }))
    }

    pub(crate) fn tracked_twap_ids(&self, scope: Option<InstrumentId>) -> Vec<u64> {
        self.execution
            .twaps
            .borrow()
            .live
            .iter()
            .filter_map(|(id, hold)| {
                scope
                    .is_none_or(|s| s == hold.order.instrument_id)
                    .then_some(*id)
            })
            .collect()
    }

    fn request_twap_sync(&self) {
        if let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        {
            self.execution.risk_gate.set_reconcile_blocking(true);
            handle.gates.account_activity.notify_one();
        }
    }

    // Record before any lookup, scope filter or early return. This cannot
    // bind, release, submit, cancel or change the opening gate.
    pub(crate) fn record_twap_evidence(&self, history: &[VenueTwap]) {
        self.execution.twaps.borrow_mut().observe(history);
    }

    fn request_sync_if_changed(&self, history: &[VenueTwap]) {
        if self.execution.twaps.borrow().changed(history) {
            self.request_twap_sync();
        }
    }

    pub(super) async fn monitor_twaps(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(6)).await;
            if (self.execution.twaps.borrow().live.is_empty() && !self.twap_in_flight())
                || self.execution.risk_gate.reconcile_blocking()
                || self.is_nuke_in_progress()
            {
                continue;
            }
            // Keep reservations on read failures. Monitoring never resubmits an action.
            if let Ok(history) = self.twap_history().await {
                self.request_sync_if_changed(&history);
            }
        }
    }

    pub(super) async fn twap_snapshot(&self) -> Result<TwapSnapshot, CommandError> {
        self.prepare_twap_snapshot(self.twap_history().await?).await
    }

    async fn prepare_twap_snapshot(
        &self,
        history: Vec<VenueTwap>,
    ) -> Result<TwapSnapshot, CommandError> {
        let (binding, observation) = {
            let book = self.execution.twaps.borrow();
            (book.recovery_binding(&history), book.observation)
        };
        let mut restored = HashMap::new();
        for row in &history {
            {
                let book = self.execution.twaps.borrow();
                if !same_plan(&book.progress[&row.twap_id].highest, row) {
                    return Err(invalid(format!(
                        "Conflicting TWAP identity {}",
                        row.twap_id
                    )));
                }
                if let Some(hold) = book.live.get(&row.twap_id) {
                    if !hold.matches(row) {
                        return Err(invalid(format!(
                            "Conflicting or stale TWAP history for {}",
                            row.twap_id
                        )));
                    }
                    continue;
                }
                if book.terminal.contains(&row.twap_id)
                    || !row.is_active()
                    || binding.is_some_and(|(_, id)| id == row.twap_id)
                {
                    continue;
                }
            }
            let inst = self.resolve_instrument(&row.coin)?;
            if inst.raw_symbol().as_str() != row.coin {
                return Err(invalid("Unresolved native TWAP market"));
            }
            let quote = self.query_venue_quote(&inst).await?;
            let book = self.order_book_freshness(inst.id(), Some(quote));
            check_quote(
                quote,
                inst.id(),
                book.now_ns,
                self.execution
                    .risk_gate
                    .price_freshness_budget()
                    .unwrap_or(Duration::from_secs(10)),
            )?;
            let request = VenueTwapRequest {
                side: row.side,
                quantity: row.quantity,
                minutes: row.minutes,
                randomize: row.randomize,
                reduce_only: row.reduce_only,
            };
            restored.insert(row.twap_id, proposed(quote, request)?);
        }
        Ok(TwapSnapshot {
            history,
            restored,
            binding,
            observation,
            settled: HashMap::new(),
        })
    }

    pub(super) fn twap_snapshot_current(&self, snapshot: &TwapSnapshot) -> bool {
        let book = self.execution.twaps.borrow();
        !self.is_nuke_in_progress() && book.readers == 0 && book.observation == snapshot.observation
    }

    // Use the cumulative fill on each real order, including closed orders
    // and partials. Nautilus synthetic position repairs are not ordinary trades.
    fn ordinary_fills(&self, id: InstrumentId) -> Result<HashMap<ClientOrderId, Decimal>, String> {
        let cache = self.node.cache.borrow();
        let mut fills = HashMap::new();
        for o in cache.orders_refs(None, Some(&id), None, Some(&self.account_id), None) {
            if o.filled_qty().is_zero() || position_repair(&o)?.is_some() {
                continue;
            }
            let qty = o.filled_qty().as_decimal();
            fills.insert(
                o.client_order_id(),
                if o.order_side() == OrderSide::Buy {
                    qty
                } else {
                    -qty
                },
            );
        }
        Ok(fills)
    }

    // Nautilus books a net position repair under the manual desk, even for
    // a single strategy position. It is a debit against the proven owner,
    // never a second executable leg. Reject actual opposing orders or any
    // unknown event, reused PID, multiple owners or mismatched delta.
    pub(super) fn verified_twap_offset(&self, id: InstrumentId) -> Option<(PositionId, Decimal)> {
        let cache = self.node.cache.borrow();
        let inst = cache.instrument(&id)?;
        let book = self.execution.twaps.borrow();
        let proof = book.position_basis.get(inst.raw_symbol().as_str())?.owner?;
        if proof.adjustment.is_zero() {
            return None;
        }
        let positions =
            cache.positions_open_refs(None, Some(&id), None, Some(&self.account_id), None);
        if positions.len() != 2 {
            return None;
        }
        let owner = positions.iter().find(|p| p.id == proof.pid)?;
        let repair = positions.iter().find(|p| p.id != proof.pid)?;
        if owner.opening_order_id != proof.opening
            || !velo_engine_core::risk_guard::verified_position_owner(&cache, owner)
            || owner.signed_decimal_qty().is_sign_positive() == proof.adjustment.is_sign_positive()
            || owner.quantity.as_decimal() < proof.adjustment.abs()
            || proof.repair_id(&cache, repair)? != proof.last_repair?
        {
            return None;
        }
        Some((repair.id, proof.adjustment.abs()))
    }

    // A fresh HTTP response can still report the same old position as Cache.
    // Sum only the unseen signed deltas, once per parent. A partial move never
    // advances the basis and a replay of an already covered fill costs nothing.
    pub(super) fn verify_twap_positions(
        &self,
        snapshot: &mut TwapSnapshot,
        mass: &ExecutionMassStatus,
    ) -> Result<(), String> {
        let book = self.execution.twaps.borrow();
        let mut changes = HashMap::<&str, (Decimal, bool)>::new();
        for p in book.progress.values() {
            let row = &p.highest;
            let unseen = p.delta();
            if unseen.is_zero() && book.position_basis.contains_key(&row.coin) {
                continue;
            }
            let (delta, terminal) = changes.entry(&row.coin).or_default();
            *delta += unseen;
            *terminal |= !row.is_active() && !unseen.is_zero();
        }
        if changes.is_empty() {
            return Ok(());
        }
        let cache = self.node.cache.borrow();
        let mut positions = HashMap::<String, Decimal>::new();
        for (id, rows) in mass.position_reports() {
            let inst = cache
                .instrument(&id)
                .ok_or_else(|| format!("Missing instrument {id}"))?;
            *positions.entry(inst.raw_symbol().to_string()).or_default() +=
                rows.iter().map(|r| r.signed_decimal_qty).sum::<Decimal>();
        }
        for (coin, (delta, terminal)) in changes {
            let actual = positions.get(coin).copied().unwrap_or_default();
            let instrument = self.resolve_instrument(coin).map_err(|e| e.message)?.id();
            let ordinary = self.ordinary_fills(instrument)?;
            let Some(prior) = book.position_basis.get(coin) else {
                // Existing venue plans at startup are already in the initial
                // account image. Never bootstrap from a known-lagging history.
                if book.progress.values().any(|p| {
                    p.highest.coin == coin
                        && !p.delta().is_zero()
                        && !snapshot.history.iter().any(|r| {
                            r.twap_id == p.highest.twap_id
                                && r.executed_quantity >= p.highest.executed_quantity
                        })
                }) {
                    return Err(format!("Waiting for initial TWAP history for {coin}"));
                }
                snapshot.settled.insert(
                    coin.to_owned(),
                    PositionBasis {
                        net: actual,
                        ordinary,
                        owner: None,
                    },
                );
                continue;
            };
            let expected = prior.net + prior.ordinary_delta(&ordinary)? + delta;
            if actual == expected {
                let mut owner = prior.owner;
                for (&id, progress) in &book.progress {
                    if progress.highest.coin != coin || progress.delta().is_zero() {
                        continue;
                    }
                    if !book
                        .live
                        .get(&id)
                        .is_some_and(|h| h.local && h.order.reduce_only)
                    {
                        owner = None;
                        break;
                    }
                    if let Some(p) = owner.as_mut() {
                        p.adjustment += progress.delta();
                    }
                }
                if let Some(proof) = owner.as_mut() {
                    // Pin the actual repair in this image. A later unrelated
                    // adjustment of the same size cannot inherit this proof.
                    proof.last_repair = cache
                        .positions_open_refs(
                            None,
                            Some(&instrument),
                            None,
                            Some(&self.account_id),
                            None,
                        )
                        .iter()
                        .find_map(|p| proof.repair_id(&cache, p));
                }
                snapshot.settled.insert(
                    coin.to_owned(),
                    PositionBasis {
                        net: actual,
                        ordinary,
                        owner,
                    },
                );
            } else if terminal {
                return Err(format!(
                    "TWAP fills not reflected in {coin} position: expected {expected}, observed {actual}"
                ));
            }
            // Active plans retain their entire admission reservation.
        }
        Ok(())
    }

    // Called under reconcile_lock only after the causal account snapshot was
    // verified. Missing rows in bounded history cannot release any reservation.
    pub(super) fn apply_twap_snapshot(&self, mut snapshot: TwapSnapshot) {
        let mut book = self.execution.twaps.borrow_mut();
        if let Some((cid, id)) = snapshot.binding
            && book.recovery_binding(&snapshot.history) == Some((cid, id))
            && let Some(pending) = book.pending.take()
        {
            let hold = pending.hold;
            self.execution
                .audit_log
                .record(AuditRecord::now(AuditEvent::NativeTwap {
                    action: "recovered".into(),
                    attempt_id: Some(cid.to_string()),
                    twap_id: Some(id),
                    instrument_id: hold.order.instrument_id.to_string(),
                    side: if hold.order.side == OrderSide::Buy {
                        Side::Buy
                    } else {
                        Side::Sell
                    }
                    .to_string(),
                    qty: hold.order.quantity.to_string(),
                    minutes: hold.minutes,
                    randomize: hold.randomize,
                    reduce_only: hold.order.reduce_only,
                }));
            book.live.insert(id, hold);
        }
        for p in book.progress.values_mut() {
            if snapshot.settled.contains_key(&p.highest.coin) {
                p.covered = p.highest.executed_quantity;
            }
        }
        book.position_basis.extend(snapshot.settled);
        for row in snapshot.history {
            let id = row.twap_id;
            if book.terminal.contains(&id) {
                continue;
            }
            if !row.is_active() {
                if let Some(hold) = book.live.remove(&id) {
                    self.execution
                        .risk_gate
                        .release(&hold.order.client_order_id);
                }
                book.terminal.insert(id);
                continue;
            }
            if let Some(hold) = book.live.get_mut(&id) {
                hold.last = Some(row);
            } else if let Some(order) = snapshot.restored.remove(&id) {
                book.live.insert(
                    id,
                    TwapHold {
                        order,
                        coin: row.coin.clone(),
                        minutes: row.minutes,
                        randomize: row.randomize,
                        last: Some(row),
                        local: false,
                    },
                );
            }
        }
        // Re-key by the original attempt, including after a cold projection
        // rebuild. Re-inserting an existing CID replaces its entry atomically.
        for hold in book
            .live
            .values()
            .chain(book.pending.iter().map(|p| &p.hold))
        {
            self.execution
                .risk_gate
                .restore_native_reservation(&hold.order);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::types::{Price, Quantity};
    use velo_engine_core::risk_guard::VeloRiskGuard;
    use velo_venues::HyperliquidAdapter;

    fn quote(id: InstrumentId) -> QuoteTick {
        QuoteTick::new(
            id,
            Price::from("49950"),
            Price::from("50000"),
            Quantity::from("1"),
            Quantity::from("1"),
            1.into(),
            1.into(),
        )
    }

    #[test]
    fn twap_validates_size_grid_notional_and_quote_deadline() {
        let instrument =
            velo_venues_core::default_decoder_for_venue(HyperliquidAdapter::venue_id())
                .unwrap()
                .instrument()
                .clone();
        let q = quote(instrument.id());
        let budget = Duration::from_nanos(100);
        assert_eq!(
            check_quote(q, instrument.id(), 51, budget).unwrap(),
            Duration::from_nanos(50)
        );
        assert_eq!(
            check_quote(q, instrument.id(), 101, budget)
                .unwrap_err()
                .code,
            "quote_stale"
        );
        assert!(check_quote(q, instrument.id(), 0, budget).is_err());
        let size = |amount| plan_size(&instrument, amount, q, OrderSide::Buy);
        assert_eq!(
            size(Amount::QuoteUsd(Decimal::from(100))).unwrap(),
            Decimal::new(2, 3)
        );
        assert!(size(Amount::QuoteUsd(Decimal::from(99))).is_err());
        assert!(size(Amount::Base(Decimal::new(2000001, 9))).is_err());
        assert!(size(Amount::Percent(Decimal::from(100))).is_err());
    }

    #[test]
    fn twap_reduce_only_must_close_in_the_right_direction_and_size() {
        let pos = Some((OrderSide::Buy, Decimal::ONE));
        assert!(check_position(OrderSide::Buy, Decimal::ONE, pos).is_err());
        assert!(check_position(OrderSide::Sell, Decimal::TWO, pos).is_err());
        assert!(check_position(OrderSide::Sell, Decimal::ONE, None).is_err());
        check_position(OrderSide::Sell, Decimal::ONE, pos).unwrap();
    }

    #[test]
    fn twap_reserves_the_entire_schedule_once_even_when_restored() {
        let q = quote(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"));
        let request = VenueTwapRequest {
            side: OrderSide::Buy,
            quantity: Decimal::new(2, 3),
            minutes: 5,
            reduce_only: false,
            randomize: false,
        };
        let guard = VeloRiskGuard::in_memory_with_config(velo_storage::PersistedRiskConfig {
            max_market_exposure: Some(Decimal::from(125)),
            ..Default::default()
        })
        .unwrap();
        let order = proposed(q, request).unwrap();
        guard.admit(std::slice::from_ref(&order)).unwrap();
        assert_eq!(guard.status().total_open_notional, Decimal::from(103));
        guard.restore_native_reservation(&order);
        assert_eq!(guard.status().open_orders_count, 1);
        assert_eq!(guard.status().total_open_notional, Decimal::from(103));
        assert_eq!(
            guard
                .admit(&[proposed(q, request).unwrap()])
                .unwrap_err()
                .code,
            "risk_market_limit"
        );
        guard.release(&order.client_order_id);
        assert_eq!(guard.status().total_open_notional, Decimal::ZERO);
        guard.admit(&[proposed(q, request).unwrap()]).unwrap();
    }

    fn pending(id: InstrumentId) -> PendingTwap {
        let request = VenueTwapRequest {
            side: OrderSide::Buy,
            quantity: Decimal::new(2, 3),
            minutes: 5,
            randomize: false,
            reduce_only: false,
        };
        PendingTwap {
            hold: TwapHold {
                order: proposed(quote(id), request).unwrap(),
                coin: "BTC".into(),
                minutes: request.minutes,
                randomize: request.randomize,
                last: None,
                local: true,
            },
            before: HashSet::from([7]),
            submitted_ms: 1000,
            candidates: HashSet::new(),
            unknown_ms: None,
            cancel_on_ack: false,
        }
    }

    fn active(id: u64) -> VenueTwap {
        VenueTwap {
            twap_id: id,
            coin: "BTC".into(),
            side: OrderSide::Buy,
            quantity: Decimal::new(2, 3),
            executed_quantity: Decimal::ZERO,
            executed_notional: Decimal::ZERO,
            reduce_only: false,
            minutes: 5,
            randomize: false,
            started_at_ms: 1050,
            updated_at_ms: 1000,
            status: "activated".into(),
        }
    }

    fn paper() -> crate::live_host::LiveNodeHost {
        crate::live_host::LiveNodeHost::build_paper(
            nautilus_model::identifiers::TraderId::from("TRADER-TWAP"),
            HyperliquidAdapter::venue_id(),
            nautilus_model::types::Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap()
    }

    async fn stage_history(
        ctx: &LiveNodeContext,
        rows: Vec<VenueTwap>,
    ) -> Result<TwapSnapshot, CommandError> {
        ctx.record_twap_evidence(&rows);
        ctx.prepare_twap_snapshot(rows).await
    }

    #[test]
    fn unknown_ack_reuses_original_reservation_until_verified_terminal_snapshot() {
        let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(tokio::task::LocalSet::new().run_until(async {
            let host = paper();
            let ctx = &host.ctx;
            let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let gate = ctx.risk_gate();
            let verify = |n: u32| {
                let status = gate.status();
                assert_eq!(status.total_open_notional, Decimal::from(103 * n));
                assert_eq!(status.open_orders_count as u32, n);
            };
            for (n, status) in [(8, "terminated"), (9, "finished")] {
                let mut attempt = pending(id);
                let cid = attempt.hold.order.client_order_id;
                gate.admit(std::slice::from_ref(&attempt.hold.order))
                    .unwrap();
                attempt.unknown_ms = Some(1100);
                ctx.execution.twaps.borrow_mut().pending = Some(attempt);
                verify(1);
                let row = active(n);
                let staged = stage_history(ctx, vec![row.clone()]).await.unwrap();
                assert!(
                    ctx.twap_in_flight(),
                    "discarding a failed account sync must not consume the attempt"
                );
                drop(staged);
                for _ in 0..3 {
                    let staged = stage_history(ctx, vec![row.clone()]).await.unwrap();
                    gate.sync_account_from_cache(
                        &ctx.node.cache.borrow(),
                        &ctx.primary_venue,
                        &ctx.account_id,
                    )
                    .unwrap();
                    ctx.apply_twap_snapshot(staged);
                    assert!(!ctx.twap_in_flight());
                    assert_eq!(
                        ctx.execution.twaps.borrow().live[&n].order.client_order_id,
                        cid
                    );
                    assert_eq!(ctx.tracked_twap_ids(None), [n]);
                    verify(1);
                }
                ctx.apply_twap_snapshot(stage_history(ctx, vec![]).await.unwrap());
                verify(1);
                let end = VenueTwap {
                    status: status.into(),
                    updated_at_ms: 2000,
                    ..row.clone()
                };
                for conflict in [
                    VenueTwap {
                        started_at_ms: 1049,
                        ..end.clone()
                    },
                    VenueTwap {
                        randomize: true,
                        ..end.clone()
                    },
                    VenueTwap {
                        minutes: 10,
                        ..end.clone()
                    },
                ] {
                    assert!(stage_history(ctx, vec![conflict]).await.is_err());
                    verify(1);
                }
                let terminal = stage_history(ctx, vec![end.clone()]).await.unwrap();
                assert!(terminal.needs_fresh_positions(2999));
                verify(1);
                ctx.apply_twap_snapshot(terminal);
                verify(0);
                for replay in [end, row] {
                    ctx.apply_twap_snapshot(stage_history(ctx, vec![replay]).await.unwrap());
                    verify(0);
                    assert!(ctx.tracked_twap_ids(None).is_empty());
                }
            }
        }));
    }

    #[test]
    fn recovery_does_not_merge_distinct_or_ambiguous_requests() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut book = TwapBook {
            pending: Some(pending(id)),
            ..Default::default()
        };
        let row = active(8);
        assert!(book.recovery_binding(std::slice::from_ref(&row)).is_none());
        book.pending.as_mut().unwrap().unknown_ms = Some(1100);
        for other in [
            active(7),
            VenueTwap {
                started_at_ms: 999,
                ..row.clone()
            },
            VenueTwap {
                started_at_ms: 1101,
                ..row.clone()
            },
            VenueTwap {
                quantity: Decimal::ONE,
                ..row.clone()
            },
            VenueTwap {
                coin: "ETH".into(),
                ..row.clone()
            },
            VenueTwap {
                side: OrderSide::Sell,
                ..row.clone()
            },
            VenueTwap {
                minutes: 10,
                ..row.clone()
            },
            VenueTwap {
                randomize: true,
                ..row.clone()
            },
            VenueTwap {
                reduce_only: true,
                ..row.clone()
            },
        ] {
            assert!(book.recovery_binding(&[other]).is_none());
        }
        assert_eq!(
            book.recovery_binding(&[row.clone(), active(7)]).unwrap().1,
            8
        );
        book.observe(&[row.clone(), active(9)]);
        assert!(book.recovery_binding(&[row, active(9)]).is_none());
        // Even a failed account read cannot erase prior ambiguity. Only C
        // remains in the bounded window and neither A nor B was committed.
        book.observe(&[active(10)]);
        assert!(book.recovery_binding(&[active(10)]).is_none());
    }

    fn assert_twap_mark_halt(daily: bool) {
        use nautilus_common::msgbus;
        use nautilus_model::{data::MarkPriceUpdate, enums::TradingState};
        use velo_engine_core::risk_guard::RiskLimitUpdate;
        let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(tokio::task::LocalSet::new().run_until(async {
            let host = paper();
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
                let gate = ctx.risk_gate();
                // Running can precede the host watcher installing its bus
                // subscriptions. Wait for that installation, not a fixed delay.
                tokio::time::timeout(Duration::from_secs(3), async {
                    while !gate.has_global_event_sync() {
                        tokio::task::yield_now().await;
                    }
                })
                .await?;
                gate.configure(
                    RiskLimitUpdate {
                        max_daily_loss: daily.then_some(Decimal::from(100)),
                        max_drawdown_pct: (!daily).then_some(Decimal::ONE),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
                let t2 = get_atomic_clock_realtime().get_time_ns().as_u64();
                let t0 = t2 - 2;
                gate.sync_from_snapshot(&[(id, Decimal::ONE, 50000.into())], &[]);
                gate.on_equity_at(100000.into(), t0 / 1_000_000);
                let mark = |value: &str, t: u64| {
                    msgbus::publish_mark_price(
                        msgbus::switchboard::get_mark_price_topic(id),
                        &MarkPriceUpdate::new(id, Price::from(value), t.into(), t.into()),
                    )
                };
                mark("50000", t0);
                let mut q = quote(id);
                q.ts_event = t2.into();
                q.ts_init = t2.into();
                let request = VenueTwapRequest {
                    side: OrderSide::Buy,
                    quantity: Decimal::new(2, 3),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                };
                ctx.admit_twap(q, request, &ctx.order_book_freshness(id, Some(q)))
                    .unwrap();
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                assert_eq!(
                    ctx.node.risk_engine.borrow().trading_state(),
                    TradingState::Active
                );
                mark("48000", t2 - 1);
                let risk = gate.status();
                assert_eq!(risk.current_equity, Some(98000.into()));
                assert!(risk.paused);
                assert!(risk.halt_reason.unwrap().contains(if daily {
                    "max_daily_loss"
                } else {
                    "max_drawdown_pct"
                }));
                assert_eq!(
                    ctx.node.risk_engine.borrow().trading_state(),
                    TradingState::Reducing
                );
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn native_twap_admission_does_not_hide_daily_loss() {
        assert_twap_mark_halt(true);
    }

    #[test]
    fn native_twap_admission_does_not_hide_drawdown() {
        assert_twap_mark_halt(false);
    }

    #[test]
    fn twap_emergency_stop_marks_only_the_matching_inflight_submission() {
        let mut book = TwapBook::default();
        assert!(!book.mark_for_cancel(None));
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        book.pending = Some(pending(btc));
        assert_eq!(book.unconfirmed_count(), 1);
        assert!(!book.mark_for_cancel(Some(InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"))));
        assert!(!book.pending.as_ref().unwrap().cancel_on_ack);
        assert!(book.mark_for_cancel(Some(btc)));
        assert!(book.pending.take().unwrap().cancel_on_ack);
        assert_eq!(book.unconfirmed_count(), 0);
    }
}
