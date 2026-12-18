//! Native plans execute on Hyperliquid, independently of the daemon and ordinary order cache.

use std::{collections::HashMap, time::Duration};

use nautilus_core::UUID4;
use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    identifiers::{ClientOrderId, InstrumentId},
    instruments::{Instrument, InstrumentAny},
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
    // These are local reservation keys, never sent as exchange client IDs.
    pending: Option<PendingTwap>,
    live: HashMap<u64, (ClientOrderId, InstrumentId)>,
}

struct PendingTwap {
    instrument: InstrumentId,
    cancel_on_ack: bool,
}

impl TwapBook {
    pub(super) fn unconfirmed_count(&self) -> u32 {
        self.pending.is_some().into()
    }

    fn mark_for_cancel(&mut self, scope: Option<InstrumentId>) -> bool {
        if let Some(pending) = &mut self.pending
            && scope.is_none_or(|id| id == pending.instrument)
        {
            pending.cancel_on_ack = true;
            return true;
        }
        false
    }

    fn changed(&self, history: &[VenueTwap]) -> bool {
        history
            .iter()
            .any(|row| self.live.contains_key(&row.twap_id) != row.is_active())
    }
}

pub(super) struct TwapSnapshot {
    history: Vec<VenueTwap>,
    restored: Vec<(u64, ProposedRiskOrder)>,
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

    async fn twap_history(&self) -> Result<Vec<VenueTwap>, CommandError> {
        self.require_live_twap()?;
        venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_twap_history(),
            "exchange_query_timeout",
            "TWAP history timed out",
        )
        .await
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
        let history = venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_twap_progress(),
            "exchange_query_timeout",
            "TWAP progress query timed out",
        )
        .await?;
        self.observe_twap_history(&history);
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
        if self.twap_in_flight() {
            return Err(CommandError::new(
                "twap_unconfirmed",
                "Unconfirmed TWAP submission. Check query twap and positions, then restart the daemon to reconcile. Do not resubmit automatically.",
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
        let risk = proposed(quote, request)?;
        let cid = risk.client_order_id;
        let check = OpeningPriceCheck {
            instrument_id: inst.id(),
            side: risk.side,
            quantity: size,
            reduce_only: args.reduce_only,
            worst_exec_price: risk.price.as_decimal()
                * Decimal::new(if side == Side::Buy { 103 } else { 97 }, 2),
        };
        let guard = handle
            .gates
            .acquire_order_guard(!args.reduce_only)
            .and_then(|guard| guard.with_pre_send_deadline(deadline, OrderDenial::QuoteStale))
            .map_err(|e| venue_err_to_cmd(e.into()))?;
        self.execution
            .risk_gate
            .admit_with_price_guard(&[risk], &[check], Some(&book), 1)?;
        self.execution.twaps.borrow_mut().pending = Some(PendingTwap {
            instrument: inst.id(),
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
                    audit("unknown", None);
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
            book.live.insert(id, (cid, inst.id()));
            book.pending.take().is_some_and(|p| p.cancel_on_ack)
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
        let local = self.execution.twaps.borrow().live.get(&id).copied();
        let matches_market = if let Some((_, instrument)) = local {
            instrument == inst.id()
        } else {
            let history = self.twap_history().await?;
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
            .filter_map(|(id, (_, instrument))| {
                scope.is_none_or(|s| s == *instrument).then_some(*id)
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

    fn observe_twap_history(&self, history: &[VenueTwap]) {
        if self.execution.twaps.borrow().changed(history) {
            self.request_twap_sync();
        }
    }

    pub(super) async fn monitor_twaps(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(6)).await;
            if self.execution.twaps.borrow().live.is_empty()
                || self.execution.risk_gate.reconcile_blocking()
                || self.is_nuke_in_progress()
            {
                continue;
            }
            // Keep reservations on read failures. Monitoring never resubmits an action.
            if let Ok(history) = self.twap_history().await {
                self.observe_twap_history(&history);
            }
        }
    }

    pub(super) async fn twap_snapshot(&self) -> Result<TwapSnapshot, CommandError> {
        let history = self.twap_history().await?;
        let mut restored = Vec::new();
        for row in history.iter().filter(|t| t.is_active()) {
            if self
                .execution
                .twaps
                .borrow()
                .live
                .contains_key(&row.twap_id)
            {
                continue;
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
            restored.push((row.twap_id, proposed(quote, request)?));
        }
        Ok(TwapSnapshot { history, restored })
    }

    pub(super) fn apply_twap_snapshot(&self, snapshot: TwapSnapshot) {
        let mut book = self.execution.twaps.borrow_mut();
        for (id, order) in snapshot.restored {
            self.execution.risk_gate.restore_native_reservation(&order);
            book.live
                .insert(id, (order.client_order_id, order.instrument_id));
        }
        // Absence from a bounded history is never proof of cancellation.
        for row in snapshot.history.into_iter().filter(|t| !t.is_active()) {
            if let Some((cid, _)) = book.live.remove(&row.twap_id) {
                self.execution.risk_gate.release(&cid);
            }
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

    #[test]
    fn twap_emergency_stop_marks_only_the_matching_inflight_submission() {
        let mut book = TwapBook::default();
        assert!(!book.mark_for_cancel(None));
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        book.pending = Some(PendingTwap {
            instrument: btc,
            cancel_on_ack: false,
        });
        assert_eq!(book.unconfirmed_count(), 1);
        assert!(!book.mark_for_cancel(Some(InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"))));
        assert!(!book.pending.as_ref().unwrap().cancel_on_ack);
        assert!(book.mark_for_cancel(Some(btc)));
        assert!(book.pending.take().unwrap().cancel_on_ack);
        assert_eq!(book.unconfirmed_count(), 0);
    }
}
