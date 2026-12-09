use std::collections::{HashMap, VecDeque};

use engine_dylib::hyperliquid::HYPERLIQUID_POST_ONLY_WOULD_MATCH;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::{OrderStatus, OrderType, TimeInForce},
    events::{
        OrderAccepted, OrderCanceled, OrderFilled, OrderRejected, OrderTriggered, PositionChanged,
        PositionClosed, PositionOpened,
    },
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, PositionId, StrategyId, TraderId, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    position::Position,
    reports::{FillReport, OrderStatusReport},
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use velo_command::strategy::StrategyExecutionEvent as Event;

use crate::journal::{Journal, JournalError, StrategyOrderOwner};

const CALLBACK_CAPACITY: usize = 256;
const MAX_UNLINKED_FILLS: usize = 1024;

#[derive(Default)]
pub(crate) struct StrategyExecution {
    runs: HashMap<(StrategyId, InstrumentId), Run>,
    unlinked_fills: VecDeque<(FillReport, bool)>,
}

struct Run {
    events: mpsc::Sender<Event>,
    orders: HashMap<ClientOrderId, Order>,
    position: Option<Position>,
}

#[derive(Default)]
struct Order {
    accepted: bool,
    triggered: bool,
    terminal: bool,
    filled_qty: Decimal,
    pending_terminal: Option<OrderStatusReport>,
}

impl StrategyExecution {
    pub(crate) fn subscribe(
        &mut self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
    ) -> mpsc::Receiver<Event> {
        self.runs.retain(|_, run| !run.events.is_closed());
        let (events, receiver) = mpsc::channel(CALLBACK_CAPACITY);
        self.runs.insert(
            (strategy_id, instrument_id),
            Run {
                events,
                orders: HashMap::new(),
                position: None,
            },
        );
        receiver
    }

    pub(crate) fn project_order(&mut self, owner: &StrategyOrderOwner, report: &OrderStatusReport) {
        let key = (owner.strategy_id, report.instrument_id);
        if let Some(run) = self.runs.get_mut(&key) {
            let mut events = Vec::new();
            run.order_report(owner, report, &mut events);
            self.publish(key, events);
        }
    }

    pub(crate) fn project_fill(
        &mut self,
        owner: &StrategyOrderOwner,
        instrument: &InstrumentAny,
        report: &FillReport,
    ) {
        let key = (owner.strategy_id, report.instrument_id);
        if let Some(run) = self.runs.get_mut(&key) {
            let mut events = Vec::new();
            run.fill_at(
                owner,
                instrument,
                report,
                false,
                report.ts_init,
                &mut events,
            );
            self.publish(key, events);
        }
    }

    pub(super) async fn order(
        &mut self,
        journal: &Journal,
        instrument: &InstrumentAny,
        mut report: OrderStatusReport,
        ack: bool,
    ) -> Result<(), JournalError> {
        // Some IOC reports mark the order filled even though the remainder was canceled.
        if report.order_status == OrderStatus::Filled
            && report.filled_qty < report.quantity
            && report.time_in_force == TimeInForce::Ioc
        {
            report.order_status = OrderStatus::Canceled;
        }

        let advanced = if ack {
            journal.record_ack(&report).await?
        } else {
            journal.record_order_update(&report).await?
        };
        if self.runs.is_empty() {
            return Ok(());
        }
        let Some(owner) = journal
            .strategy_order_owner(
                report.instrument_id,
                report.client_order_id,
                Some(report.venue_order_id),
            )
            .await?
        else {
            return Ok(());
        };
        let key = (owner.strategy_id, report.instrument_id);
        let Some(run) = self.runs.get_mut(&key) else {
            return Ok(());
        };
        let mut events = Vec::new();
        let status = report.order_status;
        if advanced && matches!(status, OrderStatus::Accepted | OrderStatus::Triggered) {
            run.order_report(&owner, &report, &mut events);
        }
        self.flush_fills(key, &owner, instrument, report.venue_order_id, &mut events);
        let run = self.runs.get_mut(&key).expect("Registered strategy run");
        if advanced && matches!(status, OrderStatus::Canceled | OrderStatus::Rejected) {
            run.order_report(&owner, &report, &mut events);
        }
        self.publish(key, events);
        Ok(())
    }

    pub(super) async fn fill(
        &mut self,
        journal: &Journal,
        instrument: &InstrumentAny,
        report: FillReport,
        reconciliation: bool,
    ) -> Result<(), JournalError> {
        let inserted = journal.record_fill(&report).await?;
        if self.runs.is_empty() {
            return Ok(());
        }
        if !inserted
            && !self.unlinked_fills.iter().any(|(fill, _)| {
                fill.instrument_id == report.instrument_id
                    && fill.venue_order_id == report.venue_order_id
            })
        {
            return Ok(());
        }
        let owner = journal
            .strategy_order_owner(
                report.instrument_id,
                report.client_order_id,
                Some(report.venue_order_id),
            )
            .await?;
        let Some(owner) = owner else {
            if inserted
                && report.client_order_id.is_none()
                && self
                    .runs
                    .iter()
                    .any(|((_, id), run)| *id == report.instrument_id && !run.events.is_closed())
            {
                // A private fill may arrive before the order stream or receipt links its oid.
                if self.unlinked_fills.len() == MAX_UNLINKED_FILLS {
                    self.unlinked_fills.pop_front();
                }
                self.unlinked_fills.push_back((report, reconciliation));
            }
            return Ok(());
        };

        let key = (owner.strategy_id, report.instrument_id);
        if self.runs.contains_key(&key) {
            let mut events = Vec::new();
            self.flush_fills(key, &owner, instrument, report.venue_order_id, &mut events);
            if inserted {
                let run = self.runs.get_mut(&key).expect("Registered strategy run");
                run.fill(&owner, instrument, &report, reconciliation, &mut events);
            }
            self.publish(key, events);
        }
        Ok(())
    }

    pub(super) async fn recovered_order(
        &mut self,
        journal: &Journal,
        instrument: &InstrumentAny,
        venue_order_id: VenueOrderId,
    ) -> Result<(), JournalError> {
        let instrument_id = instrument.id();
        if !self.unlinked_fills.iter().any(|(fill, _)| {
            fill.venue_order_id == venue_order_id && fill.instrument_id == instrument_id
        }) {
            return Ok(());
        }
        let Some(owner) = journal
            .strategy_order_owner(instrument_id, None, Some(venue_order_id))
            .await?
        else {
            return Ok(());
        };
        let key = (owner.strategy_id, instrument_id);
        if self.runs.contains_key(&key) {
            let mut events = Vec::new();
            self.flush_fills(key, &owner, instrument, venue_order_id, &mut events);
            self.publish(key, events);
        }
        Ok(())
    }

    pub(super) async fn rejection(
        &mut self,
        journal: &Journal,
        account_id: AccountId,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        reason: &str,
    ) -> Result<(), JournalError> {
        let Some(owner) = journal
            .strategy_order_owner(instrument_id, Some(client_order_id), None)
            .await?
        else {
            return Ok(());
        };
        let key = (owner.strategy_id, instrument_id);
        let Some(run) = self.runs.get_mut(&key) else {
            return Ok(());
        };
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut events = Vec::new();
        run.orders.entry(client_order_id).or_default().reject(
            &owner,
            account_id,
            instrument_id,
            reason,
            now,
            now,
            &mut events,
        );
        self.publish(key, events);
        Ok(())
    }

    fn flush_fills(
        &mut self,
        key: (StrategyId, InstrumentId),
        owner: &StrategyOrderOwner,
        instrument: &InstrumentAny,
        venue_order_id: VenueOrderId,
        events: &mut Vec<Event>,
    ) {
        let run = self.runs.get_mut(&key).expect("Registered strategy run");
        self.unlinked_fills.retain(|(fill, reconciliation)| {
            if fill.venue_order_id == venue_order_id && fill.instrument_id == key.1 {
                run.fill(owner, instrument, fill, *reconciliation, events);
                false
            } else {
                true
            }
        });
    }

    fn publish(&mut self, key: (StrategyId, InstrumentId), events: Vec<Event>) {
        let run = &self.runs[&key];
        for event in events {
            if run.events.try_send(event).is_err() {
                // Closing this run's stream signals overflow to its supervisor.
                self.runs.remove(&key);
                break;
            }
        }
    }
}

impl Run {
    fn order_report(
        &mut self,
        owner: &StrategyOrderOwner,
        report: &OrderStatusReport,
        events: &mut Vec<Event>,
    ) {
        let order = self.orders.entry(owner.client_order_id).or_default();
        if order.terminal {
            return;
        }
        let id = report.instrument_id;
        let oid = report.venue_order_id;
        let account = report.account_id;
        let ts_event = report.ts_last;
        let ts_init = report.ts_init;

        if report.order_status == OrderStatus::Triggered
            && !matches!(
                owner.order_type,
                OrderType::StopLimit | OrderType::TrailingStopLimit | OrderType::LimitIfTouched
            )
        {
            return;
        }
        match report.order_status {
            OrderStatus::Accepted | OrderStatus::Triggered => {
                order.accept(owner, id, oid, account, ts_event, ts_init, false, events);
                if report.order_status == OrderStatus::Triggered && !order.triggered {
                    order.triggered = true;
                    events.push(Event::OrderTriggered(OrderTriggered::new(
                        trader_id(),
                        owner.strategy_id,
                        id,
                        owner.client_order_id,
                        order_event_id(owner, id, "triggered"),
                        ts_event,
                        ts_init,
                        false,
                        Some(oid),
                        Some(account),
                    )));
                }
            }
            OrderStatus::Canceled | OrderStatus::Rejected => {
                // A terminal update can arrive before the fills it already counts.
                if report.quantity.as_decimal() <= order.filled_qty && !report.quantity.is_zero() {
                    return;
                }
                if report.filled_qty.as_decimal() > order.filled_qty {
                    order.pending_terminal = Some(report.clone());
                } else if report.order_status == OrderStatus::Rejected && order.filled_qty.is_zero()
                {
                    order.reject(
                        owner,
                        account,
                        id,
                        report
                            .cancel_reason
                            .as_deref()
                            .unwrap_or("Order rejected by exchange"),
                        ts_event,
                        ts_init,
                        events,
                    );
                } else {
                    order.accept(owner, id, oid, account, ts_event, ts_init, false, events);
                    order.terminal = true;
                    order.pending_terminal = None;
                    let mut event = OrderCanceled::new(
                        trader_id(),
                        owner.strategy_id,
                        id,
                        owner.client_order_id,
                        order_event_id(owner, id, "canceled"),
                        ts_event,
                        ts_init,
                        false,
                        Some(oid),
                        Some(account),
                        None,
                    );
                    event.reason = report.cancel_reason.as_deref().map(Into::into);
                    events.push(Event::OrderCanceled(event));
                }
            }
            _ => {}
        }
    }

    fn fill(
        &mut self,
        owner: &StrategyOrderOwner,
        instrument: &InstrumentAny,
        report: &FillReport,
        reconciliation: bool,
        events: &mut Vec<Event>,
    ) {
        self.fill_at(
            owner,
            instrument,
            report,
            reconciliation,
            get_atomic_clock_realtime().get_time_ns(),
            events,
        );
    }

    fn fill_at(
        &mut self,
        owner: &StrategyOrderOwner,
        instrument: &InstrumentAny,
        report: &FillReport,
        reconciliation: bool,
        position_time: UnixNanos,
        events: &mut Vec<Event>,
    ) {
        let order = self.orders.entry(owner.client_order_id).or_default();
        let id = report.instrument_id;
        // A confirmed execution proves the venue accepted the order even if open never arrived.
        order.accept(
            owner,
            id,
            report.venue_order_id,
            report.account_id,
            report.ts_event,
            report.ts_init,
            reconciliation,
            events,
        );
        order.filled_qty += report.last_qty.as_decimal();
        let pending_terminal = order.pending_terminal.take();

        let position_id = report
            .venue_position_id
            .unwrap_or_else(|| PositionId::new(format!("{id}-{}", owner.strategy_id)));
        let fill = OrderFilled::new(
            trader_id(),
            owner.strategy_id,
            id,
            owner.client_order_id,
            report.venue_order_id,
            report.account_id,
            report.trade_id,
            report.order_side,
            owner.order_type,
            report.last_qty,
            report.last_px,
            instrument.quote_currency(),
            report.liquidity_side,
            order_event_id(owner, id, report.trade_id.as_str()),
            report.ts_event,
            report.ts_init,
            reconciliation,
            Some(position_id),
            Some(report.commission),
            None,
        );
        events.push(Event::OrderFilled(fill.clone()));
        if let Err(error) =
            self.update_position(instrument, &fill, owner.reduce_only, position_time, events)
        {
            eprintln!(
                "Could not apply strategy position fill {}: {error}",
                fill.trade_id
            );
        }
        if let Some(terminal) = pending_terminal {
            self.order_report(owner, &terminal, events);
        }
    }

    fn update_position(
        &mut self,
        instrument: &InstrumentAny,
        fill: &OrderFilled,
        reduce_only: bool,
        now: UnixNanos,
        events: &mut Vec<Event>,
    ) -> Result<(), Box<dyn std::error::Error + '_>> {
        let event_id = |kind: &str| stable_id(&[fill.event_id.as_str(), kind]);
        let Some(position) = &mut self.position else {
            if !reduce_only {
                let position = Position::new_checked(instrument, fill.clone())?;
                events.push(Event::PositionOpened(PositionOpened::create(
                    &position,
                    fill,
                    event_id("opened"),
                    now,
                )));
                self.position = Some(position);
            }
            return Ok(());
        };

        if position.is_opposite_side(fill.order_side) && fill.last_qty > position.quantity {
            let (close, open) = fill.split_for_position_flip(
                position.quantity,
                fill.position_id,
                event_id("flip"),
            )?;
            let reopened = Position::new_checked(instrument, open.clone())?;
            position.try_apply(&close)?;
            events.push(Event::PositionClosed(PositionClosed::create(
                position,
                &close,
                event_id("closed"),
                now,
            )));
            events.push(Event::PositionOpened(PositionOpened::create(
                &reopened,
                &open,
                event_id("opened"),
                now,
            )));
            self.position = Some(reopened);
        } else {
            position.try_apply(fill)?;
            if position.is_closed() {
                events.push(Event::PositionClosed(PositionClosed::create(
                    position,
                    fill,
                    event_id("closed"),
                    now,
                )));
                self.position = None;
            } else {
                events.push(Event::PositionChanged(PositionChanged::create(
                    position,
                    fill,
                    event_id("changed"),
                    now,
                )));
            }
        }
        Ok(())
    }
}

impl Order {
    #[allow(clippy::too_many_arguments)]
    fn accept(
        &mut self,
        owner: &StrategyOrderOwner,
        instrument_id: InstrumentId,
        venue_order_id: VenueOrderId,
        account_id: AccountId,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
        reconciliation: bool,
        events: &mut Vec<Event>,
    ) {
        if !self.accepted && !self.terminal {
            self.accepted = true;
            events.push(Event::OrderAccepted(OrderAccepted::new(
                trader_id(),
                owner.strategy_id,
                instrument_id,
                owner.client_order_id,
                venue_order_id,
                account_id,
                order_event_id(owner, instrument_id, "accepted"),
                ts_event,
                ts_init,
                reconciliation,
            )));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reject(
        &mut self,
        owner: &StrategyOrderOwner,
        account_id: AccountId,
        instrument_id: InstrumentId,
        reason: &str,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
        events: &mut Vec<Event>,
    ) {
        if !self.terminal {
            self.terminal = true;
            events.push(Event::OrderRejected(OrderRejected::new(
                trader_id(),
                owner.strategy_id,
                instrument_id,
                owner.client_order_id,
                account_id,
                reason.into(),
                order_event_id(owner, instrument_id, "rejected"),
                ts_event,
                ts_init,
                false,
                reason.contains(HYPERLIQUID_POST_ONLY_WOULD_MATCH),
            )));
        }
    }
}

fn trader_id() -> TraderId {
    TraderId::new("VELO-001")
}

fn order_event_id(owner: &StrategyOrderOwner, instrument_id: InstrumentId, kind: &str) -> UUID4 {
    stable_id(&[
        owner.strategy_id.as_str(),
        owner.client_order_id.as_str(),
        &instrument_id.to_string(),
        kind,
    ])
}

pub(crate) fn stable_id(parts: &[&str]) -> UUID4 {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(part.as_bytes());
        hash.update([0]);
    }
    let digest = hash.finalize();
    UUID4::from_bytes(digest[..16].try_into().expect("SHA-256 has 32 bytes"))
}
