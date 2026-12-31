// SPDX-License-Identifier: LGPL-3.0-or-later
use nautilus_model::{
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
        OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected, OrderRejected,
        OrderTriggered, OrderUpdated, PositionChanged, PositionClosed, PositionOpened,
    },
    identifiers::{InstrumentId, StrategyId},
};
use serde::{Deserialize, Serialize};

/// Strategy-owned execution events backed by the corresponding Nautilus model types.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum StrategyExecutionEvent {
    OrderAccepted(OrderAccepted),
    OrderCanceled(OrderCanceled),
    OrderCancelDenied(OrderCancelDenied),
    OrderCancelRejected(OrderCancelRejected),
    OrderDenied(OrderDenied),
    OrderExpired(OrderExpired),
    OrderFilled(OrderFilled),
    OrderModifyDenied(OrderModifyDenied),
    OrderModifyRejected(OrderModifyRejected),
    OrderRejected(OrderRejected),
    OrderTriggered(OrderTriggered),
    OrderUpdated(OrderUpdated),
    PositionOpened(PositionOpened),
    PositionChanged(PositionChanged),
    PositionClosed(PositionClosed),
}

impl StrategyExecutionEvent {
    pub fn owner(&self) -> (StrategyId, InstrumentId) {
        self.metadata().0
    }

    pub fn ts_event_ns(&self) -> u64 {
        self.metadata().1
    }

    fn metadata(&self) -> ((StrategyId, InstrumentId), u64) {
        match self {
            Self::OrderAccepted(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderCanceled(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderCancelDenied(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderCancelRejected(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderDenied(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderExpired(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderFilled(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderModifyDenied(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderModifyRejected(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderRejected(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderTriggered(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::OrderUpdated(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::PositionOpened(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::PositionChanged(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
            Self::PositionClosed(e) => ((e.strategy_id, e.instrument_id), e.ts_event.as_u64()),
        }
    }
}

/// Mark price & funding rate update delivered to strategies (`on_mark_funding`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct MarkFundingEvent {
    pub instrument_id: InstrumentId,
    pub mark_price: f64,
    pub index_price: f64,
    pub funding_rate: f64,
    pub next_funding_ts_ms: u64,
    pub ts_event_ns: u64,
    /// Local receive time of the latest component. Older payloads use event time.
    #[serde(default)]
    pub ts_init_ns: u64,
}

/// Top-N L2 order book snapshot cached locally for zero-latency `ctx.book(instrument?, depth?)`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BookSnapshot {
    pub instrument_id: InstrumentId,
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub ts_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn mark_funding_reads_legacy_json_and_round_trips_receive_time() {
        let legacy: MarkFundingEvent = serde_json::from_value(json!({
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "mark_price": 99.0,
            "index_price": 98.0,
            "funding_rate": 0.0002,
            "next_funding_ts_ms": 0,
            "ts_event_ns": 900_000_000
        }))
        .unwrap();
        assert_eq!(legacy.ts_init_ns, 0);
        let current = MarkFundingEvent {
            ts_init_ns: 1_000_001_000,
            ..legacy
        };
        let wire = serde_json::to_value(current).unwrap();
        assert_eq!(wire["ts_event_ns"], 900_000_000);
        assert_eq!(wire["ts_init_ns"], current.ts_init_ns);
        assert_eq!(
            serde_json::from_value::<MarkFundingEvent>(wire).unwrap(),
            current
        );
    }
}
