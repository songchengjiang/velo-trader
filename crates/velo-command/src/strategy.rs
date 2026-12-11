use std::{collections::BTreeMap, time::Duration};

use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::OrderSide,
    events::{
        OrderAccepted, OrderCanceled, OrderDenied, OrderFilled, OrderRejected, OrderTriggered,
        PositionChanged, PositionClosed, PositionOpened,
    },
    identifiers::{InstrumentId, StrategyId},
};
use serde::{Deserialize, Serialize};

use crate::protocol::CommandError;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StrategyHostRequest {
    Start {
        instrument_id: InstrumentId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bar_type: Option<BarType>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        indicator_bars: BTreeMap<String, BarType>,
    },
    Quote {
        quote: QuoteTick,
    },
    TradeTick {
        trade: TradeTick,
    },
    BookDeltas {
        deltas: Box<OrderBookDeltas>,
    },
    Bar {
        bar: Bar,
    },
    Execution {
        execution: Box<StrategyExecutionEvent>,
    },
    Stop,
    FinishStop,
    QueryResult {
        id: u32,
        result: StrategyQueryResult,
    },
    TradeResult {
        id: u32,
        result: StrategyTradeResult,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StrategyHostReply {
    Ready {
        callbacks: StrategyMarketCallbacks,
        #[serde(default)]
        indicators: StrategyIndicatorSubscriptions,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        execution_callbacks: bool,
    },
    Completed {
        logs: Vec<String>,
    },
    Failed {
        message: String,
    },
    Query {
        id: u32,
        query: StrategyQuery,
    },
    Trade {
        id: u32,
        trade: StrategyTrade,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<u32>,
    },
}

/// Strategy-owned execution events backed by the corresponding Nautilus model types.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum StrategyExecutionEvent {
    OrderAccepted(OrderAccepted),
    OrderCanceled(OrderCanceled),
    OrderDenied(OrderDenied),
    OrderFilled(OrderFilled),
    OrderRejected(OrderRejected),
    OrderTriggered(OrderTriggered),
    PositionOpened(PositionOpened),
    PositionChanged(PositionChanged),
    PositionClosed(PositionClosed),
}

impl StrategyExecutionEvent {
    pub fn owner(&self) -> (StrategyId, InstrumentId) {
        match self {
            Self::OrderAccepted(e) => (e.strategy_id, e.instrument_id),
            Self::OrderCanceled(e) => (e.strategy_id, e.instrument_id),
            Self::OrderDenied(e) => (e.strategy_id, e.instrument_id),
            Self::OrderFilled(e) => (e.strategy_id, e.instrument_id),
            Self::OrderRejected(e) => (e.strategy_id, e.instrument_id),
            Self::OrderTriggered(e) => (e.strategy_id, e.instrument_id),
            Self::PositionOpened(e) => (e.strategy_id, e.instrument_id),
            Self::PositionChanged(e) => (e.strategy_id, e.instrument_id),
            Self::PositionClosed(e) => (e.strategy_id, e.instrument_id),
        }
    }
}

/// Market callbacks registered by a strategy when its host loads the module.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct StrategyMarketCallbacks {
    pub quote: bool,
    pub trade: bool,
    pub book_deltas: bool,
    pub bar: bool,
}

/// Additional market data required by declared indicators.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyIndicatorSubscriptions {
    /// The bar flag indicates an indicator that inherits the strategy's main period.
    pub inputs: StrategyMarketCallbacks,
    pub timeframes: Vec<String>,
}

pub const SIMULATED_PENDING_TRADES: usize = 8;
pub const LIVE_PENDING_TRADES: usize = 128;
pub const MAX_STRATEGY_BATCH_ORDERS: usize = 50;
pub const STRATEGY_PENDING_TRADES_ENV: &str = "VELO_STRATEGY_PENDING_TRADES";
pub const STRATEGY_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// One order leg inside [`StrategyTrade::Batch`], submitted together as a single `SubmitOrderList`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyBatchOrder {
    Market {
        side: OrderSide,
        amount: String,
        slippage_bps: Option<u32>,
        #[serde(default)]
        reduce_only: bool,
    },
    Limit {
        side: OrderSide,
        amount: String,
        price: String,
        tif: Option<StrategyTimeInForce>,
        #[serde(default)]
        reduce_only: bool,
    },
    Stop {
        side: OrderSide,
        amount: Option<String>,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Take {
        side: OrderSide,
        amount: String,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
}

/// The daemon binds every operation to the run's account and instrument.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyTrade {
    Market {
        side: OrderSide,
        amount: String,
        slippage_bps: Option<u32>,
        sl: Option<String>,
        tp: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Limit {
        side: OrderSide,
        amount: String,
        price: String,
        tif: Option<StrategyTimeInForce>,
        sl: Option<String>,
        tp: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Stop {
        side: OrderSide,
        amount: Option<String>,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Take {
        side: OrderSide,
        amount: String,
        trigger: String,
        limit_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Scale {
        side: OrderSide,
        amount: String,
        slices: u32,
        from: String,
        to: String,
        cubic: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Twap {
        side: OrderSide,
        amount: String,
        minutes: u32,
        #[serde(default)]
        randomize: bool,
        #[serde(default)]
        reduce_only: bool,
    },
    Trailing {
        side: OrderSide,
        amount: String,
        distance: String,
        activation_price: Option<String>,
        #[serde(default)]
        reduce_only: bool,
    },
    Cancel {
        order_id: String,
    },
    Amend {
        order_id: String,
        price: Option<String>,
        amount: Option<String>,
    },
    CancelAll {},
    CancelTwap {
        twap_id: String,
    },
    Close {
        amount: Option<String>,
    },
    Protect {
        amount: Option<String>,
        sl: String,
        tp: String,
    },
    Batch {
        orders: Vec<StrategyBatchOrder>,
    },
}

impl StrategyTrade {
    pub fn creates_order(&self) -> bool {
        !matches!(
            self,
            Self::Cancel { .. } | Self::CancelAll {} | Self::CancelTwap { .. }
        )
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StrategyTimeInForce {
    Gtc,
    Ioc,
    Alo,
}

impl StrategyTimeInForce {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gtc => "gtc",
            Self::Ioc => "ioc",
            Self::Alo => "alo",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum StrategyTradeResult {
    Ok {
        data: serde_json::Value,
        dependency_succeeded: bool,
    },
    Error {
        error: CommandError,
    },
}

/// Queries available to a strategy. Account identity is bound by the daemon.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyQuery {
    Quote {
        instrument: Option<String>,
    },
    Instrument {
        instrument: Option<String>,
    },
    Instruments {
        page: Option<u32>,
    },
    Balance {
        instrument: Option<String>,
    },
    Positions {
        instrument: Option<String>,
    },
    Orders {
        instrument: Option<String>,
    },
    Order {
        id: String,
        instrument: Option<String>,
    },
    History {
        instrument: Option<String>,
    },
    Fills {
        instrument: Option<String>,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
    Funding {
        instrument: Option<String>,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
    Leverage {
        instrument: Option<String>,
    },
    Twap {
        instrument: Option<String>,
    },
    Status,
    Pending,
    Risk,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum StrategyQueryResult {
    Ok { data: serde_json::Value },
    Error { error: CommandError },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StrategyState {
    Starting,
    Running,
    Paused,
    Faulted,
    Stopped,
}

impl StrategyState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Faulted => "faulted",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StrategyStatus {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_id: Option<InstrumentId>,
    pub run_id: String,
    pub version: String,
    pub state: StrategyState,
    pub quotes_processed: u64,
    #[serde(default)]
    pub trades_processed: u64,
    #[serde(default)]
    pub book_updates_processed: u64,
    #[serde(default)]
    pub bars_processed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candle_interval: Option<String>,
    pub recent_logs: Vec<String>,
    pub last_error: Option<String>,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn strategy_queries_only_accept_declared_read_only_arguments() {
        let wire = json!({
            "event": "query",
            "id": 3,
            "query": {"kind": "order", "id": "9007199254740993"}
        });
        assert_eq!(
            serde_json::from_value::<StrategyHostReply>(wire).unwrap(),
            StrategyHostReply::Query {
                id: 3,
                query: StrategyQuery::Order {
                    id: "9007199254740993".into(),
                    instrument: None,
                },
            }
        );
        for query in [
            json!({"kind": "place_order", "side": "buy"}),
            json!({"kind": "balance", "account": "different-account"}),
        ] {
            assert!(serde_json::from_value::<StrategyQuery>(query).is_err());
        }
    }

    #[test]
    fn strategy_start_binds_the_instrument() {
        let start = StrategyHostRequest::Start {
            instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
        };
        let wire = serde_json::to_value(&start).unwrap();
        assert_eq!(
            wire,
            json!({ "event": "start", "instrument_id": "BTC-USD-PERP.HYPERLIQUID" })
        );
        assert_eq!(
            serde_json::from_value::<StrategyHostRequest>(wire).unwrap(),
            start
        );
    }

    #[test]
    fn native_trade_tick_is_distinct_from_a_trade_request_and_receipt() {
        use nautilus_model::{
            enums::AggressorSide,
            identifiers::TradeId,
            types::{Price, Quantity},
        };
        let trade = TradeTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("44000.20"),
            Quantity::from("0.00400"),
            AggressorSide::Sell,
            TradeId::new("9007199254740993"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let request = StrategyHostRequest::TradeTick { trade };
        let wire = serde_json::to_value(&request).unwrap();
        assert_eq!(wire["event"], "trade_tick");
        assert_eq!(wire["trade"]["type"], "TradeTick");
        assert_eq!(wire["trade"]["trade_id"], "9007199254740993");
        assert_eq!(
            serde_json::from_value::<StrategyHostRequest>(wire).unwrap(),
            request
        );
    }

    #[test]
    fn strategy_batch_trade_round_trips_mixed_order_legs() {
        let trade = StrategyTrade::Batch {
            orders: vec![
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "49900".into(),
                    tif: Some(StrategyTimeInForce::Alo),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    price: "50100".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: true,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    slippage_bps: Some(25),
                    reduce_only: false,
                },
            ],
        };
        assert!(trade.creates_order());
        let wire = serde_json::to_value(&trade).unwrap();
        assert_eq!(wire["kind"], "batch");
        assert_eq!(wire["orders"].as_array().unwrap().len(), 3);
        assert_eq!(
            serde_json::from_value::<StrategyTrade>(wire).unwrap(),
            trade
        );
    }
}
