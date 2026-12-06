use nautilus_model::{data::QuoteTick, identifiers::InstrumentId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StrategyHostRequest {
    Start,
    Quote { quote: QuoteTick },
    Stop,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StrategyHostReply {
    Ready,
    Completed { logs: Vec<String> },
    Failed { message: String },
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
    pub recent_logs: Vec<String>,
    pub last_error: Option<String>,
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };
    use serde_json::json;

    use super::*;

    #[test]
    fn quote_wire_format_preserves_decimal_and_timestamp_precision() {
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("44000.10"),
            Price::from("44000.20"),
            Quantity::from("0.00300"),
            Quantity::from("0.00400"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let request = StrategyHostRequest::Quote { quote: tick };
        let wire = serde_json::to_value(&request).unwrap();
        assert_eq!(
            wire,
            json!({
                "event": "quote",
                "quote": {
                    "type": "QuoteTick",
                    "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
                    "bid_price": "44000.10",
                    "ask_price": "44000.20",
                    "bid_size": "0.00300",
                    "ask_size": "0.00400",
                    "ts_event": 1_765_000_000_000_000_001u64,
                    "ts_init": 1_765_000_000_000_000_002u64
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<StrategyHostRequest>(wire).unwrap(),
            request
        );
    }
}
