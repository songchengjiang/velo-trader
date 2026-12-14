//! `strategy_wire` v2 hybrid binary transport between `velod` and `velo-runner` (`strategy-host`).
//!
//! - **Hot-path market frames** (`Quote`, `TradeTick`, `BookDeltas`, `Bar`) and zero-payload
//!   frames (`CompletedEmpty`, `Stop`, `FinishStop`) use compact little-endian binary encoding.
//! - **Control / cold-path frames** (`Start`, `Ready`, `Execution`, `Query`, `QueryResult`,
//!   `Trade`, `TradeResult`, `CompletedWithLogs`, `Failed`) use `rmp_serde` named-map MessagePack
//!   encoding (`write_named` / `from_slice`), preserving tagged enum and `deny_unknown_fields`
//!   semantics as well as `serde_json::Value` payloads.
//! - Both synchronous (`SyncWireReader` / `SyncWireWriter`) and asynchronous (`AsyncWireReader` /
//!   `AsyncWireWriter`) buffered codecs share the same encoding/decoding core and merge
//!   header + payload into a single `write_all` call.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read, Write},
};

use nautilus_model::{
    data::{Bar, BarType, BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide},
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity, price::PriceRaw, quantity::QuantityRaw},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::strategy::{
    StrategyCustomCommandSpec, StrategyExecutionEvent, StrategyIndicatorSubscriptions,
    StrategyMarketCallbacks, StrategyParamSpec, StrategyQuery, StrategyQueryResult, StrategyTrade,
    StrategyTradeResult,
};

const _: () = assert!(
    size_of::<PriceRaw>() == size_of::<i128>() && size_of::<QuantityRaw>() == size_of::<u128>()
);

pub const WIRE_MAGIC: u8 = 0x56; // 'V'
pub const WIRE_VERSION: u8 = 2;
pub const PREFACE: [u8; 2] = [WIRE_MAGIC, WIRE_VERSION];
pub const WIRE_HEADER_BYTES: usize = 8;
pub const MAX_WIRE_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const WIRE_TOKEN_BYTES: usize = 32;

pub const FLAG_COMPACT: u8 = 0x00;
pub const FLAG_MSGPACK: u8 = 0x01;

/// Sizes below describe the native body. V2 additionally carries a
/// two-byte instrument index (Bar already contains its bar_type_idx)
/// and an eight-byte session/table stamp on each compact market frame.
pub const QUOTE_PAYLOAD_BYTES: usize = 84;
pub const BOOK_DELTAS_HEADER_BYTES: usize = 29;
pub const BOOK_DELTA_BYTES: usize = 69;
pub const BAR_PAYLOAD_BYTES: usize = 103;

pub const RUNNER_MODE_ENV: &str = "VELO_RUNNER_MODE";
pub const RUNNER_MODE_STRATEGY_HOST: &str = "strategy-host";
pub const STRATEGY_ENDPOINT_ENV: &str = "VELO_STRATEGY_ENDPOINT";
pub const STRATEGY_TOKEN_ENV: &str = "VELO_STRATEGY_V2_TOKEN";
pub const STRATEGY_SOURCE_ENV: &str = "VELO_STRATEGY_SOURCE";
pub const STRATEGY_INDICATORS_ENV: &str = "VELO_STRATEGY_INDICATORS";

const READER_BUF_CAPACITY: usize = 64 * 1024;
const WRITER_INITIAL_CAPACITY: usize = 4 * 1024;
const BUFFER_SHRINK_THRESHOLD: usize = 64 * 1024;

const TYPE_QUOTE: u8 = 0x01;
const TYPE_TRADE_TICK: u8 = 0x02;
const TYPE_BOOK_DELTAS: u8 = 0x03;
const TYPE_BAR: u8 = 0x04;
const TYPE_INPUT_GAP: u8 = 0x05;
const TYPE_WARMUP: u8 = 0x06;
const TYPE_COMPLETED_EMPTY: u8 = 0x10;
const TYPE_COMPLETED_WITH_LOGS: u8 = 0x11;
const TYPE_START: u8 = 0x20;
const TYPE_EXECUTION: u8 = 0x21;
const TYPE_QUERY_RESULT: u8 = 0x22;
const TYPE_TRADE_RESULT: u8 = 0x23;
const TYPE_STOP: u8 = 0x24;
const TYPE_FINISH_STOP: u8 = 0x25;
const TYPE_UPDATE_PARAMS: u8 = 0x26;
const TYPE_INVOKE_COMMAND: u8 = 0x27;
const TYPE_READY: u8 = 0x30;
const TYPE_QUERY: u8 = 0x31;
const TYPE_TRADE: u8 = 0x32;
const TYPE_FAILED: u8 = 0x33;
const TYPE_PARAMS_UPDATED: u8 = 0x34;
const TYPE_COMMAND_COMPLETED: u8 = 0x35;

/// Encodes a 32-byte authentication token as lowercase hex.
#[must_use]
pub fn encode_token_hex(token: &[u8; WIRE_TOKEN_BYTES]) -> String {
    let mut out = String::with_capacity(WIRE_TOKEN_BYTES * 2);
    for byte in token {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Decodes a 64-character hex authentication token into 32 raw bytes.
pub fn decode_token_hex(hex: &str) -> io::Result<[u8; WIRE_TOKEN_BYTES]> {
    let bytes = hex.as_bytes();
    if bytes.len() != WIRE_TOKEN_BYTES * 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Strategy authentication token must be 64 hex characters",
        ));
    }
    let mut out = [0u8; WIRE_TOKEN_BYTES];
    for (byte, &[hi, lo]) in out.iter_mut().zip(bytes.as_chunks::<2>().0) {
        *byte = (decode_hex_nibble(hi)? << 4) | decode_hex_nibble(lo)?;
    }
    Ok(out)
}

fn decode_hex_nibble(byte: u8) -> io::Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Strategy authentication token contains non-hex characters",
        )),
    }
}

/// Builds the deduplicated, deterministically ordered `bar_type_table` sent in `Start`.
#[must_use]
pub fn build_bar_type_table(
    bar_type: Option<BarType>,
    indicator_bars: &BTreeMap<String, BarType>,
) -> Vec<BarType> {
    let mut seen = BTreeSet::new();
    bar_type
        .into_iter()
        .chain(indicator_bars.values().copied())
        .filter(|bt| seen.insert(*bt))
        .collect()
}

/// Validate the mapping as well as table membership. A timeframe by itself
/// only identifies a feed in a single-instrument session.
pub fn validate_bar_bindings(
    session: &Session,
    main: Option<BarType>,
    inputs: &BTreeMap<String, BarType>,
    table: &[BarType],
) -> Result<(), WireError> {
    use nautilus_model::enums::BarAggregation;
    if build_bar_type_table(main, inputs) != table {
        return Err(WireError::InvalidPayload(
            "inconsistent bar_type_table".into(),
        ));
    }
    let mut keys = BTreeSet::new();
    for (key, bt) in inputs {
        let id = bt.instrument_id();
        let suffix = match bt.spec().aggregation {
            BarAggregation::Minute => "m",
            BarAggregation::Hour => "h",
            BarAggregation::Day => "d",
            BarAggregation::Week => "w",
            _ => return Err(WireError::Protocol("unsupported indicator timeframe")),
        };
        let tf = format!("{}{suffix}", bt.spec().step);
        if !(key == &format!("{id}/{tf}") || session.instrument_table.len() == 1 && key == &tf)
            || !keys.insert((id, tf))
        {
            return Err(WireError::Protocol("ambiguous or mismatched indicator bar"));
        }
    }
    Ok(())
}

/// Immutable per-run routing and host authorization. Indices into subscriptions
/// and instrument_table have the same meaning. Empty roles denotes shape A.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Session {
    pub session_id: u64,
    pub instrument_table: Vec<InstrumentId>,
    pub tradable_indices: Vec<u16>,
    pub subscriptions: Vec<StrategyMarketCallbacks>,
    pub roles: Vec<(String, u16)>,
}

impl Session {
    pub fn authorize(&self, trade: &StrategyTrade) -> bool {
        match trade.target() {
            Some(id) => self.can_trade(id),
            None => !self.tradable_indices.is_empty(),
        }
    }

    pub fn single(id: InstrumentId, subscription: StrategyMarketCallbacks) -> Self {
        use std::hash::{BuildHasher, RandomState};
        Self {
            session_id: RandomState::new().hash_one(id).max(1),
            instrument_table: vec![id],
            tradable_indices: vec![0],
            subscriptions: vec![subscription],
            roles: vec![],
        }
    }
    /// Convenience for producers that explicitly request all four feeds.
    pub fn all(id: InstrumentId) -> Self {
        Self::single(
            id,
            StrategyMarketCallbacks {
                quote: true,
                trade: true,
                book_deltas: true,
                bar: true,
            },
        )
    }
    pub fn validate(&self, bars: &[BarType]) -> Result<(), WireError> {
        let n = self.instrument_table.len();
        let valid = |idx: &u16| usize::from(*idx) < n;
        if self.session_id == 0
            || n == 0
            || n > 65536
            || bars.len() > usize::from(u16::MAX)
            || self.subscriptions.len() != n
            || self.instrument_table.iter().collect::<BTreeSet<_>>().len() != n
            || !self.tradable_indices.iter().all(valid)
            || self.tradable_indices.iter().collect::<BTreeSet<_>>().len()
                != self.tradable_indices.len()
            || bars.iter().collect::<BTreeSet<_>>().len() != bars.len()
        {
            return Err(WireError::Protocol("invalid session table"));
        }
        let mut names = BTreeSet::new();
        let mut ids = BTreeSet::new();
        if self.roles.is_empty() && n != 1
            || !self.roles.is_empty()
                && (self.roles.len() != n
                    || self.roles.iter().any(|(name, idx)| {
                        name.is_empty()
                            || name == "*"
                            || name.trim() != name
                            || self
                                .instrument_table
                                .iter()
                                .any(|id| id.to_string() == *name)
                            || !valid(idx)
                            || !names.insert(name)
                            || !ids.insert(idx)
                    }))
        {
            return Err(WireError::Protocol("invalid role table"));
        }
        for bt in bars {
            use nautilus_model::enums::BarAggregation;
            if !bt.spec().is_time_aggregated()
                || matches!(
                    bt.spec().aggregation,
                    BarAggregation::Month | BarAggregation::Year
                )
            {
                return Err(WireError::Protocol("fixed bar interval required"));
            }
            self.index(bt.instrument_id(), |s| s.bar)?;
        }
        Ok(())
    }
    pub fn index(
        &self,
        id: InstrumentId,
        allowed: impl FnOnce(&StrategyMarketCallbacks) -> bool,
    ) -> Result<u16, WireError> {
        let Some(i) = self.instrument_table.iter().position(|x| *x == id) else {
            return Err(WireError::InstrumentMismatch {
                expected: *self.instrument_table.first().ok_or(WireError::NotBound)?,
                actual: id,
            });
        };
        if !self.subscriptions.get(i).is_some_and(allowed) {
            return Err(WireError::Protocol("unsubscribed source"));
        }
        u16::try_from(i).map_err(|_| WireError::Protocol("instrument index overflow"))
    }
    pub fn can_trade(&self, id: InstrumentId) -> bool {
        self.index(id, |_| true)
            .is_ok_and(|i| self.tradable_indices.contains(&i))
    }
    pub fn resolve(&self, name: Option<&str>) -> Result<InstrumentId, String> {
        match name {
            None if self.roles.is_empty() => self.instrument_table.first().copied(),
            Some(s) => self
                .roles
                .iter()
                .find(|(r, _)| r == s)
                .and_then(|(_, i)| self.instrument_table.get(*i as usize))
                .copied()
                .or_else(|| {
                    self.instrument_table
                        .iter()
                        .copied()
                        .find(|id| id.to_string() == s)
                }),
            _ => None,
        }
        .ok_or_else(|| "ambiguous or unknown instrument".into())
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WireContext {
    session: Option<Session>,
    bar_type_table: Vec<BarType>,
    stamp: [u8; 8],
}
impl WireContext {
    pub fn session(&self) -> Result<&Session, WireError> {
        self.session.as_ref().ok_or(WireError::NotBound)
    }
    pub fn install(&mut self, session: Session, bars: Vec<BarType>) -> Result<(), WireError> {
        use sha2::{Digest, Sha256};
        session.validate(&bars)?;
        if self.session.is_some() {
            return Err(WireError::Protocol("duplicate Start"));
        }
        // Compact frames carry a run- and table-specific trailer after the body.
        let digest = Sha256::digest(rmp_serde::to_vec_named(&(&session, &bars))?);
        self.stamp.copy_from_slice(&digest[..8]);
        self.session = Some(session);
        self.bar_type_table = bars;
        Ok(())
    }
    fn instrument<'a>(
        &self,
        payload: &'a [u8],
        check: fn(&StrategyMarketCallbacks) -> bool,
    ) -> Result<(InstrumentId, &'a [u8]), WireError> {
        let session = self.session()?;
        let Some((idx, body)) = payload.split_first_chunk::<2>() else {
            return Err(WireError::Protocol("missing instrument index"));
        };
        let idx = usize::from(u16::from_le_bytes(*idx));
        let id = *session
            .instrument_table
            .get(idx)
            .ok_or(WireError::Protocol("instrument index out of range"))?;
        if !check(&session.subscriptions[idx]) {
            return Err(WireError::Protocol("unsubscribed source"));
        }
        Ok((id, body))
    }

    fn bar_type_index(&self, bar_type: BarType) -> Result<u16, WireError> {
        let index = self
            .bar_type_table
            .iter()
            .position(|entry| *entry == bar_type)
            .ok_or(WireError::UnknownBarType(bar_type))?;
        u16::try_from(index).map_err(|_| WireError::Protocol("bar_type_table exceeds u16::MAX"))
    }

    fn bar_type_at(&self, index: u16) -> Result<BarType, WireError> {
        self.bar_type_table
            .get(usize::from(index))
            .copied()
            .ok_or(WireError::InvalidBarTypeIndex {
                index,
                table_len: self.bar_type_table.len(),
            })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InputGap {
    Quote,
    Trade,
    BookDeltas,
    Bar(BarType),
}
impl InputGap {
    pub fn allowed(self, s: &StrategyMarketCallbacks) -> bool {
        match self {
            Self::Quote => s.quote,
            Self::Trade => s.trade,
            Self::BookDeltas => s.book_deltas,
            Self::Bar(_) => s.bar,
        }
    }
}
/// Messages sent from `velod` to `velo-runner` (`strategy-host`).
#[derive(Debug, Clone, PartialEq)]
pub enum WireRequest {
    /// Switch historical market frames between indicators-only and normal callbacks.
    Warmup(bool),
    Start {
        session: Session,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        bar_type_table: Vec<BarType>,
        initial_params: BTreeMap<String, serde_json::Value>,
    },
    InputGap {
        instrument_id: InstrumentId,
        source: InputGap,
    },
    Quote(QuoteTick),
    TradeTick(TradeTick),
    BookDeltas(Box<OrderBookDeltas>),
    Bar(Bar),
    Execution(Box<StrategyExecutionEvent>),
    QueryResult {
        id: u32,
        result: StrategyQueryResult,
    },
    TradeResult {
        id: u32,
        result: StrategyTradeResult,
    },
    UpdateParams {
        updates: BTreeMap<String, serde_json::Value>,
        expected_version: Option<u64>,
    },
    InvokeCommand {
        command: String,
        args: BTreeMap<String, serde_json::Value>,
        allow_trades: bool,
    },
    Stop,
    FinishStop,
}

/// Messages sent from `velo-runner` (`strategy-host`) to `velod`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireReply {
    Ready {
        callbacks: StrategyMarketCallbacks,
        indicators: StrategyIndicatorSubscriptions,
        execution_callbacks: bool,
        param_schema: BTreeMap<String, StrategyParamSpec>,
        initial_params: BTreeMap<String, serde_json::Value>,
        commands: Vec<StrategyCustomCommandSpec>,
    },
    Completed {
        logs: Vec<String>,
    },
    ParamsUpdated {
        version: u64,
        params: BTreeMap<String, serde_json::Value>,
        logs: Vec<String>,
    },
    CommandCompleted {
        data: serde_json::Value,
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
        after: Option<u32>,
    },
}

#[derive(Debug, Error)]
pub enum WireError {
    #[error("strategy_wire I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("strategy_wire invalid frame magic: 0x{0:02x}")]
    InvalidMagic(u8),
    #[error("strategy_wire unsupported protocol version: {0}")]
    UnsupportedVersion(u8),
    #[error("strategy_wire frame payload length {length} exceeds {MAX_WIRE_FRAME_BYTES} bytes")]
    FrameTooLarge { length: usize },
    #[error("strategy_wire unknown message type: 0x{0:02x}")]
    UnknownMessageType(u8),
    #[error("strategy_wire invalid flags 0x{flags:02x} for message type 0x{msg_type:02x}")]
    InvalidFlags { msg_type: u8, flags: u8 },
    #[error("strategy_wire result belongs to another session or table")]
    StaleResult,
    #[error("strategy_wire received session frame before Start")]
    NotBound,
    #[error("strategy_wire instrument mismatch: expected {expected}, got {actual}")]
    InstrumentMismatch {
        expected: InstrumentId,
        actual: InstrumentId,
    },
    #[error("strategy_wire bar type {0} is not present in Start bar_type_table")]
    UnknownBarType(BarType),
    #[error("strategy_wire bar_type_idx {index} is out of bounds for table length {table_len}")]
    InvalidBarTypeIndex { index: u16, table_len: usize },
    #[error("strategy_wire invalid enum discriminant {value} for {kind}")]
    InvalidEnumDiscriminant { kind: &'static str, value: u8 },
    #[error("strategy_wire invalid compact payload: {0}")]
    InvalidPayload(String),
    #[error("strategy_wire protocol error: {0}")]
    Protocol(&'static str),
    #[error("strategy_wire MessagePack encode error: {0}")]
    MsgPackEncode(#[from] rmp_serde::encode::Error),
    #[error("strategy_wire MessagePack decode error: {0}")]
    MsgPackDecode(#[from] rmp_serde::decode::Error),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireStartPayload {
    session: Session,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bar_type: Option<BarType>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    indicator_bars: BTreeMap<String, BarType>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bar_type_table: Vec<BarType>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    initial_params: BTreeMap<String, serde_json::Value>,
}

#[derive(Serialize, Deserialize)]
struct WireQueryResultPayload {
    stamp: [u8; 8],
    id: u32,
    result: StrategyQueryResult,
}

#[derive(Serialize, Deserialize)]
struct WireTradeResultPayload {
    stamp: [u8; 8],
    id: u32,
    result: StrategyTradeResult,
}

#[derive(Serialize, Deserialize)]
struct WireUpdateParamsPayload {
    updates: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_version: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct WireInvokeCommandPayload {
    command: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    args: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    allow_trades: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireReadyPayload {
    callbacks: StrategyMarketCallbacks,
    #[serde(default)]
    indicators: StrategyIndicatorSubscriptions,
    #[serde(default)]
    execution_callbacks: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    param_schema: BTreeMap<String, StrategyParamSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    initial_params: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    commands: Vec<StrategyCustomCommandSpec>,
}

#[derive(Serialize, Deserialize)]
struct WireParamsUpdatedPayload {
    version: u64,
    #[serde(default)]
    params: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    logs: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct WireCommandCompletedPayload {
    #[serde(default)]
    data: serde_json::Value,
    #[serde(default)]
    logs: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct WireQueryPayload {
    id: u32,
    query: StrategyQuery,
}

#[derive(Serialize, Deserialize)]
struct WireTradePayload {
    id: u32,
    trade: StrategyTrade,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<u32>,
}

#[derive(Serialize, Deserialize)]
struct WireFailedPayload {
    message: String,
}

/// Encodes a [`WireRequest`] (including its 8-byte header) into `buf`.
pub fn encode_request_frame(
    buf: &mut Vec<u8>,
    request: &WireRequest,
    context: &mut WireContext,
) -> Result<(), WireError> {
    buf.clear();
    buf.resize(WIRE_HEADER_BYTES, 0);

    let mut pending_bind = None;

    let (msg_type, flags) = match request {
        WireRequest::Warmup(enabled) => {
            context.session()?;
            buf.push(u8::from(*enabled));
            (TYPE_WARMUP, FLAG_COMPACT)
        }
        WireRequest::Start {
            session,
            bar_type,
            indicator_bars,
            bar_type_table,
            initial_params,
        } => {
            if bar_type_table.len() > usize::from(u16::MAX) {
                return Err(WireError::Protocol("bar_type_table exceeds u16::MAX"));
            }
            let payload = WireStartPayload {
                session: session.clone(),
                bar_type: *bar_type,
                indicator_bars: indicator_bars.clone(),
                bar_type_table: bar_type_table.clone(),
                initial_params: initial_params.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            pending_bind = Some((session, *bar_type, indicator_bars, bar_type_table));
            (TYPE_START, FLAG_MSGPACK)
        }
        WireRequest::InputGap {
            instrument_id,
            source,
        } => {
            let idx = context
                .session()?
                .index(*instrument_id, |s| source.allowed(s))?;
            if let InputGap::Bar(bt) = source
                && (bt.instrument_id() != *instrument_id || !context.bar_type_table.contains(bt))
            {
                return Err(WireError::UnknownBarType(*bt));
            }
            rmp_serde::encode::write_named(buf, &(idx, source, context.stamp))?;
            (TYPE_INPUT_GAP, FLAG_MSGPACK)
        }
        WireRequest::Quote(quote) => {
            buf.extend_from_slice(
                &context
                    .session()?
                    .index(quote.instrument_id, |s| s.quote)?
                    .to_le_bytes(),
            );
            encode_quote_payload(buf, quote);
            (TYPE_QUOTE, FLAG_COMPACT)
        }
        WireRequest::TradeTick(trade) => {
            buf.extend_from_slice(
                &context
                    .session()?
                    .index(trade.instrument_id, |s| s.trade)?
                    .to_le_bytes(),
            );
            encode_trade_payload(buf, trade)?;
            (TYPE_TRADE_TICK, FLAG_COMPACT)
        }
        WireRequest::BookDeltas(deltas) => {
            let bound = deltas.instrument_id;
            buf.extend_from_slice(
                &context
                    .session()?
                    .index(bound, |s| s.book_deltas)?
                    .to_le_bytes(),
            );
            encode_book_deltas_payload(buf, deltas, bound)?;
            (TYPE_BOOK_DELTAS, FLAG_COMPACT)
        }
        WireRequest::Bar(bar) => {
            context.session()?.index(bar.instrument_id(), |s| s.bar)?;
            let bar_type_idx = context.bar_type_index(bar.bar_type)?;
            encode_bar_payload(buf, bar_type_idx, bar);
            (TYPE_BAR, FLAG_COMPACT)
        }
        WireRequest::Execution(execution) => {
            rmp_serde::encode::write_named(buf, execution.as_ref())?;
            (TYPE_EXECUTION, FLAG_MSGPACK)
        }
        WireRequest::QueryResult { id, result } => {
            context.session()?;
            let payload = WireQueryResultPayload {
                stamp: context.stamp,
                id: *id,
                result: result.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_QUERY_RESULT, FLAG_MSGPACK)
        }
        WireRequest::TradeResult { id, result } => {
            context.session()?;
            let payload = WireTradeResultPayload {
                stamp: context.stamp,
                id: *id,
                result: result.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_TRADE_RESULT, FLAG_MSGPACK)
        }
        WireRequest::UpdateParams {
            updates,
            expected_version,
        } => {
            let payload = WireUpdateParamsPayload {
                updates: updates.clone(),
                expected_version: *expected_version,
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_UPDATE_PARAMS, FLAG_MSGPACK)
        }
        WireRequest::InvokeCommand {
            command,
            args,
            allow_trades,
        } => {
            let payload = WireInvokeCommandPayload {
                command: command.clone(),
                args: args.clone(),
                allow_trades: *allow_trades,
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_INVOKE_COMMAND, FLAG_MSGPACK)
        }
        WireRequest::Stop => (TYPE_STOP, FLAG_COMPACT),
        WireRequest::FinishStop => (TYPE_FINISH_STOP, FLAG_COMPACT),
    };

    if matches!(
        msg_type,
        TYPE_QUOTE | TYPE_TRADE_TICK | TYPE_BOOK_DELTAS | TYPE_BAR | TYPE_WARMUP
    ) {
        buf.extend_from_slice(&context.stamp)
    }
    finalize_header(buf, msg_type, flags)?;
    if let Some((session, main, inputs, bars)) = pending_bind {
        validate_bar_bindings(session, main, inputs, bars)?;
        context.install(session.clone(), bars.clone())?;
    }
    Ok(())
}

/// Encodes a [`WireReply`] (including its 8-byte header) into `buf`.
pub fn encode_reply_frame(buf: &mut Vec<u8>, reply: &WireReply) -> Result<(), WireError> {
    buf.clear();
    buf.resize(WIRE_HEADER_BYTES, 0);

    let (msg_type, flags) = match reply {
        WireReply::Ready {
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
            commands,
        } => {
            let payload = WireReadyPayload {
                callbacks: *callbacks,
                indicators: indicators.clone(),
                execution_callbacks: *execution_callbacks,
                param_schema: param_schema.clone(),
                initial_params: initial_params.clone(),
                commands: commands.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_READY, FLAG_MSGPACK)
        }
        WireReply::Completed { logs } if logs.is_empty() => (TYPE_COMPLETED_EMPTY, FLAG_COMPACT),
        WireReply::Completed { logs } => {
            rmp_serde::encode::write_named(buf, logs)?;
            (TYPE_COMPLETED_WITH_LOGS, FLAG_MSGPACK)
        }
        WireReply::ParamsUpdated {
            version,
            params,
            logs,
        } => {
            let payload = WireParamsUpdatedPayload {
                version: *version,
                params: params.clone(),
                logs: logs.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_PARAMS_UPDATED, FLAG_MSGPACK)
        }
        WireReply::CommandCompleted { data, logs } => {
            let payload = WireCommandCompletedPayload {
                data: data.clone(),
                logs: logs.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_COMMAND_COMPLETED, FLAG_MSGPACK)
        }
        WireReply::Failed { message } => {
            let payload = WireFailedPayload {
                message: message.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_FAILED, FLAG_MSGPACK)
        }
        WireReply::Query { id, query } => {
            let payload = WireQueryPayload {
                id: *id,
                query: query.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_QUERY, FLAG_MSGPACK)
        }
        WireReply::Trade { id, trade, after } => {
            let payload = WireTradePayload {
                id: *id,
                trade: trade.clone(),
                after: *after,
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (TYPE_TRADE, FLAG_MSGPACK)
        }
    };

    finalize_header(buf, msg_type, flags)
}

fn finalize_header(buf: &mut [u8], msg_type: u8, flags: u8) -> Result<(), WireError> {
    let payload_len = buf.len() - WIRE_HEADER_BYTES;
    if payload_len > MAX_WIRE_FRAME_BYTES {
        return Err(WireError::FrameTooLarge {
            length: payload_len,
        });
    }
    buf[0] = WIRE_MAGIC;
    buf[1] = WIRE_VERSION;
    buf[2] = msg_type;
    buf[3] = flags;
    buf[4..8].copy_from_slice(&(payload_len as u32).to_le_bytes());
    Ok(())
}

fn parse_header(header: [u8; WIRE_HEADER_BYTES]) -> Result<(u8, u8, usize), WireError> {
    if header[0] != WIRE_MAGIC {
        return Err(WireError::InvalidMagic(header[0]));
    }
    if header[1] != WIRE_VERSION {
        return Err(WireError::UnsupportedVersion(header[1]));
    }
    let msg_type = header[2];
    let flags = header[3];
    if flags & !FLAG_MSGPACK != 0 {
        return Err(WireError::InvalidFlags { msg_type, flags });
    }
    let length = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
    if length > MAX_WIRE_FRAME_BYTES {
        return Err(WireError::FrameTooLarge { length });
    }
    Ok((msg_type, flags, length))
}

fn decode_msgpack_exact<T: serde::de::DeserializeOwned>(payload: &[u8]) -> Result<T, WireError> {
    let mut cursor = io::Cursor::new(payload);
    let value = {
        let mut de = rmp_serde::Deserializer::new(&mut cursor);
        T::deserialize(&mut de)?
    };
    if cursor.position() as usize != payload.len() {
        return Err(WireError::InvalidPayload(format!(
            "trailing bytes in MessagePack payload: consumed {}, total {}",
            cursor.position(),
            payload.len()
        )));
    }
    Ok(value)
}

/// Decodes a [`WireRequest`] from validated header fields and payload bytes.
pub fn decode_request_payload(
    msg_type: u8,
    flags: u8,
    payload: &[u8],
    context: &mut WireContext,
) -> Result<WireRequest, WireError> {
    let payload = if matches!(
        msg_type,
        TYPE_QUOTE | TYPE_TRADE_TICK | TYPE_BOOK_DELTAS | TYPE_BAR | TYPE_WARMUP
    ) {
        context.session()?;
        payload
            .strip_suffix(&context.stamp)
            .ok_or(WireError::Protocol("stale market frame or table mismatch"))?
    } else {
        payload
    };
    match msg_type {
        TYPE_WARMUP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            match payload {
                [enabled @ 0..=1] => Ok(WireRequest::Warmup(*enabled != 0)),
                _ => Err(WireError::Protocol("invalid warmup mode")),
            }
        }
        TYPE_INPUT_GAP => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let (idx, source, stamp): (u16, InputGap, [u8; 8]) = decode_msgpack_exact(payload)?;
            let s = context.session()?;
            if stamp != context.stamp
                || !s
                    .subscriptions
                    .get(idx as usize)
                    .is_some_and(|x| source.allowed(x))
            {
                return Err(WireError::Protocol("invalid gap target"));
            }
            let instrument_id = s.instrument_table[idx as usize];
            if let InputGap::Bar(bt) = source
                && (bt.instrument_id() != instrument_id || !context.bar_type_table.contains(&bt))
            {
                return Err(WireError::UnknownBarType(bt));
            }
            Ok(WireRequest::InputGap {
                instrument_id,
                source,
            })
        }
        TYPE_QUOTE => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let (instrument_id, payload) = context.instrument(payload, |s| s.quote)?;
            Ok(WireRequest::Quote(decode_quote_payload(
                instrument_id,
                payload,
            )?))
        }
        TYPE_TRADE_TICK => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let (instrument_id, payload) = context.instrument(payload, |s| s.trade)?;
            Ok(WireRequest::TradeTick(decode_trade_payload(
                instrument_id,
                payload,
            )?))
        }
        TYPE_BOOK_DELTAS => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let (instrument_id, payload) = context.instrument(payload, |s| s.book_deltas)?;
            Ok(WireRequest::BookDeltas(Box::new(
                decode_book_deltas_payload(instrument_id, payload)?,
            )))
        }
        TYPE_BAR => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            Ok(WireRequest::Bar(decode_bar_payload(context, payload)?))
        }
        TYPE_START => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireStartPayload = decode_msgpack_exact(payload)?;
            if parsed.bar_type_table.len() > usize::from(u16::MAX) {
                return Err(WireError::Protocol("bar_type_table exceeds u16::MAX"));
            }
            validate_bar_bindings(
                &parsed.session,
                parsed.bar_type,
                &parsed.indicator_bars,
                &parsed.bar_type_table,
            )?;
            context.install(parsed.session.clone(), parsed.bar_type_table.clone())?;
            Ok(WireRequest::Start {
                session: parsed.session,
                bar_type: parsed.bar_type,
                indicator_bars: parsed.indicator_bars,
                bar_type_table: parsed.bar_type_table,
                initial_params: parsed.initial_params,
            })
        }
        TYPE_EXECUTION => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let execution: StrategyExecutionEvent = decode_msgpack_exact(payload)?;
            Ok(WireRequest::Execution(Box::new(execution)))
        }
        TYPE_QUERY_RESULT => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireQueryResultPayload = decode_msgpack_exact(payload)?;
            context.session()?;
            if parsed.stamp != context.stamp {
                return Err(WireError::StaleResult);
            }
            Ok(WireRequest::QueryResult {
                id: parsed.id,
                result: parsed.result,
            })
        }
        TYPE_TRADE_RESULT => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireTradeResultPayload = decode_msgpack_exact(payload)?;
            context.session()?;
            if parsed.stamp != context.stamp {
                return Err(WireError::StaleResult);
            }
            Ok(WireRequest::TradeResult {
                id: parsed.id,
                result: parsed.result,
            })
        }
        TYPE_UPDATE_PARAMS => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireUpdateParamsPayload = decode_msgpack_exact(payload)?;
            Ok(WireRequest::UpdateParams {
                updates: parsed.updates,
                expected_version: parsed.expected_version,
            })
        }
        TYPE_INVOKE_COMMAND => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireInvokeCommandPayload = decode_msgpack_exact(payload)?;
            Ok(WireRequest::InvokeCommand {
                command: parsed.command,
                args: parsed.args,
                allow_trades: parsed.allow_trades,
            })
        }
        TYPE_STOP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            expect_empty_payload(payload)?;
            Ok(WireRequest::Stop)
        }
        TYPE_FINISH_STOP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            expect_empty_payload(payload)?;
            Ok(WireRequest::FinishStop)
        }
        other => Err(WireError::UnknownMessageType(other)),
    }
}

/// Decodes a [`WireReply`] from validated header fields and payload bytes.
pub fn decode_reply_payload(
    msg_type: u8,
    flags: u8,
    payload: &[u8],
) -> Result<WireReply, WireError> {
    match msg_type {
        TYPE_COMPLETED_EMPTY => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            expect_empty_payload(payload)?;
            Ok(WireReply::Completed { logs: Vec::new() })
        }
        TYPE_COMPLETED_WITH_LOGS => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let logs: Vec<String> = decode_msgpack_exact(payload)?;
            Ok(WireReply::Completed { logs })
        }
        TYPE_READY => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireReadyPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::Ready {
                callbacks: parsed.callbacks,
                indicators: parsed.indicators,
                execution_callbacks: parsed.execution_callbacks,
                param_schema: parsed.param_schema,
                initial_params: parsed.initial_params,
                commands: parsed.commands,
            })
        }
        TYPE_PARAMS_UPDATED => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireParamsUpdatedPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::ParamsUpdated {
                version: parsed.version,
                params: parsed.params,
                logs: parsed.logs,
            })
        }
        TYPE_COMMAND_COMPLETED => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireCommandCompletedPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::CommandCompleted {
                data: parsed.data,
                logs: parsed.logs,
            })
        }
        TYPE_QUERY => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireQueryPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::Query {
                id: parsed.id,
                query: parsed.query,
            })
        }
        TYPE_TRADE => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireTradePayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::Trade {
                id: parsed.id,
                trade: parsed.trade,
                after: parsed.after,
            })
        }
        TYPE_FAILED => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let parsed: WireFailedPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::Failed {
                message: parsed.message,
            })
        }
        other => Err(WireError::UnknownMessageType(other)),
    }
}

fn expect_flags(msg_type: u8, actual: u8, expected: u8) -> Result<(), WireError> {
    if actual != expected {
        return Err(WireError::InvalidFlags {
            msg_type,
            flags: actual,
        });
    }
    Ok(())
}

fn expect_empty_payload(payload: &[u8]) -> Result<(), WireError> {
    if !payload.is_empty() {
        return Err(WireError::InvalidPayload(format!(
            "expected empty payload, got {} bytes",
            payload.len()
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Compact binary hot-path encoders / decoders
// ---------------------------------------------------------------------------

#[inline]
fn put_price(buf: &mut Vec<u8>, price: Price) {
    buf.extend_from_slice(&price.raw().to_le_bytes());
    buf.push(price.precision);
}

#[inline]
fn put_quantity(buf: &mut Vec<u8>, qty: Quantity) {
    buf.extend_from_slice(&qty.raw().to_le_bytes());
    buf.push(qty.precision);
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], WireError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| WireError::InvalidPayload("cursor overflow".to_owned()))?;
        if end > self.bytes.len() {
            return Err(WireError::InvalidPayload(format!(
                "truncated payload: need {len} bytes at offset {}, total {}",
                self.offset,
                self.bytes.len()
            )));
        }
        let slice = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, WireError> {
        Ok(self.take(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, WireError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn read_i128(&mut self) -> Result<i128, WireError> {
        Ok(i128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }

    fn read_u128(&mut self) -> Result<u128, WireError> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }

    fn read_price(&mut self) -> Result<Price, WireError> {
        let raw = self.read_i128()?;
        let precision = self.read_u8()?;
        Price::from_raw_checked(raw, precision)
            .map_err(|e| WireError::InvalidPayload(e.to_string()))
    }

    fn read_quantity(&mut self) -> Result<Quantity, WireError> {
        let raw = self.read_u128()?;
        let precision = self.read_u8()?;
        Quantity::from_raw_checked(raw, precision)
            .map_err(|e| WireError::InvalidPayload(e.to_string()))
    }

    fn finish(self) -> Result<(), WireError> {
        if self.offset != self.bytes.len() {
            return Err(WireError::InvalidPayload(format!(
                "trailing bytes in compact payload: consumed {}, total {}",
                self.offset,
                self.bytes.len()
            )));
        }
        Ok(())
    }
}

fn encode_quote_payload(buf: &mut Vec<u8>, quote: &QuoteTick) {
    buf.reserve(QUOTE_PAYLOAD_BYTES);
    put_price(buf, quote.bid_price);
    put_price(buf, quote.ask_price);
    put_quantity(buf, quote.bid_size);
    put_quantity(buf, quote.ask_size);
    buf.extend_from_slice(&quote.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&quote.ts_init.as_u64().to_le_bytes());
}

fn decode_quote_payload(
    instrument_id: InstrumentId,
    payload: &[u8],
) -> Result<QuoteTick, WireError> {
    if payload.len() != QUOTE_PAYLOAD_BYTES {
        return Err(WireError::InvalidPayload(format!(
            "Quote payload must be {QUOTE_PAYLOAD_BYTES} bytes, got {}",
            payload.len()
        )));
    }
    let mut cur = Cursor::new(payload);
    let bid_price = cur.read_price()?;
    let ask_price = cur.read_price()?;
    let bid_size = cur.read_quantity()?;
    let ask_size = cur.read_quantity()?;
    let ts_event = cur.read_u64()?.into();
    let ts_init = cur.read_u64()?.into();
    cur.finish()?;
    QuoteTick::new_checked(
        instrument_id,
        bid_price,
        ask_price,
        bid_size,
        ask_size,
        ts_event,
        ts_init,
    )
    .map_err(|e| WireError::InvalidPayload(e.to_string()))
}

fn encode_aggressor_side(side: AggressorSide) -> u8 {
    match side {
        AggressorSide::NoAggressor => 0,
        AggressorSide::Buy => 1,
        AggressorSide::Sell => 2,
    }
}

fn decode_aggressor_side(value: u8) -> Result<AggressorSide, WireError> {
    match value {
        0 => Ok(AggressorSide::NoAggressor),
        1 => Ok(AggressorSide::Buy),
        2 => Ok(AggressorSide::Sell),
        other => Err(WireError::InvalidEnumDiscriminant {
            kind: "AggressorSide",
            value: other,
        }),
    }
}

fn encode_trade_payload(buf: &mut Vec<u8>, trade: &TradeTick) -> Result<(), WireError> {
    let trade_id = trade.trade_id.as_str().as_bytes();
    let trade_id_len = u16::try_from(trade_id.len())
        .map_err(|_| WireError::InvalidPayload("trade_id exceeds u16::MAX bytes".to_owned()))?;
    buf.reserve(53 + trade_id.len());
    put_price(buf, trade.price);
    put_quantity(buf, trade.size);
    buf.push(encode_aggressor_side(trade.aggressor_side));
    buf.extend_from_slice(&trade_id_len.to_le_bytes());
    buf.extend_from_slice(trade_id);
    buf.extend_from_slice(&trade.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&trade.ts_init.as_u64().to_le_bytes());
    Ok(())
}

fn decode_trade_payload(
    instrument_id: InstrumentId,
    payload: &[u8],
) -> Result<TradeTick, WireError> {
    let mut cur = Cursor::new(payload);
    let price = cur.read_price()?;
    let size = cur.read_quantity()?;
    let aggressor_side = decode_aggressor_side(cur.read_u8()?)?;
    let trade_id_len = usize::from(cur.read_u16()?);
    let trade_id_bytes = cur.take(trade_id_len)?;
    let trade_id_str = std::str::from_utf8(trade_id_bytes)
        .map_err(|e| WireError::InvalidPayload(format!("trade_id is not UTF-8: {e}")))?;
    let trade_id =
        TradeId::new_checked(trade_id_str).map_err(|e| WireError::InvalidPayload(e.to_string()))?;
    let ts_event = cur.read_u64()?.into();
    let ts_init = cur.read_u64()?.into();
    cur.finish()?;
    TradeTick::new_checked(
        instrument_id,
        price,
        size,
        aggressor_side,
        trade_id,
        ts_event,
        ts_init,
    )
    .map_err(|e| WireError::InvalidPayload(e.to_string()))
}

fn encode_book_action(action: BookAction) -> u8 {
    match action {
        BookAction::Add => 1,
        BookAction::Update => 2,
        BookAction::Delete => 3,
        BookAction::Clear => 4,
    }
}

fn decode_book_action(value: u8) -> Result<BookAction, WireError> {
    match value {
        1 => Ok(BookAction::Add),
        2 => Ok(BookAction::Update),
        3 => Ok(BookAction::Delete),
        4 => Ok(BookAction::Clear),
        other => Err(WireError::InvalidEnumDiscriminant {
            kind: "BookAction",
            value: other,
        }),
    }
}

fn encode_optional_order_side(side: Option<OrderSide>) -> u8 {
    match side {
        None => 0,
        Some(OrderSide::Buy) => 1,
        Some(OrderSide::Sell) => 2,
    }
}

fn decode_optional_order_side(value: u8) -> Result<Option<OrderSide>, WireError> {
    match value {
        0 => Ok(None),
        1 => Ok(Some(OrderSide::Buy)),
        2 => Ok(Some(OrderSide::Sell)),
        other => Err(WireError::InvalidEnumDiscriminant {
            kind: "Option<OrderSide>",
            value: other,
        }),
    }
}

fn encode_book_deltas_payload(
    buf: &mut Vec<u8>,
    deltas: &OrderBookDeltas,
    bound: InstrumentId,
) -> Result<(), WireError> {
    let delta_count = u32::try_from(deltas.deltas.len())
        .map_err(|_| WireError::InvalidPayload("delta_count exceeds u32::MAX".to_owned()))?;
    let total_bytes = BOOK_DELTAS_HEADER_BYTES
        .checked_add(
            deltas
                .deltas
                .len()
                .checked_mul(BOOK_DELTA_BYTES)
                .ok_or_else(|| {
                    WireError::InvalidPayload("BookDeltas byte size overflow".to_owned())
                })?,
        )
        .ok_or_else(|| WireError::InvalidPayload("BookDeltas byte size overflow".to_owned()))?;
    if total_bytes > MAX_WIRE_FRAME_BYTES {
        return Err(WireError::FrameTooLarge {
            length: total_bytes,
        });
    }
    buf.reserve(total_bytes);
    buf.push(deltas.flags);
    buf.extend_from_slice(&deltas.sequence.to_le_bytes());
    buf.extend_from_slice(&deltas.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&deltas.ts_init.as_u64().to_le_bytes());
    buf.extend_from_slice(&delta_count.to_le_bytes());

    for delta in &deltas.deltas {
        if delta.instrument_id != bound {
            return Err(WireError::InstrumentMismatch {
                expected: bound,
                actual: delta.instrument_id,
            });
        }
        buf.push(encode_book_action(delta.action));
        buf.push(encode_optional_order_side(delta.order.side));
        put_price(buf, delta.order.price);
        put_quantity(buf, delta.order.size);
        buf.extend_from_slice(&delta.order.order_id.to_le_bytes());
        buf.push(delta.flags);
        buf.extend_from_slice(&delta.sequence.to_le_bytes());
        buf.extend_from_slice(&delta.ts_event.as_u64().to_le_bytes());
        buf.extend_from_slice(&delta.ts_init.as_u64().to_le_bytes());
    }
    Ok(())
}

fn decode_book_deltas_payload(
    instrument_id: InstrumentId,
    payload: &[u8],
) -> Result<OrderBookDeltas, WireError> {
    if payload.len() < BOOK_DELTAS_HEADER_BYTES {
        return Err(WireError::InvalidPayload(format!(
            "BookDeltas payload shorter than {BOOK_DELTAS_HEADER_BYTES}-byte header: {}",
            payload.len()
        )));
    }
    let mut cur = Cursor::new(payload);
    let flags = cur.read_u8()?;
    let sequence = cur.read_u64()?;
    let ts_event = cur.read_u64()?.into();
    let ts_init = cur.read_u64()?.into();
    let delta_count = cur.read_u32()? as usize;

    let expected_len = delta_count
        .checked_mul(BOOK_DELTA_BYTES)
        .and_then(|n| n.checked_add(BOOK_DELTAS_HEADER_BYTES))
        .ok_or_else(|| WireError::InvalidPayload("BookDeltas length overflow".to_owned()))?;
    if payload.len() != expected_len {
        return Err(WireError::InvalidPayload(format!(
            "BookDeltas payload length {} does not match delta_count {delta_count} (expected {expected_len})",
            payload.len()
        )));
    }

    let mut deltas = Vec::with_capacity(delta_count);
    for _ in 0..delta_count {
        let action = decode_book_action(cur.read_u8()?)?;
        let side = decode_optional_order_side(cur.read_u8()?)?;
        let price = cur.read_price()?;
        let size = cur.read_quantity()?;
        let order_id = cur.read_u64()?;
        let delta_flags = cur.read_u8()?;
        let delta_sequence = cur.read_u64()?;
        let delta_ts_event = cur.read_u64()?.into();
        let delta_ts_init = cur.read_u64()?.into();

        let order = BookOrder::new(side, price, size, order_id);
        let delta = OrderBookDelta::new_checked(
            instrument_id,
            action,
            order,
            delta_flags,
            delta_sequence,
            delta_ts_event,
            delta_ts_init,
        )
        .map_err(|e| WireError::InvalidPayload(e.to_string()))?;
        deltas.push(delta);
    }
    cur.finish()?;

    Ok(OrderBookDeltas {
        instrument_id,
        deltas,
        flags,
        sequence,
        ts_event,
        ts_init,
    })
}

fn encode_bar_payload(buf: &mut Vec<u8>, bar_type_idx: u16, bar: &Bar) {
    buf.reserve(BAR_PAYLOAD_BYTES);
    buf.extend_from_slice(&bar_type_idx.to_le_bytes());
    put_price(buf, bar.open);
    put_price(buf, bar.high);
    put_price(buf, bar.low);
    put_price(buf, bar.close);
    put_quantity(buf, bar.volume);
    buf.extend_from_slice(&bar.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&bar.ts_init.as_u64().to_le_bytes());
}

fn decode_bar_payload(context: &WireContext, payload: &[u8]) -> Result<Bar, WireError> {
    if payload.len() != BAR_PAYLOAD_BYTES {
        return Err(WireError::InvalidPayload(format!(
            "Bar payload must be {BAR_PAYLOAD_BYTES} bytes, got {}",
            payload.len()
        )));
    }
    let mut cur = Cursor::new(payload);
    let bar_type_idx = cur.read_u16()?;
    let bar_type = context.bar_type_at(bar_type_idx)?;
    let open = cur.read_price()?;
    let high = cur.read_price()?;
    let low = cur.read_price()?;
    let close = cur.read_price()?;
    let volume = cur.read_quantity()?;
    let ts_event = cur.read_u64()?.into();
    let ts_init = cur.read_u64()?.into();
    cur.finish()?;
    if open.precision != high.precision
        || high.precision != low.precision
        || low.precision != close.precision
    {
        return Err(WireError::InvalidPayload(format!(
            "Bar OHLC price precisions must match (open={}, high={}, low={}, close={})",
            open.precision, high.precision, low.precision, close.precision
        )));
    }
    Bar::new_checked(bar_type, open, high, low, close, volume, ts_event, ts_init)
        .map_err(|e| WireError::InvalidPayload(e.to_string()))
}

fn maybe_shrink(buf: &mut Vec<u8>) {
    if buf.capacity() > BUFFER_SHRINK_THRESHOLD {
        buf.clear();
        buf.shrink_to(BUFFER_SHRINK_THRESHOLD);
    }
}

// ---------------------------------------------------------------------------
// Synchronous buffered codecs (`velo-runner` strategy-host)
// ---------------------------------------------------------------------------

pub struct SyncWireWriter<W> {
    writer: W,
    buf: Vec<u8>,
    context: WireContext,
}

impl<W: Write> SyncWireWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer,
            buf: Vec::with_capacity(WRITER_INITIAL_CAPACITY),
            context: WireContext::default(),
        }
    }

    pub fn context(&self) -> &WireContext {
        &self.context
    }

    pub fn context_mut(&mut self) -> &mut WireContext {
        &mut self.context
    }

    pub fn write_request(&mut self, request: &WireRequest) -> Result<(), WireError> {
        let encoded = encode_request_frame(&mut self.buf, request, &mut self.context);
        if let Err(err) = encoded {
            maybe_shrink(&mut self.buf);
            return Err(err);
        }
        let res = self
            .writer
            .write_all(&self.buf)
            .and_then(|()| self.writer.flush());
        maybe_shrink(&mut self.buf);
        res.map_err(WireError::from)
    }

    pub fn write_reply(&mut self, reply: &WireReply) -> Result<(), WireError> {
        let encoded = encode_reply_frame(&mut self.buf, reply);
        if let Err(err) = encoded {
            maybe_shrink(&mut self.buf);
            return Err(err);
        }
        let res = self
            .writer
            .write_all(&self.buf)
            .and_then(|()| self.writer.flush());
        maybe_shrink(&mut self.buf);
        res.map_err(WireError::from)
    }

    pub fn into_inner(self) -> W {
        self.writer
    }
}

pub struct SyncWireReader<R> {
    reader: io::BufReader<R>,
    buf: Vec<u8>,
    context: WireContext,
}

impl<R: Read> SyncWireReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader: io::BufReader::with_capacity(READER_BUF_CAPACITY, reader),
            buf: Vec::new(),
            context: WireContext::default(),
        }
    }

    pub fn context(&self) -> &WireContext {
        &self.context
    }

    pub fn context_mut(&mut self) -> &mut WireContext {
        &mut self.context
    }

    fn read_raw_frame(&mut self) -> Result<Option<(u8, u8)>, WireError> {
        let mut header = [0u8; WIRE_HEADER_BYTES];
        loop {
            match self.reader.read(&mut header[..1]) {
                Ok(0) => return Ok(None),
                Ok(_) => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        self.reader.read_exact(&mut header[1..])?;
        let (msg_type, flags, length) = parse_header(header)?;
        self.buf.resize(length, 0);
        if length > 0 {
            self.reader.read_exact(&mut self.buf)?;
        }
        Ok(Some((msg_type, flags)))
    }

    pub fn read_request(&mut self) -> Result<Option<WireRequest>, WireError> {
        let Some((msg_type, flags)) = self.read_raw_frame()? else {
            return Ok(None);
        };
        let decoded = decode_request_payload(msg_type, flags, &self.buf, &mut self.context);
        maybe_shrink(&mut self.buf);
        decoded.map(Some)
    }

    pub fn read_reply(&mut self) -> Result<Option<WireReply>, WireError> {
        let Some((msg_type, flags)) = self.read_raw_frame()? else {
            return Ok(None);
        };
        let decoded = decode_reply_payload(msg_type, flags, &self.buf);
        maybe_shrink(&mut self.buf);
        decoded.map(Some)
    }

    pub fn into_inner(self) -> R {
        self.reader.into_inner()
    }
}

// ---------------------------------------------------------------------------
// Asynchronous buffered codecs (`velod` AsyncHost & SubprocessBacktestStepHandler)
// ---------------------------------------------------------------------------

pub struct AsyncWireWriter<W> {
    writer: W,
    buf: Vec<u8>,
    context: WireContext,
}

impl<W: AsyncWrite + Unpin> AsyncWireWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer,
            buf: Vec::with_capacity(WRITER_INITIAL_CAPACITY),
            context: WireContext::default(),
        }
    }

    pub fn context(&self) -> &WireContext {
        &self.context
    }

    pub fn context_mut(&mut self) -> &mut WireContext {
        &mut self.context
    }

    pub async fn write_request(&mut self, request: &WireRequest) -> Result<(), WireError> {
        let encoded = encode_request_frame(&mut self.buf, request, &mut self.context);
        if let Err(err) = encoded {
            maybe_shrink(&mut self.buf);
            return Err(err);
        }
        let res = async {
            self.writer.write_all(&self.buf).await?;
            self.writer.flush().await
        }
        .await;
        maybe_shrink(&mut self.buf);
        res.map_err(WireError::from)
    }

    pub async fn write_reply(&mut self, reply: &WireReply) -> Result<(), WireError> {
        let encoded = encode_reply_frame(&mut self.buf, reply);
        if let Err(err) = encoded {
            maybe_shrink(&mut self.buf);
            return Err(err);
        }
        let res = async {
            self.writer.write_all(&self.buf).await?;
            self.writer.flush().await
        }
        .await;
        maybe_shrink(&mut self.buf);
        res.map_err(WireError::from)
    }

    pub fn into_inner(self) -> W {
        self.writer
    }
}

pub struct AsyncWireReader<R> {
    reader: tokio::io::BufReader<R>,
    buf: Vec<u8>,
    context: WireContext,
}

impl<R: AsyncRead + Unpin> AsyncWireReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader: tokio::io::BufReader::with_capacity(READER_BUF_CAPACITY, reader),
            buf: Vec::new(),
            context: WireContext::default(),
        }
    }

    pub fn context(&self) -> &WireContext {
        &self.context
    }

    pub fn context_mut(&mut self) -> &mut WireContext {
        &mut self.context
    }

    async fn read_raw_frame(&mut self) -> Result<Option<(u8, u8)>, WireError> {
        let mut header = [0u8; WIRE_HEADER_BYTES];
        if self.reader.read(&mut header[..1]).await? == 0 {
            return Ok(None);
        }
        self.reader.read_exact(&mut header[1..]).await?;
        let (msg_type, flags, length) = parse_header(header)?;
        self.buf.resize(length, 0);
        if length > 0 {
            self.reader.read_exact(&mut self.buf).await?;
        }
        Ok(Some((msg_type, flags)))
    }

    pub async fn read_request(&mut self) -> Result<Option<WireRequest>, WireError> {
        let Some((msg_type, flags)) = self.read_raw_frame().await? else {
            return Ok(None);
        };
        let decoded = decode_request_payload(msg_type, flags, &self.buf, &mut self.context);
        maybe_shrink(&mut self.buf);
        decoded.map(Some)
    }

    pub async fn read_reply(&mut self) -> Result<Option<WireReply>, WireError> {
        let Some((msg_type, flags)) = self.read_raw_frame().await? else {
            return Ok(None);
        };
        let decoded = decode_reply_payload(msg_type, flags, &self.buf);
        maybe_shrink(&mut self.buf);
        decoded.map(Some)
    }

    pub fn into_inner(self) -> R {
        self.reader.into_inner()
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use nautilus_model::{
        data::BarType,
        enums::{LiquiditySide, OrderType, PositionSide, RecordFlag, TimeInForce},
        events::{
            OrderAccepted, OrderCanceled, OrderDenied, OrderFilled, OrderRejected, OrderTriggered,
            PositionChanged, PositionClosed, PositionOpened,
        },
        identifiers::{AccountId, ClientOrderId, PositionId, StrategyId, TraderId, VenueOrderId},
        types::{Currency, Money},
    };
    use rust_decimal::Decimal;
    use serde_json::json;

    use super::*;
    use crate::{
        protocol::CommandError,
        strategy::{StrategyBatchOrder, StrategyTimeInForce},
    };

    fn btc_id() -> InstrumentId {
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
    }

    fn sample_bar_type(step: &str) -> BarType {
        BarType::from_str(&format!("BTC-USD-PERP.HYPERLIQUID-{step}-MID-EXTERNAL")).unwrap()
    }

    #[test]
    fn token_hex_roundtrip_and_validation() {
        let mut token = [0u8; WIRE_TOKEN_BYTES];
        for (i, b) in token.iter_mut().enumerate() {
            *b = (i as u8).wrapping_mul(17).wrapping_add(3);
        }
        let hex = encode_token_hex(&token);
        assert_eq!(hex.len(), 64);
        assert_eq!(decode_token_hex(&hex).unwrap(), token);
        assert_eq!(decode_token_hex(&hex.to_ascii_uppercase()).unwrap(), token);
        assert!(decode_token_hex("abcd").is_err());
        assert!(decode_token_hex(&"z".repeat(64)).is_err());
    }

    #[test]
    fn warmup_control_requires_the_bound_session_and_a_boolean() {
        let mut ctx = WireContext::default();
        let mut frame = Vec::new();
        assert!(encode_request_frame(&mut frame, &WireRequest::Warmup(true), &mut ctx).is_err());
        ctx.install(Session::all(btc_id()), vec![]).unwrap();
        for enabled in [true, false] {
            let request = WireRequest::Warmup(enabled);
            encode_request_frame(&mut frame, &request, &mut ctx).unwrap();
            let decode = |frame: &[u8], ctx: &mut WireContext| {
                decode_request_payload(frame[2], frame[3], &frame[WIRE_HEADER_BYTES..], ctx)
            };
            assert_eq!(decode(&frame, &mut ctx).unwrap(), request);
            frame[WIRE_HEADER_BYTES] = 2;
            assert!(decode(&frame, &mut ctx).is_err());
            frame[WIRE_HEADER_BYTES] = 0;
            *frame.last_mut().unwrap() ^= 1;
            assert!(decode(&frame, &mut ctx).is_err());
        }
    }

    #[test]
    fn quote_frame_is_fixed_94_byte_payload_and_lossless() {
        let mut writer_ctx = WireContext::default();
        let mut reader_ctx = WireContext::default();
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            writer_ctx.install(session, vec![]).unwrap();
        }
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            reader_ctx.install(session, vec![]).unwrap();
        }

        let quote = QuoteTick::new(
            btc_id(),
            Price::from("98765.432109"),
            Price::from("98765.543210"),
            Quantity::from("12.34567890"),
            Quantity::from("0.00000123"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let mut raw = Vec::new();
        encode_request_frame(&mut raw, &WireRequest::Quote(quote), &mut writer_ctx).unwrap();
        assert_eq!(raw.len(), WIRE_HEADER_BYTES + 10 + QUOTE_PAYLOAD_BYTES);
        assert_eq!(raw.len(), 102);
        assert_eq!(raw[0], WIRE_MAGIC);
        assert_eq!(raw[1], WIRE_VERSION);
        assert_eq!(raw[2], TYPE_QUOTE);
        assert_eq!(raw[3], FLAG_COMPACT);
        assert_eq!(
            u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize,
            10 + QUOTE_PAYLOAD_BYTES
        );

        let decoded =
            decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut reader_ctx)
                .unwrap();
        assert_eq!(decoded, WireRequest::Quote(quote));
    }

    #[test]
    fn trade_tick_compact_roundtrip_and_invalid_aggressor_rejected() {
        let mut writer_ctx = WireContext::default();
        let mut reader_ctx = WireContext::default();
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            writer_ctx.install(session, vec![]).unwrap();
        }
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            reader_ctx.install(session, vec![]).unwrap();
        }

        for aggressor in [
            AggressorSide::NoAggressor,
            AggressorSide::Buy,
            AggressorSide::Sell,
        ] {
            let trade = TradeTick::new(
                btc_id(),
                Price::from("44000.20"),
                Quantity::from("0.00400"),
                aggressor,
                TradeId::new("9007199254740993"),
                1_765_000_000_000_000_001u64.into(),
                1_765_000_000_000_000_002u64.into(),
            );
            let mut raw = Vec::new();
            encode_request_frame(&mut raw, &WireRequest::TradeTick(trade), &mut writer_ctx)
                .unwrap();
            let decoded =
                decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut reader_ctx)
                    .unwrap();
            assert_eq!(decoded, WireRequest::TradeTick(trade));

            // Corrupt aggressor_side byte (offset 17+17 = 34 inside payload).
            raw[WIRE_HEADER_BYTES + 36] = 99;
            let err =
                decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut reader_ctx)
                    .unwrap_err();
            assert!(matches!(
                err,
                WireError::InvalidEnumDiscriminant {
                    kind: "AggressorSide",
                    value: 99
                }
            ));
        }
    }

    #[test]
    fn book_deltas_fixed_69_bytes_per_delta_and_invalid_discriminants_rejected() {
        let mut writer_ctx = WireContext::default();
        let mut reader_ctx = WireContext::default();
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            writer_ctx.install(session, vec![]).unwrap();
        }
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            reader_ctx.install(session, vec![]).unwrap();
        }

        let deltas = OrderBookDeltas::new(
            btc_id(),
            vec![
                OrderBookDelta::clear(btc_id(), 10, 100u64.into(), 101u64.into()),
                OrderBookDelta::new(
                    btc_id(),
                    BookAction::Add,
                    BookOrder::new(
                        OrderSide::Buy,
                        Price::from("50000.5"),
                        Quantity::from("1.250"),
                        1001,
                    ),
                    RecordFlag::F_SNAPSHOT as u8,
                    11,
                    102u64.into(),
                    103u64.into(),
                ),
                OrderBookDelta::new(
                    btc_id(),
                    BookAction::Update,
                    BookOrder::new(
                        OrderSide::Sell,
                        Price::from("50001.0"),
                        Quantity::from("2.500"),
                        1002,
                    ),
                    0,
                    12,
                    104u64.into(),
                    105u64.into(),
                ),
                OrderBookDelta::new(
                    btc_id(),
                    BookAction::Delete,
                    BookOrder::new(
                        OrderSide::Buy,
                        Price::from("49999.0"),
                        Quantity::from("0.000"),
                        1003,
                    ),
                    RecordFlag::F_LAST as u8,
                    13,
                    106u64.into(),
                    107u64.into(),
                ),
            ],
        );

        let mut raw = Vec::new();
        encode_request_frame(
            &mut raw,
            &WireRequest::BookDeltas(Box::new(deltas.clone())),
            &mut writer_ctx,
        )
        .unwrap();
        let expected_payload_len = 10 + BOOK_DELTAS_HEADER_BYTES + 4 * BOOK_DELTA_BYTES;
        assert_eq!(raw.len(), WIRE_HEADER_BYTES + expected_payload_len);

        let decoded =
            decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut reader_ctx)
                .unwrap();
        assert_eq!(decoded, WireRequest::BookDeltas(Box::new(deltas)));

        // Corrupt first delta's action byte.
        let mut bad_action = raw.clone();
        bad_action[WIRE_HEADER_BYTES + 2 + BOOK_DELTAS_HEADER_BYTES] = 77;
        assert!(matches!(
            decode_request_payload(
                bad_action[2],
                bad_action[3],
                &bad_action[WIRE_HEADER_BYTES..],
                &mut reader_ctx,
            ),
            Err(WireError::InvalidEnumDiscriminant {
                kind: "BookAction",
                value: 77
            })
        ));

        // Corrupt first delta's side byte.
        let mut bad_side = raw.clone();
        bad_side[WIRE_HEADER_BYTES + 2 + BOOK_DELTAS_HEADER_BYTES + 1] = 3;
        assert!(matches!(
            decode_request_payload(
                bad_side[2],
                bad_side[3],
                &bad_side[WIRE_HEADER_BYTES..],
                &mut reader_ctx,
            ),
            Err(WireError::InvalidEnumDiscriminant {
                kind: "Option<OrderSide>",
                value: 3
            })
        ));
    }

    #[test]
    fn bar_compact_roundtrip_and_oob_bar_type_idx_rejected() {
        let bt1 = sample_bar_type("1-MINUTE");
        let bt5 = sample_bar_type("5-MINUTE");
        let mut indicator_bars = BTreeMap::new();
        indicator_bars.insert("1m".into(), bt1);
        indicator_bars.insert("5m".into(), bt5);
        let table = build_bar_type_table(Some(bt1), &indicator_bars);
        assert_eq!(table, vec![bt1, bt5]);

        let mut writer_ctx = WireContext::default();
        let mut reader_ctx = WireContext::default();

        let start = WireRequest::Start {
            session: Session::all(btc_id()),
            bar_type: Some(bt1),
            indicator_bars,
            bar_type_table: table,
            initial_params: BTreeMap::new(),
        };
        let mut raw_start = Vec::new();
        encode_request_frame(&mut raw_start, &start, &mut writer_ctx).unwrap();
        let decoded_start = decode_request_payload(
            raw_start[2],
            raw_start[3],
            &raw_start[WIRE_HEADER_BYTES..],
            &mut reader_ctx,
        )
        .unwrap();
        assert_eq!(decoded_start, start);

        let bar = Bar::new(
            bt5,
            Price::from("50000.0"),
            Price::from("50200.5"),
            Price::from("49950.0"),
            Price::from("50100.2"),
            Quantity::from("123.456"),
            200u64.into(),
            201u64.into(),
        );
        let mut raw_bar = Vec::new();
        encode_request_frame(&mut raw_bar, &WireRequest::Bar(bar), &mut writer_ctx).unwrap();
        assert_eq!(raw_bar.len(), WIRE_HEADER_BYTES + 8 + BAR_PAYLOAD_BYTES);
        assert_eq!(
            u16::from_le_bytes(
                raw_bar[WIRE_HEADER_BYTES..WIRE_HEADER_BYTES + 2]
                    .try_into()
                    .unwrap()
            ),
            1
        );

        let decoded_bar = decode_request_payload(
            raw_bar[2],
            raw_bar[3],
            &raw_bar[WIRE_HEADER_BYTES..],
            &mut reader_ctx,
        )
        .unwrap();
        assert_eq!(decoded_bar, WireRequest::Bar(bar));

        // Out-of-bounds bar_type_idx must return InvalidBarTypeIndex.
        raw_bar[WIRE_HEADER_BYTES..WIRE_HEADER_BYTES + 2].copy_from_slice(&99u16.to_le_bytes());
        assert!(matches!(
            decode_request_payload(
                raw_bar[2],
                raw_bar[3],
                &raw_bar[WIRE_HEADER_BYTES..],
                &mut reader_ctx,
            ),
            Err(WireError::InvalidBarTypeIndex {
                index: 99,
                table_len: 2
            })
        ));
    }

    #[test]
    fn completed_empty_stop_and_finish_stop_are_8_byte_frames() {
        let mut raw = Vec::new();
        encode_reply_frame(&mut raw, &WireReply::Completed { logs: Vec::new() }).unwrap();
        assert_eq!(raw.len(), WIRE_HEADER_BYTES);
        assert_eq!(raw[2], TYPE_COMPLETED_EMPTY);
        assert_eq!(raw[3], FLAG_COMPACT);
        assert_eq!(u32::from_le_bytes(raw[4..8].try_into().unwrap()), 0);
        assert_eq!(
            decode_reply_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..]).unwrap(),
            WireReply::Completed { logs: Vec::new() }
        );

        let mut ctx = WireContext::default();
        for (req, expected_type) in [
            (WireRequest::Stop, TYPE_STOP),
            (WireRequest::FinishStop, TYPE_FINISH_STOP),
        ] {
            encode_request_frame(&mut raw, &req, &mut ctx).unwrap();
            assert_eq!(raw.len(), WIRE_HEADER_BYTES);
            assert_eq!(raw[2], expected_type);
            assert_eq!(
                decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut ctx)
                    .unwrap(),
                req
            );
        }
    }

    #[test]
    fn all_execution_event_variants_roundtrip_via_msgpack_named() {
        let trader_id = TraderId::from("TRADER-001");
        let strategy_id = StrategyId::from("VELO-STRAT-1");
        let instrument_id = btc_id();
        let account_id = AccountId::from("HYPERLIQUID-001");
        let client_order_id = ClientOrderId::from("O-2026-0001");
        let venue_order_id = VenueOrderId::from("V-9007199254740993");
        let position_id = PositionId::from("POS-1");
        let usdc = Currency::USD();
        let event_id = Default::default();
        let ts = 1_765_000_000_000_000_000u64.into();

        let variants: Vec<StrategyExecutionEvent> = vec![
            StrategyExecutionEvent::OrderAccepted(OrderAccepted::new(
                trader_id,
                strategy_id,
                instrument_id,
                client_order_id,
                venue_order_id,
                account_id,
                event_id,
                ts,
                ts,
                false,
            )),
            StrategyExecutionEvent::OrderCanceled(OrderCanceled::new(
                trader_id,
                strategy_id,
                instrument_id,
                client_order_id,
                event_id,
                ts,
                ts,
                false,
                Some(venue_order_id),
                Some(account_id),
                None,
            )),
            StrategyExecutionEvent::OrderDenied(OrderDenied::new(
                trader_id,
                strategy_id,
                instrument_id,
                client_order_id,
                "risk limit exceeded".into(),
                event_id,
                ts,
                ts,
            )),
            StrategyExecutionEvent::OrderFilled(OrderFilled::new(
                trader_id,
                strategy_id,
                instrument_id,
                client_order_id,
                venue_order_id,
                account_id,
                TradeId::new("T-1"),
                OrderSide::Buy,
                OrderType::Limit,
                Quantity::from("0.25"),
                Price::from("50000.5"),
                usdc,
                LiquiditySide::Maker,
                event_id,
                ts,
                ts,
                false,
                Some(position_id),
                Some(Money::new(1.25, usdc)),
                None,
            )),
            StrategyExecutionEvent::OrderRejected(OrderRejected::new(
                trader_id,
                strategy_id,
                instrument_id,
                client_order_id,
                account_id,
                "post-only crossed".into(),
                event_id,
                ts,
                ts,
                false,
                true,
            )),
            StrategyExecutionEvent::OrderTriggered(OrderTriggered::new(
                trader_id,
                strategy_id,
                instrument_id,
                client_order_id,
                event_id,
                ts,
                ts,
                false,
                Some(venue_order_id),
                Some(account_id),
            )),
            StrategyExecutionEvent::PositionOpened(PositionOpened {
                trader_id,
                strategy_id,
                instrument_id,
                position_id,
                account_id,
                opening_order_id: client_order_id,
                entry: OrderSide::Buy,
                side: PositionSide::Long,
                signed_qty: Decimal::from_str("0.25").unwrap(),
                quantity: Quantity::from("0.25"),
                last_qty: Quantity::from("0.25"),
                last_px: Price::from("50000.5"),
                currency: usdc,
                avg_px_open: Decimal::from_str("50000.5").unwrap(),
                realized_pnl: None,
                event_id,
                ts_event: ts,
                ts_init: ts,
            }),
            StrategyExecutionEvent::PositionChanged(PositionChanged {
                trader_id,
                strategy_id,
                instrument_id,
                position_id,
                account_id,
                opening_order_id: client_order_id,
                entry: OrderSide::Buy,
                side: PositionSide::Long,
                signed_qty: Decimal::from_str("0.50").unwrap(),
                quantity: Quantity::from("0.50"),
                peak_quantity: Quantity::from("0.50"),
                last_qty: Quantity::from("0.25"),
                last_px: Price::from("50100.0"),
                currency: usdc,
                avg_px_open: Decimal::from_str("50050.25").unwrap(),
                avg_px_close: None,
                realized_return: 0.0,
                unrealized_pnl: Money::new(24.88, usdc),
                realized_pnl: Some(Money::new(0.0, usdc)),
                event_id,
                ts_opened: ts,
                ts_event: ts,
                ts_init: ts,
            }),
            StrategyExecutionEvent::PositionClosed(PositionClosed {
                trader_id,
                strategy_id,
                instrument_id,
                position_id,
                account_id,
                opening_order_id: client_order_id,
                closing_order_id: Some(ClientOrderId::from("O-2026-0002")),
                entry: OrderSide::Buy,
                side: PositionSide::Flat,
                signed_qty: Decimal::ZERO,
                quantity: Quantity::from("0.00"),
                peak_quantity: Quantity::from("0.50"),
                last_qty: Quantity::from("0.50"),
                last_px: Price::from("50200.0"),
                currency: usdc,
                avg_px_open: Decimal::from_str("50050.25").unwrap(),
                avg_px_close: Some(Decimal::from_str("50200.0").unwrap()),
                realized_return: 0.003,
                unrealized_pnl: Money::new(0.0, usdc),
                realized_pnl: Some(Money::new(74.88, usdc)),
                event_id,
                ts_opened: ts,
                ts_closed: Some(ts),
                duration: Default::default(),
                ts_event: ts,
                ts_init: ts,
            }),
        ];

        assert_eq!(variants.len(), 9);
        let mut ctx = WireContext::default();
        let mut raw = Vec::new();
        for ev in variants {
            let req = WireRequest::Execution(Box::new(ev));
            encode_request_frame(&mut raw, &req, &mut ctx).unwrap();
            assert_eq!(raw[3], FLAG_MSGPACK);
            let decoded =
                decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut ctx)
                    .unwrap();
            assert_eq!(decoded, req);
        }
    }

    #[test]
    fn all_query_trade_and_result_variants_roundtrip_via_msgpack_named() {
        let queries = vec![
            StrategyQuery::Quote {
                instrument_id: btc_id(),
            },
            StrategyQuery::Instrument {
                instrument_id: btc_id(),
            },
            StrategyQuery::Instruments { page: Some(2) },
            StrategyQuery::Balance {
                instrument: Some("BTC".into()),
            },
            StrategyQuery::Positions { instrument: None },
            StrategyQuery::Orders {
                instrument: Some("BTC".into()),
            },
            StrategyQuery::Order {
                id: "9007199254740993".into(),
                instrument: Some("BTC".into()),
            },
            StrategyQuery::History { instrument: None },
            StrategyQuery::Fills {
                instrument: Some("BTC".into()),
                from_ms: Some(1_700_000_000_000),
                to_ms: Some(1_700_000_100_000),
            },
            StrategyQuery::Funding {
                instrument_id: btc_id(),
                from_ms: None,
                to_ms: Some(1_700_000_100_000),
            },
            StrategyQuery::Leverage {
                instrument_id: btc_id(),
            },
            StrategyQuery::Twap {
                instrument_id: btc_id(),
            },
            StrategyQuery::Status,
            StrategyQuery::Pending,
            StrategyQuery::Risk,
        ];
        assert_eq!(queries.len(), 15);

        let mut raw = Vec::new();
        for (idx, query) in queries.into_iter().enumerate() {
            let reply = WireReply::Query {
                id: idx as u32 + 1,
                query,
            };
            encode_reply_frame(&mut raw, &reply).unwrap();
            assert_eq!(raw[3], FLAG_MSGPACK);
            assert_eq!(
                decode_reply_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..]).unwrap(),
                reply
            );
        }

        let trades = vec![
            StrategyTrade::Market {
                instrument_id: btc_id(),
                side: OrderSide::Buy,
                amount: "0.1".into(),
                slippage_bps: Some(15),
                sl: Some("49000".into()),
                tp: Some("52000".into()),
                reduce_only: false,
            },
            StrategyTrade::Limit {
                instrument_id: btc_id(),
                side: OrderSide::Sell,
                amount: "0.2".into(),
                price: "51000.5".into(),
                tif: Some(StrategyTimeInForce::Alo),
                sl: None,
                tp: Some("48000".into()),
                reduce_only: true,
            },
            StrategyTrade::Stop {
                instrument_id: btc_id(),
                side: OrderSide::Sell,
                amount: Some("0.5".into()),
                trigger: "48500".into(),
                limit_price: Some("48450".into()),
                reduce_only: true,
            },
            StrategyTrade::Take {
                instrument_id: btc_id(),
                side: OrderSide::Sell,
                amount: "0.5".into(),
                trigger: "52500".into(),
                limit_price: None,
                reduce_only: true,
            },
            StrategyTrade::Scale {
                instrument_id: btc_id(),
                side: OrderSide::Buy,
                amount: "1.0".into(),
                slices: 5,
                from: "49000".into(),
                to: "50000".into(),
                cubic: Some("1.5".into()),
                reduce_only: false,
            },
            StrategyTrade::Twap {
                instrument_id: btc_id(),
                side: OrderSide::Buy,
                amount: "2.0".into(),
                minutes: 30,
                randomize: true,
                reduce_only: false,
            },
            StrategyTrade::Trailing {
                instrument_id: btc_id(),
                side: OrderSide::Sell,
                amount: "0.3".into(),
                distance: "250".into(),
                activation_price: Some("51000".into()),
                reduce_only: true,
            },
            StrategyTrade::Cancel {
                instrument_id: btc_id(),
                order_id: "O-123".into(),
            },
            StrategyTrade::Amend {
                instrument_id: btc_id(),
                order_id: "O-123".into(),
                price: Some("50100".into()),
                amount: Some("0.25".into()),
            },
            StrategyTrade::CancelAll {
                instrument_id: btc_id(),
            },
            StrategyTrade::CancelTwap {
                instrument_id: btc_id(),
                twap_id: "TWAP-9".into(),
            },
            StrategyTrade::Close {
                instrument_id: btc_id(),
                amount: Some("0.5".into()),
            },
            StrategyTrade::Protect {
                instrument_id: btc_id(),
                amount: None,
                sl: "48000".into(),
                tp: "53000".into(),
            },
            StrategyTrade::Batch {
                instrument_id: btc_id(),
                orders: vec![
                    StrategyBatchOrder::Market {
                        side: OrderSide::Buy,
                        amount: "0.1".into(),
                        slippage_bps: Some(10),
                        reduce_only: false,
                    },
                    StrategyBatchOrder::Limit {
                        side: OrderSide::Sell,
                        amount: "0.2".into(),
                        price: "50500".into(),
                        tif: Some(StrategyTimeInForce::Gtc),
                        reduce_only: true,
                    },
                    StrategyBatchOrder::Stop {
                        side: OrderSide::Sell,
                        amount: "0.3".into(),
                        trigger: "48000".into(),
                        limit_price: Some("47950".into()),
                        reduce_only: true,
                    },
                    StrategyBatchOrder::Take {
                        side: OrderSide::Buy,
                        amount: "0.4".into(),
                        trigger: "47000".into(),
                        limit_price: None,
                        reduce_only: false,
                    },
                ],
            },
        ];
        assert_eq!(trades.len(), 14);

        for (idx, trade) in trades.into_iter().enumerate() {
            let reply = WireReply::Trade {
                id: idx as u32 + 1,
                trade,
                after: (idx > 0).then_some(idx as u32),
            };
            encode_reply_frame(&mut raw, &reply).unwrap();
            assert_eq!(raw[3], FLAG_MSGPACK);
            assert_eq!(
                decode_reply_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..]).unwrap(),
                reply
            );
        }

        let mut ctx = WireContext::default();
        ctx.install(Session::all(btc_id()), vec![]).unwrap();
        let query_results = vec![
            StrategyQueryResult::Ok {
                data: json!({
                    "nested": [{"id": 9007199254740993i64, "px": "50000.5", "ok": true, "nil": null}],
                    "tif": TimeInForce::Gtc.to_string(),
                }),
            },
            StrategyQueryResult::Error {
                error: CommandError {
                    code: "query_failed".into(),
                    message: "not found".into(),
                    offset: Some(12),
                },
            },
        ];
        for (idx, result) in query_results.into_iter().enumerate() {
            let req = WireRequest::QueryResult {
                id: idx as u32 + 1,
                result,
            };
            encode_request_frame(&mut raw, &req, &mut ctx).unwrap();
            assert_eq!(
                decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut ctx)
                    .unwrap(),
                req
            );
        }

        let trade_results = vec![
            StrategyTradeResult::Ok {
                data: json!({"simulated": true, "filled": 1, "ids": ["O-1", "O-2"]}),
                dependency_succeeded: true,
            },
            StrategyTradeResult::Error {
                error: CommandError {
                    code: "risk_rejected".into(),
                    message: "order notional limit exceeded".into(),
                    offset: None,
                },
            },
        ];
        for (idx, result) in trade_results.into_iter().enumerate() {
            let req = WireRequest::TradeResult {
                id: idx as u32 + 1,
                result,
            };
            encode_request_frame(&mut raw, &req, &mut ctx).unwrap();
            assert_eq!(
                decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut ctx)
                    .unwrap(),
                req
            );
        }

        // Ready, CompletedWithLogs, Failed
        for reply in [
            WireReply::Ready {
                callbacks: StrategyMarketCallbacks {
                    quote: true,
                    trade: true,
                    book_deltas: true,
                    bar: true,
                },
                indicators: StrategyIndicatorSubscriptions {
                    inputs: StrategyMarketCallbacks {
                        quote: false,
                        trade: true,
                        book_deltas: false,
                        bar: true,
                    },
                    timeframes: vec!["1m".into(), "5m".into()],
                },
                execution_callbacks: true,
                param_schema: BTreeMap::new(),
                initial_params: BTreeMap::new(),
                commands: Vec::new(),
            },
            WireReply::Completed {
                logs: vec!["line 1".into(), "line 2".into()],
            },
            WireReply::Failed {
                message: "boom".into(),
            },
        ] {
            encode_reply_frame(&mut raw, &reply).unwrap();
            assert_eq!(raw[3], FLAG_MSGPACK);
            assert_eq!(
                decode_reply_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..]).unwrap(),
                reply
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn large_book_deltas_and_query_result_over_128kib_roundtrip() {
        let delta_count = 2_500usize; // 29 + 2500 * 69 = 172,529 bytes (> 128 KiB)
        let mut deltas_vec = Vec::with_capacity(delta_count);
        for i in 0..delta_count {
            deltas_vec.push(OrderBookDelta::new(
                btc_id(),
                BookAction::Add,
                BookOrder::new(
                    if i % 2 == 0 {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    },
                    Price::from("50000.5"),
                    Quantity::from("1.000"),
                    i as u64 + 1,
                ),
                0,
                i as u64,
                1_000u64.into(),
                1_001u64.into(),
            ));
        }
        let big_deltas = OrderBookDeltas::new(btc_id(), deltas_vec);
        let big_query_result = StrategyQueryResult::Ok {
            data: json!({
                "blob": "x".repeat(160 * 1024),
                "count": 160 * 1024
            }),
        };

        // 1. Sync writer/reader roundtrip (using an in-memory Vec buffer)
        let mut wire_bytes = Vec::new();
        {
            let mut writer = SyncWireWriter::new(&mut wire_bytes);
            writer
                .write_request(&WireRequest::Start {
                    session: Session::all(btc_id()),
                    bar_type: None,
                    indicator_bars: BTreeMap::new(),
                    bar_type_table: vec![],
                    initial_params: BTreeMap::new(),
                })
                .unwrap();
            writer
                .write_request(&WireRequest::BookDeltas(Box::new(big_deltas.clone())))
                .unwrap();
            assert!(writer.buf.capacity() <= BUFFER_SHRINK_THRESHOLD);
            writer
                .write_request(&WireRequest::QueryResult {
                    id: 7,
                    result: big_query_result.clone(),
                })
                .unwrap();
            assert!(writer.buf.capacity() <= BUFFER_SHRINK_THRESHOLD);
        }
        assert!(wire_bytes.len() > 300 * 1024);
        let mut sync_reader = SyncWireReader::new(&wire_bytes[..]);
        assert!(matches!(
            sync_reader.read_request().unwrap(),
            Some(WireRequest::Start { .. })
        ));
        assert_eq!(
            sync_reader.read_request().unwrap(),
            Some(WireRequest::BookDeltas(Box::new(big_deltas.clone())))
        );
        assert_eq!(
            sync_reader.read_request().unwrap(),
            Some(WireRequest::QueryResult {
                id: 7,
                result: big_query_result.clone(),
            })
        );
        assert_eq!(sync_reader.read_request().unwrap(), None);

        // 2. Async writer/reader roundtrip over tokio::io::duplex
        let (client, server) = tokio::io::duplex(256 * 1024);
        let write_task = tokio::spawn({
            let big_deltas = big_deltas.clone();
            let big_query_result = big_query_result.clone();
            async move {
                let mut writer = AsyncWireWriter::new(client);
                writer
                    .write_request(&WireRequest::Start {
                        session: Session::all(btc_id()),
                        bar_type: None,
                        indicator_bars: BTreeMap::new(),
                        bar_type_table: vec![],
                        initial_params: BTreeMap::new(),
                    })
                    .await
                    .unwrap();
                writer
                    .write_request(&WireRequest::BookDeltas(Box::new(big_deltas)))
                    .await
                    .unwrap();
                writer
                    .write_request(&WireRequest::QueryResult {
                        id: 9,
                        result: big_query_result,
                    })
                    .await
                    .unwrap();
            }
        });

        let mut reader = AsyncWireReader::new(server);
        assert!(matches!(
            reader.read_request().await.unwrap(),
            Some(WireRequest::Start { .. })
        ));
        assert_eq!(
            reader.read_request().await.unwrap(),
            Some(WireRequest::BookDeltas(Box::new(big_deltas)))
        );
        assert_eq!(
            reader.read_request().await.unwrap(),
            Some(WireRequest::QueryResult {
                id: 9,
                result: big_query_result,
            })
        );
        assert_eq!(reader.read_request().await.unwrap(), None);
        write_task.await.unwrap();
    }

    #[test]
    fn oversized_start_does_not_mutate_encoder_context() {
        let existing_id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let existing_bt =
            BarType::from_str("ETH-USD-PERP.HYPERLIQUID-1-MINUTE-MID-EXTERNAL").unwrap();
        let mut ctx = WireContext::default();
        {
            let mut session = Session::all(existing_id);
            session.session_id = 1;
            ctx.install(session, vec![existing_bt]).unwrap();
        }
        let before = ctx.clone();

        // Construct an oversized Start (> 4 MiB) via huge indicator_bars keys.
        let bt = sample_bar_type("1-MINUTE");
        let mut indicator_bars = BTreeMap::new();
        indicator_bars.insert("k".repeat(MAX_WIRE_FRAME_BYTES + 128), bt);
        let req = WireRequest::Start {
            session: Session::all(btc_id()),
            bar_type: Some(bt),
            indicator_bars,
            bar_type_table: vec![bt],
            initial_params: BTreeMap::new(),
        };

        let mut buf = Vec::new();
        let err = encode_request_frame(&mut buf, &req, &mut ctx).unwrap_err();
        assert!(matches!(err, WireError::FrameTooLarge { .. }));
        assert_eq!(
            ctx, before,
            "rejected oversized Start must not mutate WireContext"
        );
    }

    #[test]
    fn invalid_or_foreign_bar_type_table_rejected_without_mutating_decoder_context() {
        let bt1 = sample_bar_type("1-MINUTE");
        let bt5 = sample_bar_type("5-MINUTE");
        let foreign_bt =
            BarType::from_str("ETH-USD-PERP.HYPERLIQUID-1-MINUTE-MID-EXTERNAL").unwrap();

        let existing_id = InstrumentId::from("SOL-USD-PERP.HYPERLIQUID");
        let mut reader_ctx = WireContext::default();
        {
            let mut session = Session::all(existing_id);
            session.session_id = 1;
            reader_ctx.install(session, vec![]).unwrap();
        }
        let before = reader_ctx.clone();

        // 1. Mismatched bar_type_table (wrong order relative to build_bar_type_table).
        let mut indicator_bars = BTreeMap::new();
        indicator_bars.insert("5m".into(), bt5);
        let wrong_order = WireStartPayload {
            session: Session::all(btc_id()),
            bar_type: Some(bt1),
            indicator_bars: indicator_bars.clone(),
            bar_type_table: vec![bt5, bt1],
            initial_params: BTreeMap::new(),
        };
        let payload = rmp_serde::to_vec_named(&wrong_order).unwrap();
        let err = decode_request_payload(TYPE_START, FLAG_MSGPACK, &payload, &mut reader_ctx)
            .unwrap_err();
        assert!(matches!(err, WireError::InvalidPayload(_)));
        assert_eq!(reader_ctx, before);

        // 2. Missing entry in bar_type_table.
        let missing_entry = WireStartPayload {
            session: Session::all(btc_id()),
            bar_type: Some(bt1),
            indicator_bars,
            bar_type_table: vec![bt1],
            initial_params: BTreeMap::new(),
        };
        let payload = rmp_serde::to_vec_named(&missing_entry).unwrap();
        let err = decode_request_payload(TYPE_START, FLAG_MSGPACK, &payload, &mut reader_ctx)
            .unwrap_err();
        assert!(matches!(err, WireError::InvalidPayload(_)));
        assert_eq!(reader_ctx, before);

        // 3. Foreign-instrument BarType in bar_type_table.
        let mut foreign_bars = BTreeMap::new();
        foreign_bars.insert("1m".into(), foreign_bt);
        let foreign_start = WireStartPayload {
            session: Session::all(btc_id()),
            bar_type: None,
            indicator_bars: foreign_bars,
            bar_type_table: vec![foreign_bt],
            initial_params: BTreeMap::new(),
        };
        let payload = rmp_serde::to_vec_named(&foreign_start).unwrap();
        let err = decode_request_payload(TYPE_START, FLAG_MSGPACK, &payload, &mut reader_ctx)
            .unwrap_err();
        assert!(matches!(err, WireError::InstrumentMismatch { .. }));
        assert_eq!(reader_ctx, before);
    }

    #[test]
    fn bar_mixed_ohlc_precision_rejected_without_panicking() {
        let bt = sample_bar_type("1-MINUTE");
        let mut writer_ctx = WireContext::default();
        let mut reader_ctx = WireContext::default();
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            writer_ctx.install(session, vec![bt]).unwrap();
        }
        {
            let mut session = Session::all(btc_id());
            session.session_id = 1;
            reader_ctx.install(session, vec![bt]).unwrap();
        }

        let bar = Bar::new(
            bt,
            Price::from("50000.0"),
            Price::from("50200.5"),
            Price::from("49950.0"),
            Price::from("50100.2"),
            Quantity::from("12.34"),
            200u64.into(),
            201u64.into(),
        );
        let mut raw = Vec::new();
        encode_request_frame(&mut raw, &WireRequest::Bar(bar), &mut writer_ctx).unwrap();

        // Corrupt `high.precision` byte: header(8) + bar_type_idx(2) + open(17) + high.raw(16) = 43.
        raw[WIRE_HEADER_BYTES + 2 + 17 + 16] = 2;
        let err =
            decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut reader_ctx)
                .unwrap_err();
        assert!(
            matches!(err, WireError::InvalidPayload(ref msg) if msg.contains("precisions must match")),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn msgpack_control_frames_reject_trailing_bytes() {
        let mut ctx = WireContext::default();
        let mut raw = Vec::new();

        // Request: Start with 1 trailing byte
        let start = WireRequest::Start {
            session: Session::all(btc_id()),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: vec![],
            initial_params: BTreeMap::new(),
        };
        encode_request_frame(&mut raw, &start, &mut ctx).unwrap();
        raw.push(0x00);
        let mut decode_ctx = WireContext::default();
        let err =
            decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut decode_ctx)
                .unwrap_err();
        assert!(
            matches!(err, WireError::InvalidPayload(ref msg) if msg.contains("trailing bytes"))
        );
        assert_eq!(decode_ctx.session, None);

        // Request: QueryResult with trailing bytes
        let qres = WireRequest::QueryResult {
            id: 1,
            result: StrategyQueryResult::Ok {
                data: json!({"ok": true}),
            },
        };
        encode_request_frame(&mut raw, &qres, &mut ctx).unwrap();
        raw.extend_from_slice(&[0x01, 0x02]);
        let err =
            decode_request_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..], &mut decode_ctx)
                .unwrap_err();
        assert!(
            matches!(err, WireError::InvalidPayload(ref msg) if msg.contains("trailing bytes"))
        );

        // Reply: Failed with trailing byte
        encode_reply_frame(
            &mut raw,
            &WireReply::Failed {
                message: "boom".into(),
            },
        )
        .unwrap();
        raw.push(0xFF);
        let err = decode_reply_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..]).unwrap_err();
        assert!(
            matches!(err, WireError::InvalidPayload(ref msg) if msg.contains("trailing bytes"))
        );

        // Reply: CompletedWithLogs with trailing byte
        encode_reply_frame(
            &mut raw,
            &WireReply::Completed {
                logs: vec!["hi".into()],
            },
        )
        .unwrap();
        raw.push(0x42);
        let err = decode_reply_payload(raw[2], raw[3], &raw[WIRE_HEADER_BYTES..]).unwrap_err();
        assert!(
            matches!(err, WireError::InvalidPayload(ref msg) if msg.contains("trailing bytes"))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn truncated_headers_and_bodies_return_unexpected_eof() {
        let mut valid_frame = Vec::new();
        encode_reply_frame(
            &mut valid_frame,
            &WireReply::Failed {
                message: "hello world".into(),
            },
        )
        .unwrap();
        assert!(valid_frame.len() > WIRE_HEADER_BYTES + 4);

        // Truncated header (1..7 bytes) and truncated body (header + partial payload)
        for cut in [1usize, 3, 7, WIRE_HEADER_BYTES, valid_frame.len() - 1] {
            let slice = &valid_frame[..cut];

            let mut sync_reader = SyncWireReader::new(slice);
            let sync_err = sync_reader.read_reply().unwrap_err();
            assert!(
                matches!(sync_err, WireError::Io(ref e) if e.kind() == io::ErrorKind::UnexpectedEof),
                "sync cut={cut}: got {sync_err:?}"
            );

            let mut async_reader = AsyncWireReader::new(slice);
            let async_err = async_reader.read_reply().await.unwrap_err();
            assert!(
                matches!(async_err, WireError::Io(ref e) if e.kind() == io::ErrorKind::UnexpectedEof),
                "async cut={cut}: got {async_err:?}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn max_wire_frame_bytes_boundary_accepts_exact_limit_and_rejects_limit_plus_one() {
        // Measure MessagePack overhead for WireReply::Failed { message } with a 4-byte str32 header
        // (strings >= 65536 bytes always use str32 = 5-byte prefix: 0xdb + 4-byte len).
        let probe_len = 70_000usize;
        let mut probe_buf = Vec::new();
        encode_reply_frame(
            &mut probe_buf,
            &WireReply::Failed {
                message: "a".repeat(probe_len),
            },
        )
        .unwrap();
        let overhead = (probe_buf.len() - WIRE_HEADER_BYTES) - probe_len;

        // 1. Exact MAX_WIRE_FRAME_BYTES payload must succeed (both encode and decode).
        let exact_msg = "x".repeat(MAX_WIRE_FRAME_BYTES - overhead);
        let exact_reply = WireReply::Failed { message: exact_msg };
        let mut exact_buf = Vec::new();
        encode_reply_frame(&mut exact_buf, &exact_reply).unwrap();
        assert_eq!(exact_buf.len() - WIRE_HEADER_BYTES, MAX_WIRE_FRAME_BYTES);

        let mut sync_reader = SyncWireReader::new(&exact_buf[..]);
        assert_eq!(sync_reader.read_reply().unwrap(), Some(exact_reply.clone()));

        let mut async_reader = AsyncWireReader::new(&exact_buf[..]);
        assert_eq!(
            async_reader.read_reply().await.unwrap(),
            Some(exact_reply.clone())
        );

        // 2. MAX_WIRE_FRAME_BYTES + 1 payload must fail on encode with FrameTooLarge.
        let over_reply = WireReply::Failed {
            message: "x".repeat(MAX_WIRE_FRAME_BYTES - overhead + 1),
        };
        let mut over_buf = Vec::new();
        let encode_err = encode_reply_frame(&mut over_buf, &over_reply).unwrap_err();
        assert!(matches!(
            encode_err,
            WireError::FrameTooLarge { length } if length == MAX_WIRE_FRAME_BYTES + 1
        ));

        // 3. Header claiming MAX_WIRE_FRAME_BYTES + 1 must fail before reading body.
        let mut bad_header = [0u8; WIRE_HEADER_BYTES];
        bad_header[0] = WIRE_MAGIC;
        bad_header[1] = WIRE_VERSION;
        bad_header[2] = TYPE_FAILED;
        bad_header[3] = FLAG_MSGPACK;
        bad_header[4..8].copy_from_slice(&((MAX_WIRE_FRAME_BYTES + 1) as u32).to_le_bytes());

        let mut sync_reader = SyncWireReader::new(&bad_header[..]);
        assert!(matches!(
            sync_reader.read_reply(),
            Err(WireError::FrameTooLarge { length }) if length == MAX_WIRE_FRAME_BYTES + 1
        ));

        let mut async_reader = AsyncWireReader::new(&bad_header[..]);
        assert!(matches!(
            async_reader.read_reply().await,
            Err(WireError::FrameTooLarge { length }) if length == MAX_WIRE_FRAME_BYTES + 1
        ));
    }

    #[test]
    fn ready_update_params_and_invoke_command_roundtrip() {
        use crate::strategy::{
            StrategyCustomCommandArgSpec, StrategyCustomCommandSpec, StrategyParamSpec,
            StrategyParamType,
        };

        let mut param_schema = BTreeMap::new();
        param_schema.insert(
            "size".to_owned(),
            StrategyParamSpec {
                param_type: StrategyParamType::Decimal,
                default: json!("0.001234567890123456"),
                min: Some(json!("0.0001")),
                max: Some(json!("10")),
                unit: Some("BTC".to_owned()),
                allowed: None,
                description: Some("Order size".to_owned()),
            },
        );
        let mut initial_params = BTreeMap::new();
        initial_params.insert("size".to_owned(), json!("0.001234567890123456"));

        let mut cmd_args = BTreeMap::new();
        cmd_args.insert(
            "force".to_owned(),
            StrategyCustomCommandArgSpec {
                arg_type: StrategyParamType::Boolean,
                required: false,
                default: Some(json!(false)),
                description: Some("Force rebalance".to_owned()),
            },
        );
        let commands = vec![StrategyCustomCommandSpec {
            name: "rebalance".to_owned(),
            description: Some("Rebalance inventory".to_owned()),
            args: cmd_args,
        }];

        let ready = WireReply::Ready {
            callbacks: StrategyMarketCallbacks {
                quote: true,
                ..StrategyMarketCallbacks::default()
            },
            indicators: StrategyIndicatorSubscriptions::default(),
            execution_callbacks: false,
            param_schema,
            initial_params: initial_params.clone(),
            commands,
        };
        let mut buf = Vec::new();
        encode_reply_frame(&mut buf, &ready).unwrap();
        assert_eq!(buf[2], TYPE_READY);
        assert_eq!(buf[3], FLAG_MSGPACK);
        assert_eq!(
            decode_reply_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..]).unwrap(),
            ready
        );

        // Backwards compatibility: older Ready payload without new fields still decodes.
        let minimal_ready_bytes = rmp_serde::to_vec_named(&json!({
            "callbacks": {"quote": true, "trade": false, "book_deltas": false, "bar": false},
            "indicators": {"inputs": {"quote": false, "trade": false, "book_deltas": false, "bar": false}, "timeframes": []},
            "execution_callbacks": false
        }))
        .unwrap();
        let decoded_minimal =
            decode_reply_payload(TYPE_READY, FLAG_MSGPACK, &minimal_ready_bytes).unwrap();
        assert!(matches!(
            decoded_minimal,
            WireReply::Ready {
                ref param_schema,
                ref initial_params,
                ref commands,
                ..
            } if param_schema.is_empty() && initial_params.is_empty() && commands.is_empty()
        ));

        let mut ctx = WireContext::default();
        let start = WireRequest::Start {
            session: Session::all(btc_id()),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: vec![],
            initial_params: initial_params.clone(),
        };
        encode_request_frame(&mut buf, &start, &mut ctx).unwrap();
        assert_eq!(
            decode_request_payload(
                buf[2],
                buf[3],
                &buf[WIRE_HEADER_BYTES..],
                &mut WireContext::default()
            )
            .unwrap(),
            start
        );

        let update = WireRequest::UpdateParams {
            updates: BTreeMap::from([("size".to_owned(), json!("0.05"))]),
            expected_version: Some(1),
        };
        encode_request_frame(&mut buf, &update, &mut ctx).unwrap();
        assert_eq!(buf[2], TYPE_UPDATE_PARAMS);
        assert_eq!(buf[3], FLAG_MSGPACK);
        assert_eq!(
            decode_request_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..], &mut ctx).unwrap(),
            update
        );

        let updated = WireReply::ParamsUpdated {
            version: 2,
            params: BTreeMap::from([("size".to_owned(), json!("0.05"))]),
            logs: vec!["updated".to_owned()],
        };
        encode_reply_frame(&mut buf, &updated).unwrap();
        assert_eq!(buf[2], TYPE_PARAMS_UPDATED);
        assert_eq!(buf[3], FLAG_MSGPACK);
        assert_eq!(
            decode_reply_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..]).unwrap(),
            updated
        );

        let invoke = WireRequest::InvokeCommand {
            command: "rebalance".to_owned(),
            args: BTreeMap::from([("force".to_owned(), json!(true))]),
            allow_trades: true,
        };
        encode_request_frame(&mut buf, &invoke, &mut ctx).unwrap();
        assert_eq!(buf[2], TYPE_INVOKE_COMMAND);
        assert_eq!(buf[3], FLAG_MSGPACK);
        assert_eq!(
            decode_request_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..], &mut ctx).unwrap(),
            invoke
        );

        let completed = WireReply::CommandCompleted {
            data: json!({"rebalanced": true, "orders": 2}),
            logs: vec!["cmd done".to_owned()],
        };
        encode_reply_frame(&mut buf, &completed).unwrap();
        assert_eq!(buf[2], TYPE_COMMAND_COMPLETED);
        assert_eq!(buf[3], FLAG_MSGPACK);
        assert_eq!(
            decode_reply_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..]).unwrap(),
            completed
        );
    }

    #[test]
    fn v2_rejects_legacy_peers_and_roundtrips_smart_orders() {
        use crate::strategy::SmartOrderEvent;
        let mut buf = Vec::new();
        let mut enc_ctx = WireContext::default();
        let old = rmp_serde::to_vec_named(&json!({"instrument_id":btc_id()})).unwrap();
        assert!(decode_request_payload(TYPE_START, FLAG_MSGPACK, &old, &mut enc_ctx).is_err());
        assert!(matches!(
            parse_header([WIRE_MAGIC, 1, TYPE_READY, FLAG_MSGPACK, 0, 0, 0, 0]),
            Err(WireError::UnsupportedVersion(1))
        ));

        // 5. Smart-order trade, query, and parent lifecycle event round-trip cleanly on new peers.
        for trade in [
            StrategyTrade::Chase {
                instrument_id: btc_id(),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                target: "50100".into(),
                duration_ms: Some(30_000),
                repeg_threshold_ticks: Some(2),
                reduce_only: false,
            },
            StrategyTrade::Swarm {
                instrument_id: btc_id(),
                side: OrderSide::Sell,
                amount: "0.02".into(),
                slices: 4,
                irregular: true,
                seed: Some(42),
                duration_ms: Some(5_000),
                limit_price: Some("49900".into()),
                reduce_only: false,
            },
            StrategyTrade::LocalTwap {
                instrument_id: btc_id(),
                side: OrderSide::Buy,
                amount: "0.03".into(),
                slices: 3,
                duration_ms: Some(15_000),
                limit_price: None,
                reduce_only: true,
            },
            StrategyTrade::CancelAlgo {
                instrument_id: btc_id(),
                parent_id: "ALGO-1-abcdef".into(),
            },
        ] {
            assert!(trade.is_smart_order());
            let reply = WireReply::Trade {
                id: 1,
                trade: trade.clone(),
                after: None,
            };
            encode_reply_frame(&mut buf, &reply).unwrap();
            assert_eq!(
                decode_reply_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..]).unwrap(),
                reply
            );
        }

        let algos_query = WireReply::Query {
            id: 2,
            query: StrategyQuery::Algos {
                instrument: Some("BTC".into()),
            },
        };
        assert!(matches!(&algos_query, WireReply::Query { query, .. } if query.is_smart_order()));
        encode_reply_frame(&mut buf, &algos_query).unwrap();
        assert_eq!(
            decode_reply_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..]).unwrap(),
            algos_query
        );

        let parent_ev = StrategyExecutionEvent::SmartOrderUpdated(Box::new(SmartOrderEvent {
            strategy_id: nautilus_model::identifiers::StrategyId::from("VELO-STRAT-1"),
            instrument_id: btc_id(),
            parent: crate::protocol::SmartOrderSummary {
                parent_id: "ALGO-1-abcdef".into(),
                kind: "chase".into(),
                account_id: "HYPERLIQUID-001".into(),
                instrument_id: btc_id().to_string(),
                side: OrderSide::Buy,
                reduce_only: false,
                status: "active".into(),
                total_qty: rust_decimal::Decimal::from_str_exact("0.01").unwrap(),
                filled_qty: rust_decimal::Decimal::ZERO,
                remaining_qty: rust_decimal::Decimal::from_str_exact("0.01").unwrap(),
                slice_index: 0,
                total_slices: None,
                price_bound: Some(rust_decimal::Decimal::from_str_exact("50100").unwrap()),
                deadline_ms: None,
                active_child_id: Some("VELO-ALGO-1-abcdef-S0-A0".into()),
                seed: 7,
                owner_epoch: 1,
                run_epoch: 1,
                owner_strategy_id: Some("VELO-STRAT-1".into()),
                created_at_ms: 1_000,
                updated_at_ms: 1_000,
                last_error: None,
            },
        }));
        assert!(parent_ev.is_smart_order_event());
        let exec_req = WireRequest::Execution(Box::new(parent_ev));
        encode_request_frame(&mut buf, &exec_req, &mut enc_ctx).unwrap();
        assert_eq!(
            decode_request_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..], &mut enc_ctx)
                .unwrap(),
            exec_req
        );
    }

    #[test]
    fn both_result_types_require_the_request_session_even_when_ids_repeat() {
        let bind = |number| {
            let mut ctx = WireContext::default();
            let mut session = Session::all(btc_id());
            session.session_id = number;
            ctx.install(session, vec![]).unwrap();
            ctx
        };
        let mut old = bind(1);
        let mut current = bind(2);
        for req in [
            WireRequest::TradeResult {
                id: 1,
                result: StrategyTradeResult::Ok {
                    data: json!(42),
                    dependency_succeeded: true,
                },
            },
            WireRequest::QueryResult {
                id: 1,
                result: StrategyQueryResult::Ok { data: json!(42) },
            },
        ] {
            let mut raw = Vec::new();
            assert!(matches!(
                encode_request_frame(&mut raw, &req, &mut WireContext::default()),
                Err(WireError::NotBound)
            ));
            encode_request_frame(&mut raw, &req, &mut old).unwrap();
            let decode = |buf: &[u8], ctx: &mut WireContext| {
                decode_request_payload(buf[2], buf[3], &buf[WIRE_HEADER_BYTES..], ctx)
            };
            assert!(matches!(
                decode(&raw, &mut WireContext::default()),
                Err(WireError::NotBound)
            ));
            assert!(matches!(
                decode(&raw, &mut current),
                Err(WireError::StaleResult)
            ));
            encode_request_frame(&mut raw, &req, &mut current).unwrap();
            assert_eq!(decode(&raw, &mut current).unwrap(), req);
        }
    }

    #[test]
    fn indexed_session_preserves_interleaving_and_rejects_stale_frames() {
        let btc = btc_id();
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut s = Session::all(btc);
        s.instrument_table.push(eth);
        s.subscriptions.push(s.subscriptions[0]);
        s.roles = vec![("leader".into(), 0), ("target".into(), 1)];
        s.tradable_indices = vec![1];
        let cancel = |instrument_id| StrategyTrade::CancelAll { instrument_id };
        assert!(!s.authorize(&cancel(btc)));
        assert!(s.authorize(&cancel(eth)));
        let mut ctx = WireContext::default();
        let mut peer = WireContext::default();
        let mut raw = vec![];
        let start = WireRequest::Start {
            session: s.clone(),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: vec![],
            initial_params: BTreeMap::new(),
        };
        encode_request_frame(&mut raw, &start, &mut ctx).unwrap();
        assert_eq!(
            decode_request_payload(raw[2], raw[3], &raw[8..], &mut peer).unwrap(),
            start
        );
        assert!(encode_request_frame(&mut raw, &start, &mut ctx).is_err());
        for id in [eth, btc, eth] {
            let ts = 123_u64.into();
            let px = Price::from("3000");
            let size = Quantity::from("1");
            for frame in [
                WireRequest::Quote(QuoteTick::new(
                    id,
                    px,
                    Price::from("3001"),
                    size,
                    size,
                    ts,
                    ts,
                )),
                WireRequest::TradeTick(TradeTick::new(
                    id,
                    px,
                    size,
                    AggressorSide::Buy,
                    TradeId::new("001"),
                    ts,
                    ts,
                )),
                WireRequest::BookDeltas(Box::new(OrderBookDeltas::new(
                    id,
                    vec![OrderBookDelta::clear(id, 1, ts, ts)],
                ))),
            ] {
                encode_request_frame(&mut raw, &frame, &mut ctx).unwrap();
                assert_eq!(&raw[8..10], &u16::from(id == eth).to_le_bytes());
                assert_eq!(
                    decode_request_payload(raw[2], raw[3], &raw[8..], &mut peer).unwrap(),
                    frame
                );
                let mut wrong = WireContext::default();
                let mut next = s.clone();
                next.session_id ^= 42;
                wrong.install(next, vec![]).unwrap();
                assert!(decode_request_payload(raw[2], raw[3], &raw[8..], &mut wrong).is_err());
                raw[8] = 2;
                assert!(decode_request_payload(raw[2], raw[3], &raw[8..], &mut peer).is_err());
            }
        }
        let mut bad = s.clone();
        bad.instrument_table[1] = btc;
        assert!(bad.validate(&[]).is_err());
        bad = s.clone();
        bad.tradable_indices.push(1);
        assert!(bad.validate(&[]).is_err());
        bad = s.clone();
        bad.subscriptions.pop();
        assert!(bad.validate(&[]).is_err());
        bad = s.clone();
        bad.tradable_indices[0] = 2;
        assert!(bad.validate(&[]).is_err());
        let bt = sample_bar_type("1-MINUTE");
        let et: BarType = "ETH-USD-PERP.HYPERLIQUID-1-MINUTE-MID-EXTERNAL".into();
        let mut peer = WireContext::default();
        let mut writer = WireContext::default();
        let inputs = BTreeMap::from([(format!("{btc}/1m"), bt), (format!("{eth}/1m"), et)]);
        let table = vec![bt, et];
        validate_bar_bindings(&s, None, &inputs, &table).unwrap();
        for key in ["1m".into(), format!("{eth}/5m"), format!("{btc}/1m")] {
            assert!(validate_bar_bindings(&s, None, &BTreeMap::from([(key, et)]), &[et]).is_err());
        }
        writer.install(s.clone(), table.clone()).unwrap();
        peer.install(s.clone(), table).unwrap();
        let p = Price::from("100");
        let bar = WireRequest::Bar(Bar::new(
            et,
            p,
            p,
            p,
            p,
            Quantity::from("1"),
            1.into(),
            1.into(),
        ));
        encode_request_frame(&mut raw, &bar, &mut writer).unwrap();
        assert_eq!(&raw[8..10], &1u16.to_le_bytes());
        assert_eq!(
            decode_request_payload(raw[2], raw[3], &raw[8..], &mut peer).unwrap(),
            bar
        );
        assert!(
            encode_request_frame(
                &mut raw,
                &WireRequest::InputGap {
                    instrument_id: btc,
                    source: InputGap::Bar(et)
                },
                &mut writer
            )
            .is_err()
        );
        bad = s;
        bad.roles[0].1 = 1;
        assert!(bad.validate(&[]).is_err());
    }
}
