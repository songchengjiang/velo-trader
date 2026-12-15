//! `strategy_wire` v3 full-binary hot-path transport between `velod` and `velo-runner` (`strategy-host`).
//!
//! - **Hot-path frames** (`0x01 StepBatch`, `0x10 StepDone`, plus single-event market/timer/exec
//!   frames and lifecycle signals) use compact little-endian binary encoding with zero
//!   `serde_json::Value` DOM allocations and zero named MessagePack maps.
//! - **Cold-path control frames** (`Start`, `Ready`, `UpdateParams`, `ParamsUpdated`, `Query`,
//!   `QueryResult`) use compact MessagePack only outside the tick loop.
//! - Shares the exact same binary `TradeAction` codec between `strategy_wire` v3 `StepDone` and
//!   V8's `#[buffer] &[u8]` `op_strategy_trade_bin` op.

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
    BookSnapshot, MarkFundingEvent, StrategyBatchModifyLeg, StrategyBatchOrder,
    StrategyExecutionEvent, StrategyIndicatorSubscriptions, StrategyMarketCallbacks,
    StrategyParamSpec, StrategyQuery, StrategyQueryResult, StrategyTimeInForce, StrategyTrade,
};

const _: () = assert!(
    size_of::<PriceRaw>() == size_of::<i128>() && size_of::<QuantityRaw>() == size_of::<u128>()
);

pub const WIRE_MAGIC: u8 = 0x57; // 'W'
pub const WIRE_VERSION: u8 = 3;
pub const PREFACE: [u8; 2] = [WIRE_MAGIC, WIRE_VERSION];
pub const WIRE_HEADER_BYTES: usize = 8;
pub const MAX_WIRE_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const WIRE_TOKEN_BYTES: usize = 32;

pub const FLAG_COMPACT: u8 = 0x00;
pub const FLAG_MSGPACK: u8 = 0x01;

pub const QUOTE_PAYLOAD_BYTES: usize = 84;
pub const BOOK_DELTAS_HEADER_BYTES: usize = 29;
pub const BOOK_DELTA_BYTES: usize = 69;
pub const BAR_PAYLOAD_BYTES: usize = 103;
pub const MARK_FUNDING_PAYLOAD_BYTES: usize = 40;

pub const RUNNER_MODE_ENV: &str = "VELO_RUNNER_MODE";
pub const RUNNER_MODE_STRATEGY_HOST: &str = "strategy-host";
pub const STRATEGY_ENDPOINT_ENV: &str = "VELO_STRATEGY_ENDPOINT";
pub const STRATEGY_TOKEN_ENV: &str = "VELO_STRATEGY_V2_TOKEN";
pub const STRATEGY_SOURCE_ENV: &str = "VELO_STRATEGY_SOURCE";
pub const STRATEGY_INDICATORS_ENV: &str = "VELO_STRATEGY_INDICATORS";

const READER_BUF_CAPACITY: usize = 64 * 1024;
const WRITER_INITIAL_CAPACITY: usize = 4 * 1024;
const BUFFER_SHRINK_THRESHOLD: usize = 64 * 1024;

// velod -> runner opcodes
const OP_STEP_BATCH: u8 = 0x01;
const OP_QUERY_REPLY: u8 = 0x02;
const OP_QUOTE: u8 = 0x03;
const OP_TRADE_TICK: u8 = 0x04;
const OP_BOOK_DELTAS: u8 = 0x05;
const OP_BAR: u8 = 0x06;
const OP_TIMER_TICK: u8 = 0x07;
const OP_MARK_FUNDING: u8 = 0x08;
const OP_BOOK_SNAPSHOT: u8 = 0x09;
const OP_EXECUTION: u8 = 0x0A;
const OP_INPUT_GAP: u8 = 0x0B;
const OP_WARMUP: u8 = 0x0C;
const OP_START: u8 = 0x20;
const OP_UPDATE_PARAMS: u8 = 0x21;
const OP_STOP: u8 = 0x22;
const OP_FINISH_STOP: u8 = 0x23;

// runner -> velod opcodes
const OP_STEP_DONE: u8 = 0x10;
const OP_QUERY: u8 = 0x11;
const OP_READY: u8 = 0x30;
const OP_PARAMS_UPDATED: u8 = 0x31;
const OP_FAILED: u8 = 0x32;

// Binary TradeAction tags (shared with V8 DataView encoder in bootstrap.js)
pub const TRADE_TAG_MARKET: u8 = 1;
pub const TRADE_TAG_LIMIT: u8 = 2;
pub const TRADE_TAG_STOP: u8 = 3;
pub const TRADE_TAG_TAKE: u8 = 4;
pub const TRADE_TAG_CANCEL: u8 = 5;
pub const TRADE_TAG_BATCH_CANCEL: u8 = 6;
pub const TRADE_TAG_AMEND: u8 = 7;
pub const TRADE_TAG_BATCH_MODIFY: u8 = 8;
pub const TRADE_TAG_CANCEL_ALL: u8 = 9;
pub const TRADE_TAG_CANCEL_ALL_OWNED: u8 = 10;
pub const TRADE_TAG_CLOSE: u8 = 11;
pub const TRADE_TAG_BATCH: u8 = 12;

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

/// Validates bar bindings against the session table.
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

/// Immutable per-run routing and host authorization.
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

    pub fn multi(
        bindings: Vec<(String, InstrumentId)>,
        subscriptions: Vec<StrategyMarketCallbacks>,
    ) -> Self {
        use std::hash::{BuildHasher, RandomState};
        let n = bindings.len();
        let mut instrument_table = Vec::with_capacity(n);
        let mut roles = Vec::with_capacity(n);
        let mut tradable_indices = Vec::with_capacity(n);
        for (idx, (role, id)) in bindings.into_iter().enumerate() {
            instrument_table.push(id);
            roles.push((role, idx as u16));
            tradable_indices.push(idx as u16);
        }
        let session_id = RandomState::new().hash_one(&instrument_table).max(1);
        Self {
            session_id,
            instrument_table,
            tradable_indices,
            subscriptions,
            roles,
        }
    }

    pub fn all(id: InstrumentId) -> Self {
        Self::single(
            id,
            StrategyMarketCallbacks {
                quote: true,
                trade: true,
                book_deltas: true,
                bar: true,
                mark_funding: true,
                timer_ms: None,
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

    pub fn any_index(&self, id: InstrumentId) -> Result<u16, WireError> {
        let Some(i) = self.instrument_table.iter().position(|x| *x == id) else {
            return Err(WireError::InstrumentMismatch {
                expected: *self.instrument_table.first().ok_or(WireError::NotBound)?,
                actual: id,
            });
        };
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
        let digest = Sha256::digest(rmp_serde::to_vec_named(&(&session, &bars))?);
        self.stamp.copy_from_slice(&digest[..8]);
        self.session = Some(session);
        self.bar_type_table = bars;
        Ok(())
    }

    fn instrument_at(
        &self,
        idx: u16,
        check: impl FnOnce(&StrategyMarketCallbacks) -> bool,
    ) -> Result<InstrumentId, WireError> {
        let session = self.session()?;
        let i = usize::from(idx);
        let id = *session
            .instrument_table
            .get(i)
            .ok_or(WireError::Protocol("instrument index out of range"))?;
        if !check(&session.subscriptions[i]) {
            return Err(WireError::Protocol("unsubscribed source"));
        }
        Ok(id)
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

/// Coalesced micro-batch delivered in one binary `0x01 StepBatch` frame.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StepBatch {
    pub execution_events: Vec<StrategyExecutionEvent>,
    pub timer_now_ms: Option<u64>,
    pub mark_funding: Vec<MarkFundingEvent>,
    pub quotes: Vec<QuoteTick>,
    pub trades: Vec<TradeTick>,
    pub book_deltas: Vec<OrderBookDeltas>,
    pub book_snapshots: Vec<BookSnapshot>,
    pub bars: Vec<Bar>,
    pub gaps: Vec<(InstrumentId, InputGap)>,
}

impl StepBatch {
    pub fn is_empty(&self) -> bool {
        self.execution_events.is_empty()
            && self.timer_now_ms.is_none()
            && self.mark_funding.is_empty()
            && self.quotes.is_empty()
            && self.trades.is_empty()
            && self.book_deltas.is_empty()
            && self.book_snapshots.is_empty()
            && self.bars.is_empty()
            && self.gaps.is_empty()
    }
}

/// One fire-and-forget trade action carried inside `0x10 StepDone`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireTradeAction {
    pub cloid: String,
    pub trade: StrategyTrade,
}

/// Messages sent from `velod` to `velo-runner` (`strategy-host`).
#[derive(Debug, Clone, PartialEq)]
pub enum WireRequest {
    StepBatch(Box<StepBatch>),
    QueryResult {
        id: u32,
        result: StrategyQueryResult,
    },
    Quote(QuoteTick),
    TradeTick(TradeTick),
    BookDeltas(Box<OrderBookDeltas>),
    Bar(Bar),
    TimerTick(u64),
    MarkFunding(MarkFundingEvent),
    BookSnapshot(BookSnapshot),
    Execution(Box<StrategyExecutionEvent>),
    InputGap {
        instrument_id: InstrumentId,
        source: InputGap,
    },
    Warmup(bool),
    Start {
        session: Session,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        bar_type_table: Vec<BarType>,
        initial_params: BTreeMap<String, serde_json::Value>,
    },
    UpdateParams {
        updates: BTreeMap<String, serde_json::Value>,
        expected_version: Option<u64>,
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
    },
    StepDone {
        trades: Vec<WireTradeAction>,
        logs: Vec<String>,
    },
    Query {
        id: u32,
        query: StrategyQuery,
    },
    ParamsUpdated {
        version: u64,
        params: BTreeMap<String, serde_json::Value>,
        logs: Vec<String>,
    },
    Failed {
        message: String,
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

// ---------------------------------------------------------------------------
// Low-level little-endian binary reader/writer helpers
// ---------------------------------------------------------------------------

struct BinReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> BinReader<'a> {
    #[inline]
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    #[inline]
    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| WireError::InvalidPayload("binary read overflow".into()))?;
        if end > self.data.len() {
            return Err(WireError::InvalidPayload(format!(
                "truncated binary payload: need {n} bytes, have {}",
                self.remaining()
            )));
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    #[inline]
    fn read_u8(&mut self) -> Result<u8, WireError> {
        Ok(self.read_bytes(1)?[0])
    }

    #[inline]
    fn read_u16(&mut self) -> Result<u16, WireError> {
        Ok(u16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()))
    }

    #[inline]
    fn read_u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()))
    }

    #[inline]
    fn read_u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
    }

    #[inline]
    fn read_i128(&mut self) -> Result<i128, WireError> {
        Ok(i128::from_le_bytes(
            self.read_bytes(16)?.try_into().unwrap(),
        ))
    }

    #[inline]
    fn read_u128(&mut self) -> Result<u128, WireError> {
        Ok(u128::from_le_bytes(
            self.read_bytes(16)?.try_into().unwrap(),
        ))
    }

    #[inline]
    fn read_f64(&mut self) -> Result<f64, WireError> {
        Ok(f64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
    }

    #[inline]
    fn read_str(&mut self) -> Result<String, WireError> {
        let len = usize::from(self.read_u16()?);
        let bytes = self.read_bytes(len)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| WireError::InvalidPayload("invalid UTF-8 string".into()))
    }

    #[inline]
    fn read_opt_str(&mut self) -> Result<Option<String>, WireError> {
        let present = self.read_u8()?;
        if present == 0 {
            Ok(None)
        } else {
            Ok(Some(self.read_str()?))
        }
    }

    #[inline]
    fn read_u32_bytes(&mut self) -> Result<&'a [u8], WireError> {
        let len = self.read_u32()? as usize;
        self.read_bytes(len)
    }

    #[inline]
    fn ensure_eof(&self) -> Result<(), WireError> {
        if self.pos != self.data.len() {
            return Err(WireError::InvalidPayload(format!(
                "trailing bytes: consumed {}, total {}",
                self.pos,
                self.data.len()
            )));
        }
        Ok(())
    }
}

#[inline]
fn write_str(buf: &mut Vec<u8>, s: &str) -> Result<(), WireError> {
    let bytes = s.as_bytes();
    let len = u16::try_from(bytes.len())
        .map_err(|_| WireError::InvalidPayload("string exceeds u16::MAX".into()))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(bytes);
    Ok(())
}

#[inline]
fn write_opt_str(buf: &mut Vec<u8>, s: Option<&str>) -> Result<(), WireError> {
    match s {
        None => buf.push(0),
        Some(v) => {
            buf.push(1);
            write_str(buf, v)?;
        }
    }
    Ok(())
}

#[inline]
fn write_u16_len(buf: &mut Vec<u8>, len: usize) -> Result<(), WireError> {
    let n = u16::try_from(len)
        .map_err(|_| WireError::InvalidPayload("collection exceeds u16::MAX".into()))?;
    buf.extend_from_slice(&n.to_le_bytes());
    Ok(())
}

// ---------------------------------------------------------------------------
// Compact binary TradeAction codec (shared with V8 DataView fast path)
// ---------------------------------------------------------------------------

fn encode_side(side: OrderSide) -> u8 {
    match side {
        OrderSide::Buy => 1,
        OrderSide::Sell => 2,
    }
}

fn decode_side(v: u8) -> Result<OrderSide, WireError> {
    match v {
        1 => Ok(OrderSide::Buy),
        2 => Ok(OrderSide::Sell),
        _ => Err(WireError::InvalidEnumDiscriminant {
            kind: "OrderSide",
            value: v,
        }),
    }
}

fn encode_tif(tif: Option<StrategyTimeInForce>) -> u8 {
    match tif {
        None => 0,
        Some(StrategyTimeInForce::Gtc) => 1,
        Some(StrategyTimeInForce::Ioc) => 2,
        Some(StrategyTimeInForce::Alo) => 3,
    }
}

fn decode_tif(v: u8) -> Result<Option<StrategyTimeInForce>, WireError> {
    match v {
        0 => Ok(None),
        1 => Ok(Some(StrategyTimeInForce::Gtc)),
        2 => Ok(Some(StrategyTimeInForce::Ioc)),
        3 => Ok(Some(StrategyTimeInForce::Alo)),
        _ => Err(WireError::InvalidEnumDiscriminant {
            kind: "StrategyTimeInForce",
            value: v,
        }),
    }
}

pub fn encode_trade_action_binary(
    buf: &mut Vec<u8>,
    action: &WireTradeAction,
    session: &Session,
) -> Result<(), WireError> {
    let inst_idx = match action.trade.target() {
        Some(id) => session.any_index(id)?,
        None => 0,
    };
    match &action.trade {
        StrategyTrade::Market {
            side,
            amount,
            slippage_bps,
            sl,
            tp,
            reduce_only,
            ttl_ms,
            ..
        } => {
            buf.push(TRADE_TAG_MARKET);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(encode_side(*side));
            let flags = u8::from(*reduce_only)
                | (u8::from(slippage_bps.is_some()) << 1)
                | (u8::from(ttl_ms.is_some()) << 2);
            buf.push(flags);
            if let Some(bps) = slippage_bps {
                buf.extend_from_slice(&bps.to_le_bytes());
            }
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_str(buf, amount)?;
            write_opt_str(buf, sl.as_deref())?;
            write_opt_str(buf, tp.as_deref())?;
        }
        StrategyTrade::Limit {
            side,
            amount,
            price,
            tif,
            sl,
            tp,
            reduce_only,
            ttl_ms,
            ..
        } => {
            buf.push(TRADE_TAG_LIMIT);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(encode_side(*side));
            buf.push(encode_tif(*tif));
            let flags = u8::from(*reduce_only) | (u8::from(ttl_ms.is_some()) << 1);
            buf.push(flags);
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_str(buf, amount)?;
            write_str(buf, price)?;
            write_opt_str(buf, sl.as_deref())?;
            write_opt_str(buf, tp.as_deref())?;
        }
        StrategyTrade::Stop {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
            ttl_ms,
            ..
        } => {
            buf.push(TRADE_TAG_STOP);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(encode_side(*side));
            let flags = u8::from(*reduce_only) | (u8::from(ttl_ms.is_some()) << 1);
            buf.push(flags);
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_opt_str(buf, amount.as_deref())?;
            write_str(buf, trigger)?;
            write_opt_str(buf, limit_price.as_deref())?;
        }
        StrategyTrade::Take {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
            ttl_ms,
            ..
        } => {
            buf.push(TRADE_TAG_TAKE);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(encode_side(*side));
            let flags = u8::from(*reduce_only) | (u8::from(ttl_ms.is_some()) << 1);
            buf.push(flags);
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_str(buf, amount)?;
            write_str(buf, trigger)?;
            write_opt_str(buf, limit_price.as_deref())?;
        }
        StrategyTrade::Cancel { order_id, .. } => {
            buf.push(TRADE_TAG_CANCEL);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            write_str(buf, order_id)?;
        }
        StrategyTrade::BatchCancel { order_ids, .. } => {
            buf.push(TRADE_TAG_BATCH_CANCEL);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            write_u16_len(buf, order_ids.len())?;
            for oid in order_ids {
                write_str(buf, oid)?;
            }
        }
        StrategyTrade::Amend {
            order_id,
            price,
            amount,
            ttl_ms,
            ..
        } => {
            buf.push(TRADE_TAG_AMEND);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(u8::from(ttl_ms.is_some()));
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_str(buf, order_id)?;
            write_opt_str(buf, price.as_deref())?;
            write_opt_str(buf, amount.as_deref())?;
        }
        StrategyTrade::BatchModify {
            modifies, ttl_ms, ..
        } => {
            buf.push(TRADE_TAG_BATCH_MODIFY);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(u8::from(ttl_ms.is_some()));
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_u16_len(buf, modifies.len())?;
            for leg in modifies {
                write_str(buf, &leg.order_id)?;
                write_opt_str(buf, leg.price.as_deref())?;
                write_opt_str(buf, leg.amount.as_deref())?;
            }
        }
        StrategyTrade::CancelAll { .. } => {
            buf.push(TRADE_TAG_CANCEL_ALL);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
        }
        StrategyTrade::CancelAllOwned {} => {
            buf.push(TRADE_TAG_CANCEL_ALL_OWNED);
            buf.extend_from_slice(&0u16.to_le_bytes());
            write_str(buf, &action.cloid)?;
        }
        StrategyTrade::Close { amount, ttl_ms, .. } => {
            buf.push(TRADE_TAG_CLOSE);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(u8::from(ttl_ms.is_some()));
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_opt_str(buf, amount.as_deref())?;
        }
        StrategyTrade::Batch { orders, ttl_ms, .. } => {
            buf.push(TRADE_TAG_BATCH);
            buf.extend_from_slice(&inst_idx.to_le_bytes());
            write_str(buf, &action.cloid)?;
            buf.push(u8::from(ttl_ms.is_some()));
            if let Some(ttl) = ttl_ms {
                buf.extend_from_slice(&ttl.to_le_bytes());
            }
            write_u16_len(buf, orders.len())?;
            for leg in orders {
                match leg {
                    StrategyBatchOrder::Market {
                        side,
                        amount,
                        slippage_bps,
                        reduce_only,
                    } => {
                        buf.push(1);
                        buf.push(encode_side(*side));
                        buf.push(u8::from(*reduce_only) | (u8::from(slippage_bps.is_some()) << 1));
                        if let Some(bps) = slippage_bps {
                            buf.extend_from_slice(&bps.to_le_bytes());
                        }
                        write_str(buf, amount)?;
                    }
                    StrategyBatchOrder::Limit {
                        side,
                        amount,
                        price,
                        tif,
                        reduce_only,
                    } => {
                        buf.push(2);
                        buf.push(encode_side(*side));
                        buf.push(encode_tif(*tif));
                        buf.push(u8::from(*reduce_only));
                        write_str(buf, amount)?;
                        write_str(buf, price)?;
                    }
                    StrategyBatchOrder::Stop {
                        side,
                        amount,
                        trigger,
                        limit_price,
                        reduce_only,
                    } => {
                        buf.push(3);
                        buf.push(encode_side(*side));
                        buf.push(u8::from(*reduce_only));
                        write_str(buf, amount)?;
                        write_str(buf, trigger)?;
                        write_opt_str(buf, limit_price.as_deref())?;
                    }
                    StrategyBatchOrder::Take {
                        side,
                        amount,
                        trigger,
                        limit_price,
                        reduce_only,
                    } => {
                        buf.push(4);
                        buf.push(encode_side(*side));
                        buf.push(u8::from(*reduce_only));
                        write_str(buf, amount)?;
                        write_str(buf, trigger)?;
                        write_opt_str(buf, limit_price.as_deref())?;
                    }
                }
            }
        }
    }
    Ok(())
}

/// Decodes one binary [`WireTradeAction`] from raw bytes (used by both `strategy_wire` v3
/// `StepDone` and V8 `op_strategy_trade_bin`).
pub fn decode_trade_action_binary(
    bytes: &[u8],
    session: &Session,
) -> Result<WireTradeAction, WireError> {
    let mut reader = BinReader::new(bytes);
    let action = read_trade_action(&mut reader, session)?;
    reader.ensure_eof()?;
    Ok(action)
}

fn read_trade_action(
    r: &mut BinReader<'_>,
    session: &Session,
) -> Result<WireTradeAction, WireError> {
    let tag = r.read_u8()?;
    let inst_idx = r.read_u16()?;
    let cloid = r.read_str()?;
    let client_order_id = (!cloid.is_empty()).then(|| cloid.clone());

    let resolve_inst = |idx: u16| -> Result<InstrumentId, WireError> {
        session
            .instrument_table
            .get(usize::from(idx))
            .copied()
            .ok_or(WireError::Protocol("trade instrument index out of range"))
    };

    let trade = match tag {
        TRADE_TAG_MARKET => {
            let instrument_id = resolve_inst(inst_idx)?;
            let side = decode_side(r.read_u8()?)?;
            let flags = r.read_u8()?;
            let reduce_only = (flags & 1) != 0;
            let slippage_bps = if (flags & 2) != 0 {
                Some(r.read_u32()?)
            } else {
                None
            };
            let ttl_ms = if (flags & 4) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let amount = r.read_str()?;
            let sl = r.read_opt_str()?;
            let tp = r.read_opt_str()?;
            StrategyTrade::Market {
                instrument_id,
                side,
                amount,
                slippage_bps,
                sl,
                tp,
                reduce_only,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_LIMIT => {
            let instrument_id = resolve_inst(inst_idx)?;
            let side = decode_side(r.read_u8()?)?;
            let tif = decode_tif(r.read_u8()?)?;
            let flags = r.read_u8()?;
            let reduce_only = (flags & 1) != 0;
            let ttl_ms = if (flags & 2) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let amount = r.read_str()?;
            let price = r.read_str()?;
            let sl = r.read_opt_str()?;
            let tp = r.read_opt_str()?;
            StrategyTrade::Limit {
                instrument_id,
                side,
                amount,
                price,
                tif,
                sl,
                tp,
                reduce_only,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_STOP => {
            let instrument_id = resolve_inst(inst_idx)?;
            let side = decode_side(r.read_u8()?)?;
            let flags = r.read_u8()?;
            let reduce_only = (flags & 1) != 0;
            let ttl_ms = if (flags & 2) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let amount = r.read_opt_str()?;
            let trigger = r.read_str()?;
            let limit_price = r.read_opt_str()?;
            StrategyTrade::Stop {
                instrument_id,
                side,
                amount,
                trigger,
                limit_price,
                reduce_only,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_TAKE => {
            let instrument_id = resolve_inst(inst_idx)?;
            let side = decode_side(r.read_u8()?)?;
            let flags = r.read_u8()?;
            let reduce_only = (flags & 1) != 0;
            let ttl_ms = if (flags & 2) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let amount = r.read_str()?;
            let trigger = r.read_str()?;
            let limit_price = r.read_opt_str()?;
            StrategyTrade::Take {
                instrument_id,
                side,
                amount,
                trigger,
                limit_price,
                reduce_only,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_CANCEL => {
            let instrument_id = resolve_inst(inst_idx)?;
            let order_id = r.read_str()?;
            StrategyTrade::Cancel {
                instrument_id,
                order_id,
            }
        }
        TRADE_TAG_BATCH_CANCEL => {
            let instrument_id = resolve_inst(inst_idx)?;
            let count = usize::from(r.read_u16()?);
            let mut order_ids = Vec::with_capacity(count);
            for _ in 0..count {
                order_ids.push(r.read_str()?);
            }
            StrategyTrade::BatchCancel {
                instrument_id,
                order_ids,
            }
        }
        TRADE_TAG_AMEND => {
            let instrument_id = resolve_inst(inst_idx)?;
            let flags = r.read_u8()?;
            let ttl_ms = if (flags & 1) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let order_id = r.read_str()?;
            let price = r.read_opt_str()?;
            let amount = r.read_opt_str()?;
            StrategyTrade::Amend {
                instrument_id,
                order_id,
                price,
                amount,
                ttl_ms,
            }
        }
        TRADE_TAG_BATCH_MODIFY => {
            let instrument_id = resolve_inst(inst_idx)?;
            let flags = r.read_u8()?;
            let ttl_ms = if (flags & 1) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let count = usize::from(r.read_u16()?);
            let mut modifies = Vec::with_capacity(count);
            for _ in 0..count {
                modifies.push(StrategyBatchModifyLeg {
                    order_id: r.read_str()?,
                    price: r.read_opt_str()?,
                    amount: r.read_opt_str()?,
                });
            }
            StrategyTrade::BatchModify {
                instrument_id,
                modifies,
                ttl_ms,
            }
        }
        TRADE_TAG_CANCEL_ALL => StrategyTrade::CancelAll {
            instrument_id: resolve_inst(inst_idx)?,
        },
        TRADE_TAG_CANCEL_ALL_OWNED => StrategyTrade::CancelAllOwned {},
        TRADE_TAG_CLOSE => {
            let instrument_id = resolve_inst(inst_idx)?;
            let flags = r.read_u8()?;
            let ttl_ms = if (flags & 1) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let amount = r.read_opt_str()?;
            StrategyTrade::Close {
                instrument_id,
                amount,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_BATCH => {
            let instrument_id = resolve_inst(inst_idx)?;
            let flags = r.read_u8()?;
            let ttl_ms = if (flags & 1) != 0 {
                Some(r.read_u64()?)
            } else {
                None
            };
            let count = usize::from(r.read_u16()?);
            let mut orders = Vec::with_capacity(count);
            for _ in 0..count {
                let leg_tag = r.read_u8()?;
                match leg_tag {
                    1 => {
                        let side = decode_side(r.read_u8()?)?;
                        let lf = r.read_u8()?;
                        let reduce_only = (lf & 1) != 0;
                        let slippage_bps = if (lf & 2) != 0 {
                            Some(r.read_u32()?)
                        } else {
                            None
                        };
                        let amount = r.read_str()?;
                        orders.push(StrategyBatchOrder::Market {
                            side,
                            amount,
                            slippage_bps,
                            reduce_only,
                        });
                    }
                    2 => {
                        let side = decode_side(r.read_u8()?)?;
                        let tif = decode_tif(r.read_u8()?)?;
                        let reduce_only = r.read_u8()? != 0;
                        let amount = r.read_str()?;
                        let price = r.read_str()?;
                        orders.push(StrategyBatchOrder::Limit {
                            side,
                            amount,
                            price,
                            tif,
                            reduce_only,
                        });
                    }
                    3 => {
                        let side = decode_side(r.read_u8()?)?;
                        let reduce_only = r.read_u8()? != 0;
                        let amount = r.read_str()?;
                        let trigger = r.read_str()?;
                        let limit_price = r.read_opt_str()?;
                        orders.push(StrategyBatchOrder::Stop {
                            side,
                            amount,
                            trigger,
                            limit_price,
                            reduce_only,
                        });
                    }
                    4 => {
                        let side = decode_side(r.read_u8()?)?;
                        let reduce_only = r.read_u8()? != 0;
                        let amount = r.read_str()?;
                        let trigger = r.read_str()?;
                        let limit_price = r.read_opt_str()?;
                        orders.push(StrategyBatchOrder::Take {
                            side,
                            amount,
                            trigger,
                            limit_price,
                            reduce_only,
                        });
                    }
                    other => {
                        return Err(WireError::InvalidEnumDiscriminant {
                            kind: "StrategyBatchOrder",
                            value: other,
                        });
                    }
                }
            }
            StrategyTrade::Batch {
                instrument_id,
                orders,
                ttl_ms,
                client_order_id,
            }
        }
        other => {
            return Err(WireError::InvalidEnumDiscriminant {
                kind: "TradeAction",
                value: other,
            });
        }
    };
    Ok(WireTradeAction { cloid, trade })
}

// ---------------------------------------------------------------------------
// Compact binary market/event codecs
// ---------------------------------------------------------------------------

fn encode_quote_body(buf: &mut Vec<u8>, quote: &QuoteTick) {
    buf.extend_from_slice(&quote.bid_price.raw().to_le_bytes());
    buf.push(quote.bid_price.precision);
    buf.extend_from_slice(&quote.ask_price.raw().to_le_bytes());
    buf.push(quote.ask_price.precision);
    buf.extend_from_slice(&quote.bid_size.raw().to_le_bytes());
    buf.push(quote.bid_size.precision);
    buf.extend_from_slice(&quote.ask_size.raw().to_le_bytes());
    buf.push(quote.ask_size.precision);
    buf.extend_from_slice(&quote.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&quote.ts_init.as_u64().to_le_bytes());
}

fn decode_quote_body(
    instrument_id: InstrumentId,
    r: &mut BinReader<'_>,
) -> Result<QuoteTick, WireError> {
    let bid_price = Price::from_raw(r.read_i128()?, r.read_u8()?);
    let ask_price = Price::from_raw(r.read_i128()?, r.read_u8()?);
    let bid_size = Quantity::from_raw(r.read_u128()?, r.read_u8()?);
    let ask_size = Quantity::from_raw(r.read_u128()?, r.read_u8()?);
    let ts_event = r.read_u64()?.into();
    let ts_init = r.read_u64()?.into();
    Ok(QuoteTick::new(
        instrument_id,
        bid_price,
        ask_price,
        bid_size,
        ask_size,
        ts_event,
        ts_init,
    ))
}

fn encode_trade_tick_body(buf: &mut Vec<u8>, trade: &TradeTick) -> Result<(), WireError> {
    buf.extend_from_slice(&trade.price.raw().to_le_bytes());
    buf.push(trade.price.precision);
    buf.extend_from_slice(&trade.size.raw().to_le_bytes());
    buf.push(trade.size.precision);
    let side = match trade.aggressor_side {
        AggressorSide::NoAggressor => 0u8,
        AggressorSide::Buy => 1u8,
        AggressorSide::Sell => 2u8,
    };
    buf.push(side);
    buf.extend_from_slice(&trade.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&trade.ts_init.as_u64().to_le_bytes());
    write_str(buf, trade.trade_id.as_str())
}

fn decode_trade_tick_body(
    instrument_id: InstrumentId,
    r: &mut BinReader<'_>,
) -> Result<TradeTick, WireError> {
    let price = Price::from_raw(r.read_i128()?, r.read_u8()?);
    let size = Quantity::from_raw(r.read_u128()?, r.read_u8()?);
    let aggressor_side = match r.read_u8()? {
        0 => AggressorSide::NoAggressor,
        1 => AggressorSide::Buy,
        2 => AggressorSide::Sell,
        v => {
            return Err(WireError::InvalidEnumDiscriminant {
                kind: "AggressorSide",
                value: v,
            });
        }
    };
    let ts_event = r.read_u64()?.into();
    let ts_init = r.read_u64()?.into();
    let trade_id = TradeId::from(r.read_str()?.as_str());
    Ok(TradeTick::new(
        instrument_id,
        price,
        size,
        aggressor_side,
        trade_id,
        ts_event,
        ts_init,
    ))
}

fn encode_book_deltas_body(
    buf: &mut Vec<u8>,
    deltas: &OrderBookDeltas,
    bound: InstrumentId,
) -> Result<(), WireError> {
    buf.push(deltas.flags);
    buf.extend_from_slice(&deltas.sequence.to_le_bytes());
    buf.extend_from_slice(&deltas.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&deltas.ts_init.as_u64().to_le_bytes());
    let count = u32::try_from(deltas.deltas.len())
        .map_err(|_| WireError::InvalidPayload("book delta count exceeds u32::MAX".into()))?;
    buf.extend_from_slice(&count.to_le_bytes());
    for d in &deltas.deltas {
        if d.instrument_id != bound {
            return Err(WireError::InstrumentMismatch {
                expected: bound,
                actual: d.instrument_id,
            });
        }
        let action = match d.action {
            BookAction::Add => 1u8,
            BookAction::Update => 2u8,
            BookAction::Delete => 3u8,
            BookAction::Clear => 4u8,
        };
        let side = match d.order.side {
            None => 0u8,
            Some(OrderSide::Buy) => 1u8,
            Some(OrderSide::Sell) => 2u8,
        };
        buf.push(action);
        buf.push(side);
        buf.extend_from_slice(&d.order.price.raw().to_le_bytes());
        buf.push(d.order.price.precision);
        buf.extend_from_slice(&d.order.size.raw().to_le_bytes());
        buf.push(d.order.size.precision);
        buf.extend_from_slice(&d.order.order_id.to_le_bytes());
        buf.push(d.flags);
        buf.extend_from_slice(&d.sequence.to_le_bytes());
        buf.extend_from_slice(&d.ts_event.as_u64().to_le_bytes());
        buf.extend_from_slice(&d.ts_init.as_u64().to_le_bytes());
    }
    Ok(())
}

fn decode_book_deltas_body(
    instrument_id: InstrumentId,
    r: &mut BinReader<'_>,
) -> Result<OrderBookDeltas, WireError> {
    let flags = r.read_u8()?;
    let sequence = r.read_u64()?;
    let ts_event = r.read_u64()?.into();
    let ts_init = r.read_u64()?.into();
    let count = r.read_u32()? as usize;
    let mut deltas = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let action = match r.read_u8()? {
            1 => BookAction::Add,
            2 => BookAction::Update,
            3 => BookAction::Delete,
            4 => BookAction::Clear,
            v => {
                return Err(WireError::InvalidEnumDiscriminant {
                    kind: "BookAction",
                    value: v,
                });
            }
        };
        let side = match r.read_u8()? {
            0 => None,
            1 => Some(OrderSide::Buy),
            2 => Some(OrderSide::Sell),
            v => {
                return Err(WireError::InvalidEnumDiscriminant {
                    kind: "OrderSide",
                    value: v,
                });
            }
        };
        let price = Price::from_raw(r.read_i128()?, r.read_u8()?);
        let size = Quantity::from_raw(r.read_u128()?, r.read_u8()?);
        let order_id = r.read_u64()?;
        let d_flags = r.read_u8()?;
        let d_seq = r.read_u64()?;
        let d_ts_event = r.read_u64()?.into();
        let d_ts_init = r.read_u64()?.into();
        deltas.push(OrderBookDelta::new(
            instrument_id,
            action,
            BookOrder {
                side,
                price,
                size,
                order_id,
            },
            d_flags,
            d_seq,
            d_ts_event,
            d_ts_init,
        ));
    }
    let mut out = OrderBookDeltas::new(instrument_id, deltas);
    out.flags = flags;
    out.sequence = sequence;
    out.ts_event = ts_event;
    out.ts_init = ts_init;
    Ok(out)
}

fn encode_bar_body(buf: &mut Vec<u8>, bar_type_idx: u16, bar: &Bar) {
    buf.extend_from_slice(&bar_type_idx.to_le_bytes());
    buf.extend_from_slice(&bar.open.raw().to_le_bytes());
    buf.push(bar.open.precision);
    buf.extend_from_slice(&bar.high.raw().to_le_bytes());
    buf.push(bar.high.precision);
    buf.extend_from_slice(&bar.low.raw().to_le_bytes());
    buf.push(bar.low.precision);
    buf.extend_from_slice(&bar.close.raw().to_le_bytes());
    buf.push(bar.close.precision);
    buf.extend_from_slice(&bar.volume.raw().to_le_bytes());
    buf.push(bar.volume.precision);
    buf.extend_from_slice(&bar.ts_event.as_u64().to_le_bytes());
    buf.extend_from_slice(&bar.ts_init.as_u64().to_le_bytes());
}

fn decode_bar_body(context: &WireContext, r: &mut BinReader<'_>) -> Result<Bar, WireError> {
    let bar_type = context.bar_type_at(r.read_u16()?)?;
    let open = Price::from_raw(r.read_i128()?, r.read_u8()?);
    let high = Price::from_raw(r.read_i128()?, r.read_u8()?);
    let low = Price::from_raw(r.read_i128()?, r.read_u8()?);
    let close = Price::from_raw(r.read_i128()?, r.read_u8()?);
    let volume = Quantity::from_raw(r.read_u128()?, r.read_u8()?);
    let ts_event = r.read_u64()?.into();
    let ts_init = r.read_u64()?.into();
    Ok(Bar::new(
        bar_type, open, high, low, close, volume, ts_event, ts_init,
    ))
}

fn encode_mark_funding_body(buf: &mut Vec<u8>, mf: &MarkFundingEvent) {
    buf.extend_from_slice(&mf.mark_price.to_le_bytes());
    buf.extend_from_slice(&mf.index_price.to_le_bytes());
    buf.extend_from_slice(&mf.funding_rate.to_le_bytes());
    buf.extend_from_slice(&mf.next_funding_ts_ms.to_le_bytes());
    buf.extend_from_slice(&mf.ts_event_ns.to_le_bytes());
}

fn decode_mark_funding_body(
    instrument_id: InstrumentId,
    r: &mut BinReader<'_>,
) -> Result<MarkFundingEvent, WireError> {
    Ok(MarkFundingEvent {
        instrument_id,
        mark_price: r.read_f64()?,
        index_price: r.read_f64()?,
        funding_rate: r.read_f64()?,
        next_funding_ts_ms: r.read_u64()?,
        ts_event_ns: r.read_u64()?,
    })
}

fn encode_book_snapshot_body(buf: &mut Vec<u8>, snap: &BookSnapshot) -> Result<(), WireError> {
    buf.extend_from_slice(&snap.ts_ms.to_le_bytes());
    write_u16_len(buf, snap.bids.len())?;
    for &(px, sz) in &snap.bids {
        buf.extend_from_slice(&px.to_le_bytes());
        buf.extend_from_slice(&sz.to_le_bytes());
    }
    write_u16_len(buf, snap.asks.len())?;
    for &(px, sz) in &snap.asks {
        buf.extend_from_slice(&px.to_le_bytes());
        buf.extend_from_slice(&sz.to_le_bytes());
    }
    Ok(())
}

fn decode_book_snapshot_body(
    instrument_id: InstrumentId,
    r: &mut BinReader<'_>,
) -> Result<BookSnapshot, WireError> {
    let ts_ms = r.read_u64()?;
    let nbids = usize::from(r.read_u16()?);
    let mut bids = Vec::with_capacity(nbids);
    for _ in 0..nbids {
        bids.push((r.read_f64()?, r.read_f64()?));
    }
    let nasks = usize::from(r.read_u16()?);
    let mut asks = Vec::with_capacity(nasks);
    for _ in 0..nasks {
        asks.push((r.read_f64()?, r.read_f64()?));
    }
    Ok(BookSnapshot {
        instrument_id,
        bids,
        asks,
        ts_ms,
    })
}

fn encode_gap_body(
    buf: &mut Vec<u8>,
    context: &WireContext,
    instrument_id: InstrumentId,
    source: InputGap,
) -> Result<(), WireError> {
    let idx = context
        .session()?
        .index(instrument_id, |s| source.allowed(s))?;
    buf.extend_from_slice(&idx.to_le_bytes());
    match source {
        InputGap::Quote => buf.push(1),
        InputGap::Trade => buf.push(2),
        InputGap::BookDeltas => buf.push(3),
        InputGap::Bar(bt) => {
            if bt.instrument_id() != instrument_id {
                return Err(WireError::UnknownBarType(bt));
            }
            let bt_idx = context.bar_type_index(bt)?;
            buf.push(4);
            buf.extend_from_slice(&bt_idx.to_le_bytes());
        }
    }
    Ok(())
}

fn decode_gap_body(
    context: &WireContext,
    r: &mut BinReader<'_>,
) -> Result<(InstrumentId, InputGap), WireError> {
    let idx = r.read_u16()?;
    let tag = r.read_u8()?;
    let source = match tag {
        1 => InputGap::Quote,
        2 => InputGap::Trade,
        3 => InputGap::BookDeltas,
        4 => InputGap::Bar(context.bar_type_at(r.read_u16()?)?),
        v => {
            return Err(WireError::InvalidEnumDiscriminant {
                kind: "InputGap",
                value: v,
            });
        }
    };
    let instrument_id = context.instrument_at(idx, |s| source.allowed(s))?;
    if let InputGap::Bar(bt) = source
        && bt.instrument_id() != instrument_id
    {
        return Err(WireError::UnknownBarType(bt));
    }
    Ok((instrument_id, source))
}

fn encode_exec_event_compact(
    buf: &mut Vec<u8>,
    ev: &StrategyExecutionEvent,
) -> Result<(), WireError> {
    // Named MessagePack is required for serde internally-tagged Nautilus execution events.
    let raw = rmp_serde::to_vec_named(ev)?;
    let len = u32::try_from(raw.len())
        .map_err(|_| WireError::InvalidPayload("exec event exceeds u32::MAX".into()))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(&raw);
    Ok(())
}

fn decode_exec_event_compact(r: &mut BinReader<'_>) -> Result<StrategyExecutionEvent, WireError> {
    let raw = r.read_u32_bytes()?;
    Ok(rmp_serde::from_slice(raw)?)
}

// ---------------------------------------------------------------------------
// Cold-path control payloads
// ---------------------------------------------------------------------------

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
struct WireUpdateParamsPayload {
    updates: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_version: Option<u64>,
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
struct WireQueryPayload {
    id: u32,
    query: StrategyQuery,
}

// ---------------------------------------------------------------------------
// Frame encode / decode
// ---------------------------------------------------------------------------

pub fn encode_request_frame(
    buf: &mut Vec<u8>,
    request: &WireRequest,
    context: &mut WireContext,
) -> Result<(), WireError> {
    buf.clear();
    buf.resize(WIRE_HEADER_BYTES, 0);

    let mut pending_bind = None;

    let (msg_type, flags) = match request {
        WireRequest::StepBatch(batch) => {
            let session = context.session()?;
            // 1. execution_events
            write_u16_len(buf, batch.execution_events.len())?;
            for ev in &batch.execution_events {
                encode_exec_event_compact(buf, ev)?;
            }
            // 2. timer_now_ms
            match batch.timer_now_ms {
                None => buf.push(0),
                Some(ts) => {
                    buf.push(1);
                    buf.extend_from_slice(&ts.to_le_bytes());
                }
            }
            // 3. mark_funding
            write_u16_len(buf, batch.mark_funding.len())?;
            for mf in &batch.mark_funding {
                let idx = session.any_index(mf.instrument_id)?;
                buf.extend_from_slice(&idx.to_le_bytes());
                encode_mark_funding_body(buf, mf);
            }
            // 4. quotes
            write_u16_len(buf, batch.quotes.len())?;
            for q in &batch.quotes {
                let idx = session.index(q.instrument_id, |s| s.quote)?;
                buf.extend_from_slice(&idx.to_le_bytes());
                encode_quote_body(buf, q);
            }
            // 5. trades
            write_u16_len(buf, batch.trades.len())?;
            for t in &batch.trades {
                let idx = session.index(t.instrument_id, |s| s.trade)?;
                buf.extend_from_slice(&idx.to_le_bytes());
                encode_trade_tick_body(buf, t)?;
            }
            // 6. book_deltas
            write_u16_len(buf, batch.book_deltas.len())?;
            for d in &batch.book_deltas {
                let idx = session.index(d.instrument_id, |s| s.book_deltas)?;
                buf.extend_from_slice(&idx.to_le_bytes());
                encode_book_deltas_body(buf, d, d.instrument_id)?;
            }
            // 7. book_snapshots
            write_u16_len(buf, batch.book_snapshots.len())?;
            for snap in &batch.book_snapshots {
                let idx = session.any_index(snap.instrument_id)?;
                buf.extend_from_slice(&idx.to_le_bytes());
                encode_book_snapshot_body(buf, snap)?;
            }
            // 8. bars
            write_u16_len(buf, batch.bars.len())?;
            for bar in &batch.bars {
                session.index(bar.instrument_id(), |s| s.bar)?;
                let bt_idx = context.bar_type_index(bar.bar_type)?;
                encode_bar_body(buf, bt_idx, bar);
            }
            // 9. gaps
            write_u16_len(buf, batch.gaps.len())?;
            for &(id, source) in &batch.gaps {
                encode_gap_body(buf, context, id, source)?;
            }
            buf.extend_from_slice(&context.stamp);
            (OP_STEP_BATCH, FLAG_COMPACT)
        }
        WireRequest::QueryResult { id, result } => {
            context.session()?;
            let payload = WireQueryResultPayload {
                stamp: context.stamp,
                id: *id,
                result: result.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (OP_QUERY_REPLY, FLAG_MSGPACK)
        }
        WireRequest::Quote(quote) => {
            let idx = context.session()?.index(quote.instrument_id, |s| s.quote)?;
            buf.extend_from_slice(&idx.to_le_bytes());
            encode_quote_body(buf, quote);
            buf.extend_from_slice(&context.stamp);
            (OP_QUOTE, FLAG_COMPACT)
        }
        WireRequest::TradeTick(trade) => {
            let idx = context.session()?.index(trade.instrument_id, |s| s.trade)?;
            buf.extend_from_slice(&idx.to_le_bytes());
            encode_trade_tick_body(buf, trade)?;
            buf.extend_from_slice(&context.stamp);
            (OP_TRADE_TICK, FLAG_COMPACT)
        }
        WireRequest::BookDeltas(deltas) => {
            let idx = context
                .session()?
                .index(deltas.instrument_id, |s| s.book_deltas)?;
            buf.extend_from_slice(&idx.to_le_bytes());
            encode_book_deltas_body(buf, deltas, deltas.instrument_id)?;
            buf.extend_from_slice(&context.stamp);
            (OP_BOOK_DELTAS, FLAG_COMPACT)
        }
        WireRequest::Bar(bar) => {
            context.session()?.index(bar.instrument_id(), |s| s.bar)?;
            let bt_idx = context.bar_type_index(bar.bar_type)?;
            encode_bar_body(buf, bt_idx, bar);
            buf.extend_from_slice(&context.stamp);
            (OP_BAR, FLAG_COMPACT)
        }
        WireRequest::TimerTick(now_ms) => {
            context.session()?;
            buf.extend_from_slice(&now_ms.to_le_bytes());
            buf.extend_from_slice(&context.stamp);
            (OP_TIMER_TICK, FLAG_COMPACT)
        }
        WireRequest::MarkFunding(mf) => {
            let idx = context.session()?.any_index(mf.instrument_id)?;
            buf.extend_from_slice(&idx.to_le_bytes());
            encode_mark_funding_body(buf, mf);
            buf.extend_from_slice(&context.stamp);
            (OP_MARK_FUNDING, FLAG_COMPACT)
        }
        WireRequest::BookSnapshot(snap) => {
            let idx = context.session()?.any_index(snap.instrument_id)?;
            buf.extend_from_slice(&idx.to_le_bytes());
            encode_book_snapshot_body(buf, snap)?;
            buf.extend_from_slice(&context.stamp);
            (OP_BOOK_SNAPSHOT, FLAG_COMPACT)
        }
        WireRequest::Execution(ev) => {
            context.session()?;
            encode_exec_event_compact(buf, ev)?;
            (OP_EXECUTION, FLAG_COMPACT)
        }
        WireRequest::InputGap {
            instrument_id,
            source,
        } => {
            encode_gap_body(buf, context, *instrument_id, *source)?;
            buf.extend_from_slice(&context.stamp);
            (OP_INPUT_GAP, FLAG_COMPACT)
        }
        WireRequest::Warmup(enabled) => {
            context.session()?;
            buf.push(u8::from(*enabled));
            buf.extend_from_slice(&context.stamp);
            (OP_WARMUP, FLAG_COMPACT)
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
            (OP_START, FLAG_MSGPACK)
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
            (OP_UPDATE_PARAMS, FLAG_MSGPACK)
        }
        WireRequest::Stop => (OP_STOP, FLAG_COMPACT),
        WireRequest::FinishStop => (OP_FINISH_STOP, FLAG_COMPACT),
    };

    finalize_header(buf, msg_type, flags)?;
    if let Some((session, main, inputs, bars)) = pending_bind {
        validate_bar_bindings(session, main, inputs, bars)?;
        context.install(session.clone(), bars.clone())?;
    }
    Ok(())
}

pub fn encode_reply_frame(
    buf: &mut Vec<u8>,
    reply: &WireReply,
    context: &WireContext,
) -> Result<(), WireError> {
    buf.clear();
    buf.resize(WIRE_HEADER_BYTES, 0);

    let (msg_type, flags) = match reply {
        WireReply::StepDone { trades, logs } => {
            write_u16_len(buf, trades.len())?;
            if !trades.is_empty() {
                let session = context.session()?;
                for action in trades {
                    encode_trade_action_binary(buf, action, session)?;
                }
            }
            write_u16_len(buf, logs.len())?;
            for line in logs {
                write_str(buf, line)?;
            }
            (OP_STEP_DONE, FLAG_COMPACT)
        }
        WireReply::Query { id, query } => {
            let payload = WireQueryPayload {
                id: *id,
                query: query.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (OP_QUERY, FLAG_MSGPACK)
        }
        WireReply::Ready {
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
        } => {
            let payload = WireReadyPayload {
                callbacks: *callbacks,
                indicators: indicators.clone(),
                execution_callbacks: *execution_callbacks,
                param_schema: param_schema.clone(),
                initial_params: initial_params.clone(),
            };
            rmp_serde::encode::write_named(buf, &payload)?;
            (OP_READY, FLAG_MSGPACK)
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
            (OP_PARAMS_UPDATED, FLAG_MSGPACK)
        }
        WireReply::Failed { message } => {
            let bytes = message.as_bytes();
            let len = u32::try_from(bytes.len())
                .map_err(|_| WireError::InvalidPayload("error message too long".into()))?;
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(bytes);
            (OP_FAILED, FLAG_COMPACT)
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

fn expect_flags(msg_type: u8, actual: u8, expected: u8) -> Result<(), WireError> {
    if actual != expected {
        return Err(WireError::InvalidFlags {
            msg_type,
            flags: actual,
        });
    }
    Ok(())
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

pub fn decode_request_payload(
    msg_type: u8,
    flags: u8,
    payload: &[u8],
    context: &mut WireContext,
) -> Result<WireRequest, WireError> {
    let stamped = matches!(
        msg_type,
        OP_STEP_BATCH
            | OP_QUOTE
            | OP_TRADE_TICK
            | OP_BOOK_DELTAS
            | OP_BAR
            | OP_TIMER_TICK
            | OP_MARK_FUNDING
            | OP_BOOK_SNAPSHOT
            | OP_INPUT_GAP
            | OP_WARMUP
    );
    let payload = if stamped {
        context.session()?;
        payload
            .strip_suffix(&context.stamp)
            .ok_or(WireError::Protocol("stale market frame or table mismatch"))?
    } else {
        payload
    };

    match msg_type {
        OP_STEP_BATCH => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let mut batch = StepBatch::default();

            let exec_n = usize::from(r.read_u16()?);
            batch.execution_events.reserve(exec_n);
            for _ in 0..exec_n {
                batch
                    .execution_events
                    .push(decode_exec_event_compact(&mut r)?);
            }

            if r.read_u8()? != 0 {
                batch.timer_now_ms = Some(r.read_u64()?);
            }

            let mf_n = usize::from(r.read_u16()?);
            batch.mark_funding.reserve(mf_n);
            for _ in 0..mf_n {
                let id = context.instrument_at(r.read_u16()?, |_| true)?;
                batch
                    .mark_funding
                    .push(decode_mark_funding_body(id, &mut r)?);
            }

            let q_n = usize::from(r.read_u16()?);
            batch.quotes.reserve(q_n);
            for _ in 0..q_n {
                let id = context.instrument_at(r.read_u16()?, |s| s.quote)?;
                batch.quotes.push(decode_quote_body(id, &mut r)?);
            }

            let t_n = usize::from(r.read_u16()?);
            batch.trades.reserve(t_n);
            for _ in 0..t_n {
                let id = context.instrument_at(r.read_u16()?, |s| s.trade)?;
                batch.trades.push(decode_trade_tick_body(id, &mut r)?);
            }

            let bd_n = usize::from(r.read_u16()?);
            batch.book_deltas.reserve(bd_n);
            for _ in 0..bd_n {
                let id = context.instrument_at(r.read_u16()?, |s| s.book_deltas)?;
                batch.book_deltas.push(decode_book_deltas_body(id, &mut r)?);
            }

            let bs_n = usize::from(r.read_u16()?);
            batch.book_snapshots.reserve(bs_n);
            for _ in 0..bs_n {
                let id = context.instrument_at(r.read_u16()?, |_| true)?;
                batch
                    .book_snapshots
                    .push(decode_book_snapshot_body(id, &mut r)?);
            }

            let b_n = usize::from(r.read_u16()?);
            batch.bars.reserve(b_n);
            for _ in 0..b_n {
                let bar = decode_bar_body(context, &mut r)?;
                context.session()?.index(bar.instrument_id(), |s| s.bar)?;
                batch.bars.push(bar);
            }

            let g_n = usize::from(r.read_u16()?);
            batch.gaps.reserve(g_n);
            for _ in 0..g_n {
                batch.gaps.push(decode_gap_body(context, &mut r)?);
            }

            r.ensure_eof()?;
            Ok(WireRequest::StepBatch(Box::new(batch)))
        }
        OP_QUERY_REPLY => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            context.session()?;
            let decoded: WireQueryResultPayload = decode_msgpack_exact(payload)?;
            if decoded.stamp != context.stamp {
                return Err(WireError::StaleResult);
            }
            Ok(WireRequest::QueryResult {
                id: decoded.id,
                result: decoded.result,
            })
        }
        OP_QUOTE => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let id = context.instrument_at(r.read_u16()?, |s| s.quote)?;
            let q = decode_quote_body(id, &mut r)?;
            r.ensure_eof()?;
            Ok(WireRequest::Quote(q))
        }
        OP_TRADE_TICK => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let id = context.instrument_at(r.read_u16()?, |s| s.trade)?;
            let t = decode_trade_tick_body(id, &mut r)?;
            r.ensure_eof()?;
            Ok(WireRequest::TradeTick(t))
        }
        OP_BOOK_DELTAS => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let id = context.instrument_at(r.read_u16()?, |s| s.book_deltas)?;
            let d = decode_book_deltas_body(id, &mut r)?;
            r.ensure_eof()?;
            Ok(WireRequest::BookDeltas(Box::new(d)))
        }
        OP_BAR => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let bar = decode_bar_body(context, &mut r)?;
            context.session()?.index(bar.instrument_id(), |s| s.bar)?;
            r.ensure_eof()?;
            Ok(WireRequest::Bar(bar))
        }
        OP_TIMER_TICK => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let ts = r.read_u64()?;
            r.ensure_eof()?;
            Ok(WireRequest::TimerTick(ts))
        }
        OP_MARK_FUNDING => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let id = context.instrument_at(r.read_u16()?, |_| true)?;
            let mf = decode_mark_funding_body(id, &mut r)?;
            r.ensure_eof()?;
            Ok(WireRequest::MarkFunding(mf))
        }
        OP_BOOK_SNAPSHOT => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let id = context.instrument_at(r.read_u16()?, |_| true)?;
            let snap = decode_book_snapshot_body(id, &mut r)?;
            r.ensure_eof()?;
            Ok(WireRequest::BookSnapshot(snap))
        }
        OP_EXECUTION => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            context.session()?;
            let mut r = BinReader::new(payload);
            let ev = decode_exec_event_compact(&mut r)?;
            r.ensure_eof()?;
            Ok(WireRequest::Execution(Box::new(ev)))
        }
        OP_INPUT_GAP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let (instrument_id, source) = decode_gap_body(context, &mut r)?;
            r.ensure_eof()?;
            Ok(WireRequest::InputGap {
                instrument_id,
                source,
            })
        }
        OP_WARMUP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            match payload {
                [enabled @ 0..=1] => Ok(WireRequest::Warmup(*enabled != 0)),
                _ => Err(WireError::Protocol("invalid warmup mode")),
            }
        }
        OP_START => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let decoded: WireStartPayload = decode_msgpack_exact(payload)?;
            validate_bar_bindings(
                &decoded.session,
                decoded.bar_type,
                &decoded.indicator_bars,
                &decoded.bar_type_table,
            )?;
            context.install(decoded.session.clone(), decoded.bar_type_table.clone())?;
            Ok(WireRequest::Start {
                session: decoded.session,
                bar_type: decoded.bar_type,
                indicator_bars: decoded.indicator_bars,
                bar_type_table: decoded.bar_type_table,
                initial_params: decoded.initial_params,
            })
        }
        OP_UPDATE_PARAMS => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let decoded: WireUpdateParamsPayload = decode_msgpack_exact(payload)?;
            Ok(WireRequest::UpdateParams {
                updates: decoded.updates,
                expected_version: decoded.expected_version,
            })
        }
        OP_STOP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            if !payload.is_empty() {
                return Err(WireError::InvalidPayload("Stop expects empty payload".into()));
            }
            Ok(WireRequest::Stop)
        }
        OP_FINISH_STOP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            if !payload.is_empty() {
                return Err(WireError::InvalidPayload(
                    "FinishStop expects empty payload".into(),
                ));
            }
            Ok(WireRequest::FinishStop)
        }
        other => Err(WireError::UnknownMessageType(other)),
    }
}

pub fn decode_reply_payload(
    msg_type: u8,
    flags: u8,
    payload: &[u8],
    context: &WireContext,
) -> Result<WireReply, WireError> {
    match msg_type {
        OP_STEP_DONE => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let trade_n = usize::from(r.read_u16()?);
            let mut trades = Vec::with_capacity(trade_n);
            if trade_n > 0 {
                let session = context.session()?;
                for _ in 0..trade_n {
                    trades.push(read_trade_action(&mut r, session)?);
                }
            }
            let log_n = usize::from(r.read_u16()?);
            let mut logs = Vec::with_capacity(log_n);
            for _ in 0..log_n {
                logs.push(r.read_str()?);
            }
            r.ensure_eof()?;
            Ok(WireReply::StepDone { trades, logs })
        }
        OP_QUERY => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let decoded: WireQueryPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::Query {
                id: decoded.id,
                query: decoded.query,
            })
        }
        OP_READY => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let decoded: WireReadyPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::Ready {
                callbacks: decoded.callbacks,
                indicators: decoded.indicators,
                execution_callbacks: decoded.execution_callbacks,
                param_schema: decoded.param_schema,
                initial_params: decoded.initial_params,
            })
        }
        OP_PARAMS_UPDATED => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            let decoded: WireParamsUpdatedPayload = decode_msgpack_exact(payload)?;
            Ok(WireReply::ParamsUpdated {
                version: decoded.version,
                params: decoded.params,
                logs: decoded.logs,
            })
        }
        OP_FAILED => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            let mut r = BinReader::new(payload);
            let bytes = r.read_u32_bytes()?;
            let message = std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| WireError::InvalidPayload("invalid UTF-8 error message".into()))?;
            r.ensure_eof()?;
            Ok(WireReply::Failed { message })
        }
        other => Err(WireError::UnknownMessageType(other)),
    }
}

fn maybe_shrink(buf: &mut Vec<u8>) {
    if buf.capacity() > BUFFER_SHRINK_THRESHOLD {
        buf.clear();
        buf.shrink_to(WRITER_INITIAL_CAPACITY);
    }
}

// ---------------------------------------------------------------------------
// Sync / Async Readers & Writers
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

    pub fn sync_context(&mut self, other: &WireContext) {
        self.context = other.clone();
    }

    pub fn write_request(&mut self, request: &WireRequest) -> Result<(), WireError> {
        let res = encode_request_frame(&mut self.buf, request, &mut self.context).and_then(|()| {
            self.writer.write_all(&self.buf)?;
            self.writer.flush()?;
            Ok(())
        });
        maybe_shrink(&mut self.buf);
        res
    }

    pub fn write_reply(&mut self, reply: &WireReply) -> Result<(), WireError> {
        let res = encode_reply_frame(&mut self.buf, reply, &self.context).and_then(|()| {
            self.writer.write_all(&self.buf)?;
            self.writer.flush()?;
            Ok(())
        });
        maybe_shrink(&mut self.buf);
        res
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

    pub fn sync_context(&mut self, other: &WireContext) {
        self.context = other.clone();
    }

    fn read_raw_frame(&mut self) -> Result<Option<(u8, u8)>, WireError> {
        let mut header = [0u8; WIRE_HEADER_BYTES];
        if self.reader.read(&mut header[..1])? == 0 {
            return Ok(None);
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
        let res = decode_request_payload(msg_type, flags, &self.buf, &mut self.context);
        maybe_shrink(&mut self.buf);
        res.map(Some)
    }

    pub fn read_reply(&mut self) -> Result<Option<WireReply>, WireError> {
        let Some((msg_type, flags)) = self.read_raw_frame()? else {
            return Ok(None);
        };
        let res = decode_reply_payload(msg_type, flags, &self.buf, &self.context);
        maybe_shrink(&mut self.buf);
        res.map(Some)
    }

    pub fn into_inner(self) -> R {
        self.reader.into_inner()
    }
}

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

    pub fn sync_context(&mut self, other: &WireContext) {
        self.context = other.clone();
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
        let encoded = encode_reply_frame(&mut self.buf, reply, &self.context);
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

    pub fn sync_context(&mut self, other: &WireContext) {
        self.context = other.clone();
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
        let res = decode_request_payload(msg_type, flags, &self.buf, &mut self.context);
        maybe_shrink(&mut self.buf);
        res.map(Some)
    }

    pub async fn read_reply(&mut self) -> Result<Option<WireReply>, WireError> {
        let Some((msg_type, flags)) = self.read_raw_frame().await? else {
            return Ok(None);
        };
        let res = decode_reply_payload(msg_type, flags, &self.buf, &self.context);
        maybe_shrink(&mut self.buf);
        res.map(Some)
    }

    pub fn into_inner(self) -> R {
        self.reader.into_inner()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_batch_and_step_done_round_trip_pure_binary() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let sub = StrategyMarketCallbacks {
            quote: true,
            trade: true,
            book_deltas: true,
            bar: false,
            mark_funding: true,
            timer_ms: Some(250),
        };
        let session = Session::multi(
            vec![("btc".into(), btc), ("eth".into(), eth)],
            vec![sub, sub],
        );
        let mut wctx = WireContext::default();
        let mut rctx = WireContext::default();
        let mut buf = Vec::new();

        let start = WireRequest::Start {
            session: session.clone(),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: vec![],
            initial_params: BTreeMap::new(),
        };
        encode_request_frame(&mut buf, &start, &mut wctx).unwrap();
        let (mt, fl, len) = parse_header(buf[..8].try_into().unwrap()).unwrap();
        assert_eq!(len, buf.len() - 8);
        let decoded_start = decode_request_payload(mt, fl, &buf[8..], &mut rctx).unwrap();
        assert_eq!(decoded_start, start);

        let batch = StepBatch {
            execution_events: vec![],
            timer_now_ms: Some(1_700_000_000_250),
            mark_funding: vec![MarkFundingEvent {
                instrument_id: btc,
                mark_price: 50_005.5,
                index_price: 50_000.0,
                funding_rate: 0.0001,
                next_funding_ts_ms: 1_700_003_600_000,
                ts_event_ns: 1_700_000_000_000_000_000,
            }],
            quotes: vec![QuoteTick::new(
                btc,
                Price::from("50000.0"),
                Price::from("50000.5"),
                Quantity::from("1.5"),
                Quantity::from("2.0"),
                1_700_000_000_000_000_000u64.into(),
                1_700_000_000_000_000_000u64.into(),
            )],
            trades: vec![],
            book_deltas: vec![],
            book_snapshots: vec![BookSnapshot {
                instrument_id: eth,
                bids: vec![(3000.0, 5.0), (2999.5, 10.0)],
                asks: vec![(3000.5, 4.0)],
                ts_ms: 1_700_000_000_000,
            }],
            bars: vec![],
            gaps: vec![],
        };
        encode_request_frame(
            &mut buf,
            &WireRequest::StepBatch(Box::new(batch.clone())),
            &mut wctx,
        )
        .unwrap();
        assert_eq!(buf[0], WIRE_MAGIC);
        assert_eq!(buf[1], WIRE_VERSION);
        assert_eq!(buf[2], OP_STEP_BATCH);
        assert_eq!(buf[3], FLAG_COMPACT);
        let (mt, fl, _) = parse_header(buf[..8].try_into().unwrap()).unwrap();
        let decoded_batch = decode_request_payload(mt, fl, &buf[8..], &mut rctx).unwrap();
        assert_eq!(decoded_batch, WireRequest::StepBatch(Box::new(batch)));

        let done = WireReply::StepDone {
            trades: vec![
                WireTradeAction {
                    cloid: "S1-1".into(),
                    trade: StrategyTrade::Limit {
                        instrument_id: btc,
                        side: OrderSide::Buy,
                        amount: "0.01".into(),
                        price: "49999.5".into(),
                        tif: Some(StrategyTimeInForce::Alo),
                        sl: None,
                        tp: None,
                        reduce_only: false,
                        ttl_ms: Some(1500),
                        client_order_id: Some("S1-1".into()),
                    },
                },
                WireTradeAction {
                    cloid: "S1-2".into(),
                    trade: StrategyTrade::BatchModify {
                        instrument_id: eth,
                        modifies: vec![StrategyBatchModifyLeg {
                            order_id: "S1-0".into(),
                            price: Some("3001.0".into()),
                            amount: Some("0.5".into()),
                        }],
                        ttl_ms: Some(2000),
                    },
                },
                WireTradeAction {
                    cloid: "S1-3".into(),
                    trade: StrategyTrade::BatchCancel {
                        instrument_id: btc,
                        order_ids: vec!["S1-1".into()],
                    },
                },
            ],
            logs: vec!["quoted".into()],
        };
        encode_reply_frame(&mut buf, &done, &rctx).unwrap();
        assert_eq!(buf[2], OP_STEP_DONE);
        assert_eq!(buf[3], FLAG_COMPACT);
        let (mt, fl, _) = parse_header(buf[..8].try_into().unwrap()).unwrap();
        let decoded_done = decode_reply_payload(mt, fl, &buf[8..], &wctx).unwrap();
        assert_eq!(decoded_done, done);
    }

    #[test]
    fn empty_step_done_is_twelve_bytes_total() {
        let wctx = WireContext::default();
        let mut buf = Vec::new();
        encode_reply_frame(
            &mut buf,
            &WireReply::StepDone {
                trades: vec![],
                logs: vec![],
            },
            &wctx,
        )
        .unwrap();
        assert_eq!(buf.len(), WIRE_HEADER_BYTES + 4);
    }
}
