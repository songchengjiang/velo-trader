//! `strategy_wire` v3 full-binary hot-path transport between `velod` and `velo-runner` (`strategy-host`).

use crate::strategy::{
    BookSnapshot, MarkFundingEvent, StrategyBatchModifyLeg, StrategyBatchOrder,
    StrategyExecutionEvent, StrategyIndicatorSubscriptions, StrategyMarketCallbacks,
    StrategyParamSpec, StrategyQuery, StrategyQueryResult, StrategyTimeInForce, StrategyTrade,
};
use nautilus_model::{
    data::{Bar, BarType, BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BarAggregation, BookAction, OrderSide},
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity, price::PriceRaw, quantity::QuantityRaw},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read, Write},
};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const _: () = assert!(
    size_of::<PriceRaw>() == size_of::<i128>() && size_of::<QuantityRaw>() == size_of::<u128>()
);

pub const WIRE_MAGIC: u8 = 0x57;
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

// velod -> runner & runner -> velod opcodes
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
const OP_STEP_DONE: u8 = 0x10;
const OP_QUERY: u8 = 0x11;
const OP_WARMED: u8 = 0x12;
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

#[must_use]
pub fn encode_token_hex(token: &[u8; WIRE_TOKEN_BYTES]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(WIRE_TOKEN_BYTES * 2);
    for byte in token {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

pub fn decode_token_hex(hex: &str) -> io::Result<[u8; WIRE_TOKEN_BYTES]> {
    let bytes = hex.as_bytes();
    if bytes.len() != WIRE_TOKEN_BYTES * 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Strategy authentication token must be 64 hex characters",
        ));
    }
    let nibble = |b: u8| match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Strategy authentication token contains non-hex characters",
        )),
    };
    let mut out = [0u8; WIRE_TOKEN_BYTES];
    for (byte, &[hi, lo]) in out.iter_mut().zip(bytes.as_chunks::<2>().0) {
        *byte = (nibble(hi)? << 4) | nibble(lo)?;
    }
    Ok(out)
}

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

pub fn validate_bar_bindings(
    session: &Session,
    main: Option<BarType>,
    inputs: &BTreeMap<String, BarType>,
    table: &[BarType],
) -> Result<(), WireError> {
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
        let (mut instrument_table, mut roles, mut tradable_indices) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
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
        let (mut names, mut ids) = (BTreeSet::new(), BTreeSet::new());
        if self.roles.is_empty() && n != 1
            || !self.roles.is_empty()
                && (self.roles.len() != n
                    || self.roles.iter().any(|(name, idx)| {
                        !crate::binding::valid_role_name(name)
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

    pub fn validate_start(
        &self,
        declaration: &StrategyIndicatorSubscriptions,
        main: Option<BarType>,
        inputs: &BTreeMap<String, BarType>,
        table: &[BarType],
    ) -> Result<(), String> {
        validate_bar_bindings(self, main, inputs, table).map_err(|e| e.to_string())?;
        self.validate(table).map_err(|e| e.to_string())?;
        if !declaration.roles.is_empty() || !self.roles.is_empty() {
            let bindings = self
                .roles
                .iter()
                .map(|(name, i)| (name.clone(), self.instrument_table[*i as usize]))
                .collect();
            let mut plan = crate::binding::RolePlan::compile(declaration, &bindings)?
                .ok_or("missing strategy binding")?;
            plan.session.session_id = self.session_id;
            // Preserve non-role runtime subscription flags (e.g. timer_ms / mark_funding) while matching role feeds strictly.
            for (actual, expected) in self
                .subscriptions
                .iter()
                .zip(plan.session.subscriptions.iter_mut())
            {
                expected.mark_funding = actual.mark_funding;
                expected.timer_ms = actual.timer_ms;
            }
            if *self != plan.session || *inputs != plan.bars || main.is_some() {
                return Err("Start does not match role declarations".into());
            }
        } else {
            let r = declaration.inputs;
            for (feed, on) in [
                ("quote", r.quote),
                ("trade", r.trade),
                ("book_deltas", r.book_deltas),
                ("bar", r.bar),
            ] {
                if on {
                    self.indicator_source(None, feed, None, main, inputs)?;
                }
            }
            for tf in &declaration.timeframes {
                self.indicator_source(None, "bar", Some(tf), main, inputs)?;
            }
        }
        for src in declaration.indicator_inputs.values().flatten() {
            let (feed, tf) = src
                .input
                .strip_prefix("bar:")
                .map_or((src.input.as_str(), None), |tf| ("bar", Some(tf)));
            self.indicator_source(Some(&src.role), feed, tf, main, inputs)?;
        }
        Ok(())
    }

    pub fn indicator_source(
        &self,
        target: Option<&str>,
        input: &str,
        timeframe: Option<&str>,
        main: Option<BarType>,
        inputs: &BTreeMap<String, BarType>,
    ) -> Result<(InstrumentId, Option<BarType>), String> {
        let id = self.resolve(target)?;
        let bar = if input == "bar" {
            let bt = match timeframe {
                Some(tf) => inputs
                    .get(&format!("{id}/{tf}"))
                    .or_else(|| inputs.get(tf))
                    .copied(),
                None => main,
            };
            Some(
                bt.filter(|bt| bt.instrument_id() == id)
                    .ok_or("Strategy bar indicator has no timeframe for this instrument")?,
            )
        } else {
            None
        };
        self.index(id, |s| match input {
            "bar" => s.bar,
            "quote" => s.quote,
            "book_deltas" => s.book_deltas,
            "trade" => s.trade,
            _ => false,
        })
        .map_err(|e| e.to_string())?;
        Ok((id, bar))
    }

    fn raw_index(&self, id: InstrumentId) -> Result<usize, WireError> {
        self.instrument_table
            .iter()
            .position(|x| *x == id)
            .ok_or_else(|| {
                self.instrument_table
                    .first()
                    .copied()
                    .map_or(WireError::NotBound, |expected| {
                        WireError::InstrumentMismatch {
                            expected,
                            actual: id,
                        }
                    })
            })
    }

    pub fn index(
        &self,
        id: InstrumentId,
        allowed: impl FnOnce(&StrategyMarketCallbacks) -> bool,
    ) -> Result<u16, WireError> {
        let i = self.raw_index(id)?;
        if !self.subscriptions.get(i).is_some_and(allowed) {
            return Err(WireError::Protocol("unsubscribed source"));
        }
        u16::try_from(i).map_err(|_| WireError::Protocol("instrument index overflow"))
    }

    pub fn any_index(&self, id: InstrumentId) -> Result<u16, WireError> {
        u16::try_from(self.raw_index(id)?)
            .map_err(|_| WireError::Protocol("instrument index overflow"))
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
                .find(|(r, _)| r == s && !crate::binding::is_canonical_instrument_id(s))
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
        let idx = self
            .bar_type_table
            .iter()
            .position(|e| *e == bar_type)
            .ok_or(WireError::UnknownBarType(bar_type))?;
        u16::try_from(idx).map_err(|_| WireError::Protocol("bar_type_table exceeds u16::MAX"))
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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireTradeAction {
    pub cloid: String,
    pub trade: StrategyTrade,
}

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
    Warmed(Vec<String>),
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

// Low-level little-endian binary reader/writer helpers

macro_rules! read_le_methods {
    ($($name:ident -> $ty:ty),* $(,)?) => {
        $(#[inline] fn $name(&mut self) -> Result<$ty, WireError> {
            Ok(<$ty>::from_le_bytes(self.read_bytes(size_of::<$ty>())?.try_into().unwrap()))
        })*
    };
}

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
    read_le_methods!(read_u16 -> u16, read_u32 -> u32, read_u64 -> u64, read_i128 -> i128, read_u128 -> u128, read_f64 -> f64);
    #[inline]
    fn read_price(&mut self) -> Result<Price, WireError> {
        Ok(Price::from_raw(self.read_i128()?, self.read_u8()?))
    }
    #[inline]
    fn read_qty(&mut self) -> Result<Quantity, WireError> {
        Ok(Quantity::from_raw(self.read_u128()?, self.read_u8()?))
    }
    #[inline]
    fn read_if<T>(
        &mut self,
        c: bool,
        f: impl FnOnce(&mut Self) -> Result<T, WireError>,
    ) -> Result<Option<T>, WireError> {
        if c { Ok(Some(f(self)?)) } else { Ok(None) }
    }
    #[inline]
    fn read_str(&mut self) -> Result<String, WireError> {
        let len = usize::from(self.read_u16()?);
        std::str::from_utf8(self.read_bytes(len)?)
            .map(str::to_owned)
            .map_err(|_| WireError::InvalidPayload("invalid UTF-8 string".into()))
    }
    #[inline]
    fn read_opt_str(&mut self) -> Result<Option<String>, WireError> {
        let p = self.read_u8()?;
        self.read_if(p != 0, Self::read_str)
    }
    #[inline]
    fn read_u32_bytes(&mut self) -> Result<&'a [u8], WireError> {
        let n = self.read_u32()? as usize;
        self.read_bytes(n)
    }
    fn read_u16_vec<T>(
        &mut self,
        mut f: impl FnMut(&mut Self) -> Result<T, WireError>,
    ) -> Result<Vec<T>, WireError> {
        let n = usize::from(self.read_u16()?);
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(f(self)?);
        }
        Ok(out)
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
fn put_u16(b: &mut Vec<u8>, v: u16) {
    b.extend_from_slice(&v.to_le_bytes());
}
#[inline]
fn put_u32(b: &mut Vec<u8>, v: u32) {
    b.extend_from_slice(&v.to_le_bytes());
}
#[inline]
fn put_u64(b: &mut Vec<u8>, v: u64) {
    b.extend_from_slice(&v.to_le_bytes());
}
#[inline]
fn put_f64(b: &mut Vec<u8>, v: f64) {
    b.extend_from_slice(&v.to_le_bytes());
}
#[inline]
fn put_price(b: &mut Vec<u8>, p: Price) {
    b.extend_from_slice(&p.raw().to_le_bytes());
    b.push(p.precision);
}
#[inline]
fn put_qty(b: &mut Vec<u8>, q: Quantity) {
    b.extend_from_slice(&q.raw().to_le_bytes());
    b.push(q.precision);
}
#[inline]
fn put_opt_ttl(b: &mut Vec<u8>, ttl: Option<u64>) {
    b.push(u8::from(ttl.is_some()));
    if let Some(t) = ttl {
        put_u64(b, t);
    }
}
#[inline]
fn put_ro_ttl(b: &mut Vec<u8>, ro: bool, ttl: Option<u64>) {
    b.push(u8::from(ro) | (u8::from(ttl.is_some()) << 1));
    if let Some(t) = ttl {
        put_u64(b, t);
    }
}

#[inline]
fn write_str(buf: &mut Vec<u8>, s: &str) -> Result<(), WireError> {
    let bytes = s.as_bytes();
    put_u16(
        buf,
        u16::try_from(bytes.len())
            .map_err(|_| WireError::InvalidPayload("string exceeds u16::MAX".into()))?,
    );
    buf.extend_from_slice(bytes);
    Ok(())
}
#[inline]
fn write_opt_str(buf: &mut Vec<u8>, s: Option<&str>) -> Result<(), WireError> {
    match s {
        None => {
            buf.push(0);
            Ok(())
        }
        Some(v) => {
            buf.push(1);
            write_str(buf, v)
        }
    }
}
#[inline]
fn write_u16_len(buf: &mut Vec<u8>, len: usize) -> Result<(), WireError> {
    put_u16(
        buf,
        u16::try_from(len)
            .map_err(|_| WireError::InvalidPayload("collection exceeds u16::MAX".into()))?,
    );
    Ok(())
}
fn write_u16_vec<T>(
    buf: &mut Vec<u8>,
    items: &[T],
    mut f: impl FnMut(&mut Vec<u8>, &T) -> Result<(), WireError>,
) -> Result<(), WireError> {
    write_u16_len(buf, items.len())?;
    for item in items {
        f(buf, item)?;
    }
    Ok(())
}

// Compact binary TradeAction codec (shared with V8 DataView fast path)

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
fn read_ro_ttl(r: &mut BinReader<'_>) -> Result<(bool, Option<u64>), WireError> {
    let f = r.read_u8()?;
    Ok(((f & 1) != 0, r.read_if((f & 2) != 0, BinReader::read_u64)?))
}
fn read_opt_ttl(r: &mut BinReader<'_>) -> Result<Option<u64>, WireError> {
    let f = r.read_u8()?;
    r.read_if((f & 1) != 0, BinReader::read_u64)
}
fn put_trade_hdr(buf: &mut Vec<u8>, tag: u8, idx: u16, cloid: &str) -> Result<(), WireError> {
    buf.push(tag);
    put_u16(buf, idx);
    write_str(buf, cloid)
}

fn encode_batch_leg(buf: &mut Vec<u8>, leg: &StrategyBatchOrder) -> Result<(), WireError> {
    match leg {
        StrategyBatchOrder::Market {
            side,
            amount,
            slippage_bps,
            reduce_only,
        } => {
            buf.extend_from_slice(&[
                1,
                encode_side(*side),
                u8::from(*reduce_only) | (u8::from(slippage_bps.is_some()) << 1),
            ]);
            if let Some(bps) = slippage_bps {
                put_u32(buf, *bps);
            }
            write_str(buf, amount)
        }
        StrategyBatchOrder::Limit {
            side,
            amount,
            price,
            tif,
            reduce_only,
        } => {
            buf.extend_from_slice(&[
                2,
                encode_side(*side),
                encode_tif(*tif),
                u8::from(*reduce_only),
            ]);
            write_str(buf, amount)?;
            write_str(buf, price)
        }
        StrategyBatchOrder::Stop {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        }
        | StrategyBatchOrder::Take {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        } => {
            buf.extend_from_slice(&[
                if matches!(leg, StrategyBatchOrder::Stop { .. }) {
                    3
                } else {
                    4
                },
                encode_side(*side),
                u8::from(*reduce_only),
            ]);
            write_str(buf, amount)?;
            write_str(buf, trigger)?;
            write_opt_str(buf, limit_price.as_deref())
        }
    }
}

fn decode_batch_leg(r: &mut BinReader<'_>) -> Result<StrategyBatchOrder, WireError> {
    match r.read_u8()? {
        1 => {
            let (side, lf) = (decode_side(r.read_u8()?)?, r.read_u8()?);
            let slippage_bps = r.read_if((lf & 2) != 0, BinReader::read_u32)?;
            Ok(StrategyBatchOrder::Market {
                side,
                amount: r.read_str()?,
                slippage_bps,
                reduce_only: (lf & 1) != 0,
            })
        }
        2 => {
            let (side, tif, reduce_only) = (
                decode_side(r.read_u8()?)?,
                decode_tif(r.read_u8()?)?,
                r.read_u8()? != 0,
            );
            Ok(StrategyBatchOrder::Limit {
                side,
                amount: r.read_str()?,
                price: r.read_str()?,
                tif,
                reduce_only,
            })
        }
        tag @ (3 | 4) => {
            let (side, reduce_only, amount, trigger, limit_price) = (
                decode_side(r.read_u8()?)?,
                r.read_u8()? != 0,
                r.read_str()?,
                r.read_str()?,
                r.read_opt_str()?,
            );
            Ok(if tag == 3 {
                StrategyBatchOrder::Stop {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                }
            } else {
                StrategyBatchOrder::Take {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                }
            })
        }
        value => Err(WireError::InvalidEnumDiscriminant {
            kind: "StrategyBatchOrder",
            value,
        }),
    }
}

pub fn encode_trade_action_binary(
    buf: &mut Vec<u8>,
    action: &WireTradeAction,
    session: &Session,
) -> Result<(), WireError> {
    let idx = match action.trade.target() {
        Some(id) => session.any_index(id)?,
        None => 0,
    };
    let cloid = action.cloid.as_str();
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
            put_trade_hdr(buf, TRADE_TAG_MARKET, idx, cloid)?;
            buf.extend_from_slice(&[
                encode_side(*side),
                u8::from(*reduce_only)
                    | (u8::from(slippage_bps.is_some()) << 1)
                    | (u8::from(ttl_ms.is_some()) << 2),
            ]);
            if let Some(bps) = slippage_bps {
                put_u32(buf, *bps);
            }
            if let Some(ttl) = ttl_ms {
                put_u64(buf, *ttl);
            }
            write_str(buf, amount)?;
            write_opt_str(buf, sl.as_deref())?;
            write_opt_str(buf, tp.as_deref())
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
            put_trade_hdr(buf, TRADE_TAG_LIMIT, idx, cloid)?;
            buf.extend_from_slice(&[encode_side(*side), encode_tif(*tif)]);
            put_ro_ttl(buf, *reduce_only, *ttl_ms);
            write_str(buf, amount)?;
            write_str(buf, price)?;
            write_opt_str(buf, sl.as_deref())?;
            write_opt_str(buf, tp.as_deref())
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
            put_trade_hdr(buf, TRADE_TAG_STOP, idx, cloid)?;
            buf.push(encode_side(*side));
            put_ro_ttl(buf, *reduce_only, *ttl_ms);
            write_opt_str(buf, amount.as_deref())?;
            write_str(buf, trigger)?;
            write_opt_str(buf, limit_price.as_deref())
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
            put_trade_hdr(buf, TRADE_TAG_TAKE, idx, cloid)?;
            buf.push(encode_side(*side));
            put_ro_ttl(buf, *reduce_only, *ttl_ms);
            write_str(buf, amount)?;
            write_str(buf, trigger)?;
            write_opt_str(buf, limit_price.as_deref())
        }
        StrategyTrade::Cancel { order_id, .. } => {
            put_trade_hdr(buf, TRADE_TAG_CANCEL, idx, cloid)?;
            write_str(buf, order_id)
        }
        StrategyTrade::BatchCancel { order_ids, .. } => {
            put_trade_hdr(buf, TRADE_TAG_BATCH_CANCEL, idx, cloid)?;
            write_u16_vec(buf, order_ids, |b, oid| write_str(b, oid))
        }
        StrategyTrade::Amend {
            order_id,
            price,
            amount,
            ttl_ms,
            ..
        } => {
            put_trade_hdr(buf, TRADE_TAG_AMEND, idx, cloid)?;
            put_opt_ttl(buf, *ttl_ms);
            write_str(buf, order_id)?;
            write_opt_str(buf, price.as_deref())?;
            write_opt_str(buf, amount.as_deref())
        }
        StrategyTrade::BatchModify {
            modifies, ttl_ms, ..
        } => {
            put_trade_hdr(buf, TRADE_TAG_BATCH_MODIFY, idx, cloid)?;
            put_opt_ttl(buf, *ttl_ms);
            write_u16_vec(buf, modifies, |b, l| {
                write_str(b, &l.order_id)?;
                write_opt_str(b, l.price.as_deref())?;
                write_opt_str(b, l.amount.as_deref())
            })
        }
        StrategyTrade::CancelAll { .. } => put_trade_hdr(buf, TRADE_TAG_CANCEL_ALL, idx, cloid),
        StrategyTrade::CancelAllOwned {} => {
            put_trade_hdr(buf, TRADE_TAG_CANCEL_ALL_OWNED, 0, cloid)
        }
        StrategyTrade::Close { amount, ttl_ms, .. } => {
            put_trade_hdr(buf, TRADE_TAG_CLOSE, idx, cloid)?;
            put_opt_ttl(buf, *ttl_ms);
            write_opt_str(buf, amount.as_deref())
        }
        StrategyTrade::Batch { orders, ttl_ms, .. } => {
            put_trade_hdr(buf, TRADE_TAG_BATCH, idx, cloid)?;
            put_opt_ttl(buf, *ttl_ms);
            write_u16_vec(buf, orders, encode_batch_leg)
        }
    }
}

pub fn decode_trade_action_binary(
    bytes: &[u8],
    session: &Session,
) -> Result<WireTradeAction, WireError> {
    let mut r = BinReader::new(bytes);
    let action = read_trade_action(&mut r, session)?;
    r.ensure_eof()?;
    Ok(action)
}

fn read_trade_action(
    r: &mut BinReader<'_>,
    session: &Session,
) -> Result<WireTradeAction, WireError> {
    let (tag, inst_idx, cloid) = (r.read_u8()?, r.read_u16()?, r.read_str()?);
    let client_order_id = (!cloid.is_empty()).then(|| cloid.clone());
    let inst = || {
        session
            .instrument_table
            .get(usize::from(inst_idx))
            .copied()
            .ok_or(WireError::Protocol("trade instrument index out of range"))
    };
    let trade = match tag {
        TRADE_TAG_MARKET => {
            let (instrument_id, side, f) = (inst()?, decode_side(r.read_u8()?)?, r.read_u8()?);
            let (slippage_bps, ttl_ms) = (
                r.read_if((f & 2) != 0, BinReader::read_u32)?,
                r.read_if((f & 4) != 0, BinReader::read_u64)?,
            );
            StrategyTrade::Market {
                instrument_id,
                side,
                amount: r.read_str()?,
                slippage_bps,
                sl: r.read_opt_str()?,
                tp: r.read_opt_str()?,
                reduce_only: (f & 1) != 0,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_LIMIT => {
            let (instrument_id, side, tif) = (
                inst()?,
                decode_side(r.read_u8()?)?,
                decode_tif(r.read_u8()?)?,
            );
            let (reduce_only, ttl_ms) = read_ro_ttl(r)?;
            StrategyTrade::Limit {
                instrument_id,
                side,
                amount: r.read_str()?,
                price: r.read_str()?,
                tif,
                sl: r.read_opt_str()?,
                tp: r.read_opt_str()?,
                reduce_only,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_STOP => {
            let (instrument_id, side) = (inst()?, decode_side(r.read_u8()?)?);
            let (reduce_only, ttl_ms) = read_ro_ttl(r)?;
            StrategyTrade::Stop {
                instrument_id,
                side,
                amount: r.read_opt_str()?,
                trigger: r.read_str()?,
                limit_price: r.read_opt_str()?,
                reduce_only,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_TAKE => {
            let (instrument_id, side) = (inst()?, decode_side(r.read_u8()?)?);
            let (reduce_only, ttl_ms) = read_ro_ttl(r)?;
            StrategyTrade::Take {
                instrument_id,
                side,
                amount: r.read_str()?,
                trigger: r.read_str()?,
                limit_price: r.read_opt_str()?,
                reduce_only,
                ttl_ms,
                client_order_id,
            }
        }
        TRADE_TAG_CANCEL => StrategyTrade::Cancel {
            instrument_id: inst()?,
            order_id: r.read_str()?,
        },
        TRADE_TAG_BATCH_CANCEL => StrategyTrade::BatchCancel {
            instrument_id: inst()?,
            order_ids: r.read_u16_vec(BinReader::read_str)?,
        },
        TRADE_TAG_AMEND => StrategyTrade::Amend {
            instrument_id: inst()?,
            ttl_ms: read_opt_ttl(r)?,
            order_id: r.read_str()?,
            price: r.read_opt_str()?,
            amount: r.read_opt_str()?,
        },
        TRADE_TAG_BATCH_MODIFY => StrategyTrade::BatchModify {
            instrument_id: inst()?,
            ttl_ms: read_opt_ttl(r)?,
            modifies: r.read_u16_vec(|r| {
                Ok(StrategyBatchModifyLeg {
                    order_id: r.read_str()?,
                    price: r.read_opt_str()?,
                    amount: r.read_opt_str()?,
                })
            })?,
        },
        TRADE_TAG_CANCEL_ALL => StrategyTrade::CancelAll {
            instrument_id: inst()?,
        },
        TRADE_TAG_CANCEL_ALL_OWNED => StrategyTrade::CancelAllOwned {},
        TRADE_TAG_CLOSE => StrategyTrade::Close {
            instrument_id: inst()?,
            ttl_ms: read_opt_ttl(r)?,
            amount: r.read_opt_str()?,
            client_order_id,
        },
        TRADE_TAG_BATCH => StrategyTrade::Batch {
            instrument_id: inst()?,
            ttl_ms: read_opt_ttl(r)?,
            orders: r.read_u16_vec(decode_batch_leg)?,
            client_order_id,
        },
        value => {
            return Err(WireError::InvalidEnumDiscriminant {
                kind: "TradeAction",
                value,
            });
        }
    };
    Ok(WireTradeAction { cloid, trade })
}

// Compact binary market/event codecs

fn enc_quote(buf: &mut Vec<u8>, s: &Session, q: &QuoteTick) -> Result<(), WireError> {
    put_u16(buf, s.index(q.instrument_id, |c| c.quote)?);
    put_price(buf, q.bid_price);
    put_price(buf, q.ask_price);
    put_qty(buf, q.bid_size);
    put_qty(buf, q.ask_size);
    put_u64(buf, q.ts_event.as_u64());
    put_u64(buf, q.ts_init.as_u64());
    Ok(())
}
fn dec_quote(ctx: &WireContext, r: &mut BinReader<'_>) -> Result<QuoteTick, WireError> {
    let id = ctx.instrument_at(r.read_u16()?, |c| c.quote)?;
    Ok(QuoteTick::new(
        id,
        r.read_price()?,
        r.read_price()?,
        r.read_qty()?,
        r.read_qty()?,
        r.read_u64()?.into(),
        r.read_u64()?.into(),
    ))
}

fn enc_trade(buf: &mut Vec<u8>, s: &Session, t: &TradeTick) -> Result<(), WireError> {
    put_u16(buf, s.index(t.instrument_id, |c| c.trade)?);
    put_price(buf, t.price);
    put_qty(buf, t.size);
    buf.push(match t.aggressor_side {
        AggressorSide::NoAggressor => 0,
        AggressorSide::Buy => 1,
        AggressorSide::Sell => 2,
    });
    put_u64(buf, t.ts_event.as_u64());
    put_u64(buf, t.ts_init.as_u64());
    write_str(buf, t.trade_id.as_str())
}
fn dec_trade(ctx: &WireContext, r: &mut BinReader<'_>) -> Result<TradeTick, WireError> {
    let (id, price, size) = (
        ctx.instrument_at(r.read_u16()?, |c| c.trade)?,
        r.read_price()?,
        r.read_qty()?,
    );
    let side = match r.read_u8()? {
        0 => AggressorSide::NoAggressor,
        1 => AggressorSide::Buy,
        2 => AggressorSide::Sell,
        value => {
            return Err(WireError::InvalidEnumDiscriminant {
                kind: "AggressorSide",
                value,
            });
        }
    };
    let (ts_event, ts_init) = (r.read_u64()?.into(), r.read_u64()?.into());
    Ok(TradeTick::new(
        id,
        price,
        size,
        side,
        TradeId::from(r.read_str()?.as_str()),
        ts_event,
        ts_init,
    ))
}

fn enc_deltas(buf: &mut Vec<u8>, s: &Session, deltas: &OrderBookDeltas) -> Result<(), WireError> {
    put_u16(buf, s.index(deltas.instrument_id, |c| c.book_deltas)?);
    buf.push(deltas.flags);
    put_u64(buf, deltas.sequence);
    put_u64(buf, deltas.ts_event.as_u64());
    put_u64(buf, deltas.ts_init.as_u64());
    put_u32(
        buf,
        u32::try_from(deltas.deltas.len())
            .map_err(|_| WireError::InvalidPayload("book delta count exceeds u32::MAX".into()))?,
    );
    for d in &deltas.deltas {
        if d.instrument_id != deltas.instrument_id {
            return Err(WireError::InstrumentMismatch {
                expected: deltas.instrument_id,
                actual: d.instrument_id,
            });
        }
        buf.push(match d.action {
            BookAction::Add => 1,
            BookAction::Update => 2,
            BookAction::Delete => 3,
            BookAction::Clear => 4,
        });
        buf.push(match d.order.side {
            None => 0,
            Some(OrderSide::Buy) => 1,
            Some(OrderSide::Sell) => 2,
        });
        put_price(buf, d.order.price);
        put_qty(buf, d.order.size);
        put_u64(buf, d.order.order_id);
        buf.push(d.flags);
        put_u64(buf, d.sequence);
        put_u64(buf, d.ts_event.as_u64());
        put_u64(buf, d.ts_init.as_u64());
    }
    Ok(())
}
fn dec_deltas(ctx: &WireContext, r: &mut BinReader<'_>) -> Result<OrderBookDeltas, WireError> {
    let id = ctx.instrument_at(r.read_u16()?, |c| c.book_deltas)?;
    let (flags, sequence, ts_event, ts_init) = (
        r.read_u8()?,
        r.read_u64()?,
        r.read_u64()?.into(),
        r.read_u64()?.into(),
    );
    let count = r.read_u32()? as usize;
    let mut deltas = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let action = match r.read_u8()? {
            1 => BookAction::Add,
            2 => BookAction::Update,
            3 => BookAction::Delete,
            4 => BookAction::Clear,
            value => {
                return Err(WireError::InvalidEnumDiscriminant {
                    kind: "BookAction",
                    value,
                });
            }
        };
        let side = match r.read_u8()? {
            0 => None,
            1 => Some(OrderSide::Buy),
            2 => Some(OrderSide::Sell),
            value => {
                return Err(WireError::InvalidEnumDiscriminant {
                    kind: "OrderSide",
                    value,
                });
            }
        };
        let order = BookOrder {
            side,
            price: r.read_price()?,
            size: r.read_qty()?,
            order_id: r.read_u64()?,
        };
        deltas.push(OrderBookDelta::new(
            id,
            action,
            order,
            r.read_u8()?,
            r.read_u64()?,
            r.read_u64()?.into(),
            r.read_u64()?.into(),
        ));
    }
    let mut out = OrderBookDeltas::new(id, deltas);
    out.flags = flags;
    out.sequence = sequence;
    out.ts_event = ts_event;
    out.ts_init = ts_init;
    Ok(out)
}

fn enc_bar(buf: &mut Vec<u8>, ctx: &WireContext, bar: &Bar) -> Result<(), WireError> {
    ctx.session()?.index(bar.instrument_id(), |c| c.bar)?;
    put_u16(buf, ctx.bar_type_index(bar.bar_type)?);
    put_price(buf, bar.open);
    put_price(buf, bar.high);
    put_price(buf, bar.low);
    put_price(buf, bar.close);
    put_qty(buf, bar.volume);
    put_u64(buf, bar.ts_event.as_u64());
    put_u64(buf, bar.ts_init.as_u64());
    Ok(())
}
fn dec_bar(ctx: &WireContext, r: &mut BinReader<'_>) -> Result<Bar, WireError> {
    let bt = ctx.bar_type_at(r.read_u16()?)?;
    let bar = Bar::new(
        bt,
        r.read_price()?,
        r.read_price()?,
        r.read_price()?,
        r.read_price()?,
        r.read_qty()?,
        r.read_u64()?.into(),
        r.read_u64()?.into(),
    );
    ctx.session()?.index(bar.instrument_id(), |c| c.bar)?;
    Ok(bar)
}

fn enc_mf(buf: &mut Vec<u8>, s: &Session, mf: &MarkFundingEvent) -> Result<(), WireError> {
    put_u16(buf, s.any_index(mf.instrument_id)?);
    put_f64(buf, mf.mark_price);
    put_f64(buf, mf.index_price);
    put_f64(buf, mf.funding_rate);
    put_u64(buf, mf.next_funding_ts_ms);
    put_u64(buf, mf.ts_event_ns);
    Ok(())
}
fn dec_mf(ctx: &WireContext, r: &mut BinReader<'_>) -> Result<MarkFundingEvent, WireError> {
    let instrument_id = ctx.instrument_at(r.read_u16()?, |_| true)?;
    Ok(MarkFundingEvent {
        instrument_id,
        mark_price: r.read_f64()?,
        index_price: r.read_f64()?,
        funding_rate: r.read_f64()?,
        next_funding_ts_ms: r.read_u64()?,
        ts_event_ns: r.read_u64()?,
    })
}

fn enc_snap(buf: &mut Vec<u8>, s: &Session, snap: &BookSnapshot) -> Result<(), WireError> {
    put_u16(buf, s.any_index(snap.instrument_id)?);
    put_u64(buf, snap.ts_ms);
    let levels = |b: &mut Vec<u8>, lvls: &[(f64, f64)]| {
        write_u16_vec(b, lvls, |b, &(px, sz)| {
            put_f64(b, px);
            put_f64(b, sz);
            Ok(())
        })
    };
    levels(buf, &snap.bids)?;
    levels(buf, &snap.asks)
}
fn dec_snap(ctx: &WireContext, r: &mut BinReader<'_>) -> Result<BookSnapshot, WireError> {
    let (instrument_id, ts_ms) = (ctx.instrument_at(r.read_u16()?, |_| true)?, r.read_u64()?);
    let bids = r.read_u16_vec(|r| Ok((r.read_f64()?, r.read_f64()?)))?;
    let asks = r.read_u16_vec(|r| Ok((r.read_f64()?, r.read_f64()?)))?;
    Ok(BookSnapshot {
        instrument_id,
        bids,
        asks,
        ts_ms,
    })
}

fn enc_gap(
    buf: &mut Vec<u8>,
    ctx: &WireContext,
    instrument_id: InstrumentId,
    source: InputGap,
) -> Result<(), WireError> {
    put_u16(
        buf,
        ctx.session()?.index(instrument_id, |s| source.allowed(s))?,
    );
    match source {
        InputGap::Quote => buf.push(1),
        InputGap::Trade => buf.push(2),
        InputGap::BookDeltas => buf.push(3),
        InputGap::Bar(bt) => {
            if bt.instrument_id() != instrument_id {
                return Err(WireError::UnknownBarType(bt));
            }
            let bt_idx = ctx.bar_type_index(bt)?;
            buf.push(4);
            put_u16(buf, bt_idx);
        }
    }
    Ok(())
}
fn dec_gap(
    ctx: &WireContext,
    r: &mut BinReader<'_>,
) -> Result<(InstrumentId, InputGap), WireError> {
    let idx = r.read_u16()?;
    let source = match r.read_u8()? {
        1 => InputGap::Quote,
        2 => InputGap::Trade,
        3 => InputGap::BookDeltas,
        4 => InputGap::Bar(ctx.bar_type_at(r.read_u16()?)?),
        value => {
            return Err(WireError::InvalidEnumDiscriminant {
                kind: "InputGap",
                value,
            });
        }
    };
    let instrument_id = ctx.instrument_at(idx, |s| source.allowed(s))?;
    if let InputGap::Bar(bt) = source
        && bt.instrument_id() != instrument_id
    {
        return Err(WireError::UnknownBarType(bt));
    }
    Ok((instrument_id, source))
}

fn enc_exec(buf: &mut Vec<u8>, ev: &StrategyExecutionEvent) -> Result<(), WireError> {
    let raw = rmp_serde::to_vec_named(ev)?;
    put_u32(
        buf,
        u32::try_from(raw.len())
            .map_err(|_| WireError::InvalidPayload("exec event exceeds u32::MAX".into()))?,
    );
    buf.extend_from_slice(&raw);
    Ok(())
}
fn dec_exec(r: &mut BinReader<'_>) -> Result<StrategyExecutionEvent, WireError> {
    Ok(rmp_serde::from_slice(r.read_u32_bytes()?)?)
}

// Cold-path control payloads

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

// Frame encode / decode

fn is_stamped_request(msg_type: u8) -> bool {
    matches!(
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
    )
}

fn encode_step_batch_body(
    buf: &mut Vec<u8>,
    batch: &StepBatch,
    context: &WireContext,
) -> Result<(), WireError> {
    let s = context.session()?;
    write_u16_vec(buf, &batch.execution_events, enc_exec)?;
    put_opt_ttl(buf, batch.timer_now_ms);
    write_u16_vec(buf, &batch.mark_funding, |b, x| enc_mf(b, s, x))?;
    write_u16_vec(buf, &batch.quotes, |b, x| enc_quote(b, s, x))?;
    write_u16_vec(buf, &batch.trades, |b, x| enc_trade(b, s, x))?;
    write_u16_vec(buf, &batch.book_deltas, |b, x| enc_deltas(b, s, x))?;
    write_u16_vec(buf, &batch.book_snapshots, |b, x| enc_snap(b, s, x))?;
    write_u16_vec(buf, &batch.bars, |b, x| enc_bar(b, context, x))?;
    write_u16_vec(buf, &batch.gaps, |b, &(id, src)| {
        enc_gap(b, context, id, src)
    })
}

pub fn encode_step_batch_frame(
    buf: &mut Vec<u8>,
    batch: &StepBatch,
    context: &WireContext,
) -> Result<(), WireError> {
    buf.clear();
    buf.resize(WIRE_HEADER_BYTES, 0);
    encode_step_batch_body(buf, batch, context)?;
    buf.extend_from_slice(&context.stamp);
    finalize_header(buf, OP_STEP_BATCH, FLAG_COMPACT)
}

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
            encode_step_batch_body(buf, batch, context)?;
            (OP_STEP_BATCH, FLAG_COMPACT)
        }
        WireRequest::QueryResult { id, result } => {
            context.session()?;
            rmp_serde::encode::write_named(
                buf,
                &WireQueryResultPayload {
                    stamp: context.stamp,
                    id: *id,
                    result: result.clone(),
                },
            )?;
            (OP_QUERY_REPLY, FLAG_MSGPACK)
        }
        WireRequest::Quote(q) => {
            enc_quote(buf, context.session()?, q)?;
            (OP_QUOTE, FLAG_COMPACT)
        }
        WireRequest::TradeTick(t) => {
            enc_trade(buf, context.session()?, t)?;
            (OP_TRADE_TICK, FLAG_COMPACT)
        }
        WireRequest::BookDeltas(d) => {
            enc_deltas(buf, context.session()?, d)?;
            (OP_BOOK_DELTAS, FLAG_COMPACT)
        }
        WireRequest::Bar(bar) => {
            enc_bar(buf, context, bar)?;
            (OP_BAR, FLAG_COMPACT)
        }
        WireRequest::TimerTick(ts) => {
            context.session()?;
            put_u64(buf, *ts);
            (OP_TIMER_TICK, FLAG_COMPACT)
        }
        WireRequest::MarkFunding(mf) => {
            enc_mf(buf, context.session()?, mf)?;
            (OP_MARK_FUNDING, FLAG_COMPACT)
        }
        WireRequest::BookSnapshot(snap) => {
            enc_snap(buf, context.session()?, snap)?;
            (OP_BOOK_SNAPSHOT, FLAG_COMPACT)
        }
        WireRequest::Execution(ev) => {
            context.session()?;
            enc_exec(buf, ev)?;
            (OP_EXECUTION, FLAG_COMPACT)
        }
        WireRequest::InputGap {
            instrument_id,
            source,
        } => {
            enc_gap(buf, context, *instrument_id, *source)?;
            (OP_INPUT_GAP, FLAG_COMPACT)
        }
        WireRequest::Warmup(enabled) => {
            context.session()?;
            buf.push(u8::from(*enabled));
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
            rmp_serde::encode::write_named(
                buf,
                &WireStartPayload {
                    session: session.clone(),
                    bar_type: *bar_type,
                    indicator_bars: indicator_bars.clone(),
                    bar_type_table: bar_type_table.clone(),
                    initial_params: initial_params.clone(),
                },
            )?;
            pending_bind = Some((session, *bar_type, indicator_bars, bar_type_table));
            (OP_START, FLAG_MSGPACK)
        }
        WireRequest::UpdateParams {
            updates,
            expected_version,
        } => {
            rmp_serde::encode::write_named(
                buf,
                &WireUpdateParamsPayload {
                    updates: updates.clone(),
                    expected_version: *expected_version,
                },
            )?;
            (OP_UPDATE_PARAMS, FLAG_MSGPACK)
        }
        WireRequest::Stop => (OP_STOP, FLAG_COMPACT),
        WireRequest::FinishStop => (OP_FINISH_STOP, FLAG_COMPACT),
    };
    if is_stamped_request(msg_type) {
        buf.extend_from_slice(&context.stamp);
    }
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
                let s = context.session()?;
                for action in trades {
                    encode_trade_action_binary(buf, action, s)?;
                }
            }
            write_u16_vec(buf, logs, |b, line| write_str(b, line))?;
            (OP_STEP_DONE, FLAG_COMPACT)
        }
        WireReply::Warmed(aliases) => {
            write_u16_vec(buf, aliases, |b, a| write_str(b, a))?;
            (OP_WARMED, FLAG_COMPACT)
        }
        WireReply::Query { id, query } => {
            rmp_serde::encode::write_named(
                buf,
                &WireQueryPayload {
                    id: *id,
                    query: query.clone(),
                },
            )?;
            (OP_QUERY, FLAG_MSGPACK)
        }
        WireReply::Ready {
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
        } => {
            rmp_serde::encode::write_named(
                buf,
                &WireReadyPayload {
                    callbacks: *callbacks,
                    indicators: indicators.clone(),
                    execution_callbacks: *execution_callbacks,
                    param_schema: param_schema.clone(),
                    initial_params: initial_params.clone(),
                },
            )?;
            (OP_READY, FLAG_MSGPACK)
        }
        WireReply::ParamsUpdated {
            version,
            params,
            logs,
        } => {
            rmp_serde::encode::write_named(
                buf,
                &WireParamsUpdatedPayload {
                    version: *version,
                    params: params.clone(),
                    logs: logs.clone(),
                },
            )?;
            (OP_PARAMS_UPDATED, FLAG_MSGPACK)
        }
        WireReply::Failed { message } => {
            let bytes = message.as_bytes();
            put_u32(
                buf,
                u32::try_from(bytes.len())
                    .map_err(|_| WireError::InvalidPayload("error message too long".into()))?,
            );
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
    let (msg_type, flags) = (header[2], header[3]);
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

fn decode_compact<T>(
    msg_type: u8,
    flags: u8,
    payload: &[u8],
    f: impl FnOnce(&mut BinReader<'_>) -> Result<T, WireError>,
) -> Result<T, WireError> {
    expect_flags(msg_type, flags, FLAG_COMPACT)?;
    let mut r = BinReader::new(payload);
    let val = f(&mut r)?;
    r.ensure_eof()?;
    Ok(val)
}

fn decode_msgpack_frame<T: serde::de::DeserializeOwned>(
    msg_type: u8,
    flags: u8,
    payload: &[u8],
) -> Result<T, WireError> {
    expect_flags(msg_type, flags, FLAG_MSGPACK)?;
    let mut cursor = io::Cursor::new(payload);
    let value = T::deserialize(&mut rmp_serde::Deserializer::new(&mut cursor))?;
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
    let payload = if is_stamped_request(msg_type) {
        context.session()?;
        payload
            .strip_suffix(&context.stamp)
            .ok_or(WireError::Protocol("stale market frame or table mismatch"))?
    } else {
        payload
    };
    match msg_type {
        OP_STEP_BATCH => decode_compact(msg_type, flags, payload, |r| {
            Ok(WireRequest::StepBatch(Box::new(StepBatch {
                execution_events: r.read_u16_vec(dec_exec)?,
                timer_now_ms: {
                    let p = r.read_u8()?;
                    r.read_if(p != 0, BinReader::read_u64)?
                },
                mark_funding: r.read_u16_vec(|r| dec_mf(context, r))?,
                quotes: r.read_u16_vec(|r| dec_quote(context, r))?,
                trades: r.read_u16_vec(|r| dec_trade(context, r))?,
                book_deltas: r.read_u16_vec(|r| dec_deltas(context, r))?,
                book_snapshots: r.read_u16_vec(|r| dec_snap(context, r))?,
                bars: r.read_u16_vec(|r| dec_bar(context, r))?,
                gaps: r.read_u16_vec(|r| dec_gap(context, r))?,
            })))
        }),
        OP_QUERY_REPLY => {
            expect_flags(msg_type, flags, FLAG_MSGPACK)?;
            context.session()?;
            let d: WireQueryResultPayload = decode_msgpack_frame(msg_type, flags, payload)?;
            if d.stamp != context.stamp {
                return Err(WireError::StaleResult);
            }
            Ok(WireRequest::QueryResult {
                id: d.id,
                result: d.result,
            })
        }
        OP_QUOTE => decode_compact(msg_type, flags, payload, |r| dec_quote(context, r))
            .map(WireRequest::Quote),
        OP_TRADE_TICK => decode_compact(msg_type, flags, payload, |r| dec_trade(context, r))
            .map(WireRequest::TradeTick),
        OP_BOOK_DELTAS => decode_compact(msg_type, flags, payload, |r| dec_deltas(context, r))
            .map(|d| WireRequest::BookDeltas(Box::new(d))),
        OP_BAR => {
            decode_compact(msg_type, flags, payload, |r| dec_bar(context, r)).map(WireRequest::Bar)
        }
        OP_TIMER_TICK => {
            decode_compact(msg_type, flags, payload, |r| r.read_u64()).map(WireRequest::TimerTick)
        }
        OP_MARK_FUNDING => decode_compact(msg_type, flags, payload, |r| dec_mf(context, r))
            .map(WireRequest::MarkFunding),
        OP_BOOK_SNAPSHOT => decode_compact(msg_type, flags, payload, |r| dec_snap(context, r))
            .map(WireRequest::BookSnapshot),
        OP_EXECUTION => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            context.session()?;
            decode_compact(msg_type, flags, payload, dec_exec)
                .map(|ev| WireRequest::Execution(Box::new(ev)))
        }
        OP_INPUT_GAP => decode_compact(msg_type, flags, payload, |r| dec_gap(context, r)).map(
            |(instrument_id, source)| WireRequest::InputGap {
                instrument_id,
                source,
            },
        ),
        OP_WARMUP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            match payload {
                [enabled @ 0..=1] => Ok(WireRequest::Warmup(*enabled != 0)),
                _ => Err(WireError::Protocol("invalid warmup mode")),
            }
        }
        OP_START => {
            let d: WireStartPayload = decode_msgpack_frame(msg_type, flags, payload)?;
            validate_bar_bindings(&d.session, d.bar_type, &d.indicator_bars, &d.bar_type_table)?;
            context.install(d.session.clone(), d.bar_type_table.clone())?;
            Ok(WireRequest::Start {
                session: d.session,
                bar_type: d.bar_type,
                indicator_bars: d.indicator_bars,
                bar_type_table: d.bar_type_table,
                initial_params: d.initial_params,
            })
        }
        OP_UPDATE_PARAMS => {
            let d: WireUpdateParamsPayload = decode_msgpack_frame(msg_type, flags, payload)?;
            Ok(WireRequest::UpdateParams {
                updates: d.updates,
                expected_version: d.expected_version,
            })
        }
        OP_STOP => {
            expect_flags(msg_type, flags, FLAG_COMPACT)?;
            if !payload.is_empty() {
                return Err(WireError::InvalidPayload(
                    "Stop expects empty payload".into(),
                ));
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
        OP_STEP_DONE => decode_compact(msg_type, flags, payload, |r| {
            let trade_n = usize::from(r.read_u16()?);
            let mut trades = Vec::with_capacity(trade_n);
            if trade_n > 0 {
                let s = context.session()?;
                for _ in 0..trade_n {
                    trades.push(read_trade_action(r, s)?);
                }
            }
            Ok(WireReply::StepDone {
                trades,
                logs: r.read_u16_vec(BinReader::read_str)?,
            })
        }),
        OP_WARMED => decode_compact(msg_type, flags, payload, |r| {
            r.read_u16_vec(BinReader::read_str)
        })
        .map(WireReply::Warmed),
        OP_QUERY => {
            let d: WireQueryPayload = decode_msgpack_frame(msg_type, flags, payload)?;
            Ok(WireReply::Query {
                id: d.id,
                query: d.query,
            })
        }
        OP_READY => {
            let d: WireReadyPayload = decode_msgpack_frame(msg_type, flags, payload)?;
            Ok(WireReply::Ready {
                callbacks: d.callbacks,
                indicators: d.indicators,
                execution_callbacks: d.execution_callbacks,
                param_schema: d.param_schema,
                initial_params: d.initial_params,
            })
        }
        OP_PARAMS_UPDATED => {
            let d: WireParamsUpdatedPayload = decode_msgpack_frame(msg_type, flags, payload)?;
            Ok(WireReply::ParamsUpdated {
                version: d.version,
                params: d.params,
                logs: d.logs,
            })
        }
        OP_FAILED => decode_compact(msg_type, flags, payload, |r| {
            let message = std::str::from_utf8(r.read_u32_bytes()?)
                .map(str::to_owned)
                .map_err(|_| WireError::InvalidPayload("invalid UTF-8 error message".into()))?;
            Ok(WireReply::Failed { message })
        }),
        other => Err(WireError::UnknownMessageType(other)),
    }
}

fn maybe_shrink(buf: &mut Vec<u8>) {
    if buf.capacity() > BUFFER_SHRINK_THRESHOLD {
        buf.clear();
        buf.shrink_to(WRITER_INITIAL_CAPACITY);
    }
}

// Sync / Async Readers & Writers

macro_rules! await_if {
    (async, $e:expr) => {
        $e.await
    };
    (, $e:expr) => {
        $e
    };
}

macro_rules! def_wire_io {
    ($w:ident, $r:ident, [$($br:ident)::+], [$($wb:tt)+], [$($rb:tt)+] $(, $a:ident)?) => {
        pub struct $w<W> { writer: W, buf: Vec<u8>, context: WireContext }
        impl<W: $($wb)+> $w<W> {
            pub fn new(writer: W) -> Self { Self { writer, buf: Vec::with_capacity(WRITER_INITIAL_CAPACITY), context: WireContext::default() } }
            pub fn context(&self) -> &WireContext { &self.context }
            pub fn context_mut(&mut self) -> &mut WireContext { &mut self.context }
            pub fn sync_context(&mut self, other: &WireContext) { self.context = other.clone(); }
            pub fn into_inner(self) -> W { self.writer }
            $($a)? fn write_all_and_flush(&mut self) -> io::Result<()> {
                await_if!($($a)?, self.writer.write_all(&self.buf))?;
                await_if!($($a)?, self.writer.flush())
            }
            $($a)? fn send(&mut self, enc: Result<(), WireError>) -> Result<(), WireError> {
                let res = match enc {
                    Ok(()) => await_if!($($a)?, self.write_all_and_flush()).map_err(WireError::from),
                    Err(e) => Err(e),
                };
                maybe_shrink(&mut self.buf);
                res
            }
            pub $($a)? fn write_request(&mut self, request: &WireRequest) -> Result<(), WireError> {
                let r = encode_request_frame(&mut self.buf, request, &mut self.context);
                await_if!($($a)?, self.send(r))
            }
            pub $($a)? fn write_step_batch_ref(&mut self, batch: &StepBatch) -> Result<(), WireError> {
                let r = encode_step_batch_frame(&mut self.buf, batch, &self.context);
                await_if!($($a)?, self.send(r))
            }
            pub $($a)? fn write_reply(&mut self, reply: &WireReply) -> Result<(), WireError> {
                let r = encode_reply_frame(&mut self.buf, reply, &self.context);
                await_if!($($a)?, self.send(r))
            }
        }
        pub struct $r<R> { reader: $($br)::+<R>, buf: Vec<u8>, context: WireContext }
        impl<R: $($rb)+> $r<R> {
            pub fn new(reader: R) -> Self { Self { reader: $($br)::+::with_capacity(READER_BUF_CAPACITY, reader), buf: Vec::new(), context: WireContext::default() } }
            pub fn context(&self) -> &WireContext { &self.context }
            pub fn context_mut(&mut self) -> &mut WireContext { &mut self.context }
            pub fn sync_context(&mut self, other: &WireContext) { self.context = other.clone(); }
            pub fn into_inner(self) -> R { self.reader.into_inner() }
            $($a)? fn read_raw_frame(&mut self) -> Result<Option<(u8, u8)>, WireError> {
                let mut h = [0u8; WIRE_HEADER_BYTES];
                if await_if!($($a)?, self.reader.read(&mut h[..1]))? == 0 { return Ok(None); }
                await_if!($($a)?, self.reader.read_exact(&mut h[1..]))?;
                let (mt, fl, len) = parse_header(h)?;
                self.buf.resize(len, 0);
                if len > 0 { await_if!($($a)?, self.reader.read_exact(&mut self.buf))?; }
                Ok(Some((mt, fl)))
            }
            pub $($a)? fn read_request(&mut self) -> Result<Option<WireRequest>, WireError> {
                let Some((mt, fl)) = await_if!($($a)?, self.read_raw_frame())? else { return Ok(None); };
                let res = decode_request_payload(mt, fl, &self.buf, &mut self.context);
                maybe_shrink(&mut self.buf);
                res.map(Some)
            }
            pub $($a)? fn read_reply(&mut self) -> Result<Option<WireReply>, WireError> {
                let Some((mt, fl)) = await_if!($($a)?, self.read_raw_frame())? else { return Ok(None); };
                let res = decode_reply_payload(mt, fl, &self.buf, &self.context);
                maybe_shrink(&mut self.buf);
                res.map(Some)
            }
        }
    };
}

def_wire_io!(
    SyncWireWriter,
    SyncWireReader,
    [io::BufReader],
    [Write],
    [Read]
);
def_wire_io!(
    AsyncWireWriter,
    AsyncWireReader,
    [tokio::io::BufReader],
    [AsyncWrite + Unpin],
    [AsyncRead + Unpin],
    async
);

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
