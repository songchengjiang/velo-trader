// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed strategy inputs, binding validation and the SDK binary trade codec.

use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BarAggregation, OrderSide},
    identifiers::InstrumentId,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;
use velo_command::command::Side;
use velo_command::strategy::{
    StrategyBatchModifyLeg, StrategyIndicatorSubscriptions, StrategyMarketCallbacks,
    StrategyParamSpec, StrategyQueryResult, StrategyTimeInForce,
};

mod decision;
pub use decision::{
    DecisionSink, DecisionTrace, StepDecisionRecord, StepDenialRecord, canonicalize_auto_cloid,
    compute_actions_sha256,
};
mod events;
mod plan;
pub use events::{BookSnapshot, MarkFundingEvent, StrategyExecutionEvent};
pub use plan::{Feed, Requirements, RolePlan};

// Keep interned IDs and native order sides on the hot path. The command
// schema defaults to owned strings and Side and never imports the engine.
pub type StrategyTrade = velo_command::strategy::StrategyTrade<InstrumentId, OrderSide>;
pub type StrategyQuery = velo_command::strategy::StrategyQuery<InstrumentId>;
pub type StrategyBatchOrder = velo_command::strategy::StrategyBatchOrder<OrderSide>;

pub const fn to_order_side(side: Side) -> OrderSide {
    match side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    }
}
pub const fn from_order_side(side: OrderSide) -> Side {
    match side {
        OrderSide::Buy => Side::Buy,
        OrderSide::Sell => Side::Sell,
    }
}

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
) -> Result<(), StrategyStepError> {
    if build_bar_type_table(main, inputs) != table {
        return Err(StrategyStepError::InvalidPayload(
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
            _ => {
                return Err(StrategyStepError::Protocol(
                    "unsupported indicator timeframe",
                ));
            }
        };
        let tf = format!("{}{suffix}", bt.spec().step);
        if !(key == &format!("{id}/{tf}") || session.instrument_table.len() == 1 && key == &tf)
            || !keys.insert((id, tf))
        {
            return Err(StrategyStepError::Protocol(
                "ambiguous or mismatched indicator bar",
            ));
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

    pub fn validate(&self, bars: &[BarType]) -> Result<(), StrategyStepError> {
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
            return Err(StrategyStepError::Protocol("invalid session table"));
        }
        let (mut names, mut ids) = (BTreeSet::new(), BTreeSet::new());
        if self.roles.is_empty() && n != 1
            || !self.roles.is_empty()
                && (self.roles.len() != n
                    || self.roles.iter().any(|(name, idx)| {
                        !velo_command::binding::valid_role_name(name)
                            || self
                                .instrument_table
                                .iter()
                                .any(|id| id.to_string() == *name)
                            || !valid(idx)
                            || !names.insert(name)
                            || !ids.insert(idx)
                    }))
        {
            return Err(StrategyStepError::Protocol("invalid role table"));
        }
        for bt in bars {
            if !bt.spec().is_time_aggregated()
                || matches!(
                    bt.spec().aggregation,
                    BarAggregation::Month | BarAggregation::Year
                )
            {
                return Err(StrategyStepError::Protocol("fixed bar interval required"));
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
            let mut plan =
                RolePlan::compile(declaration, &bindings)?.ok_or("missing strategy binding")?;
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
            // Declarations pin the instrument and period. The host selects
            // the source and price before starting the worker.
            let resolved = plan
                .bars
                .iter()
                .filter_map(|(key, original)| inputs.get(key).map(|value| (*original, *value)))
                .collect::<BTreeMap<_, _>>();
            plan.map_bars(|bt| {
                resolved
                    .get(&bt)
                    .copied()
                    .ok_or_else(|| "missing role bar".into())
            })?;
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

    fn raw_index(&self, id: InstrumentId) -> Result<usize, StrategyStepError> {
        self.instrument_table
            .iter()
            .position(|x| *x == id)
            .ok_or_else(|| {
                self.instrument_table.first().copied().map_or(
                    StrategyStepError::NotBound,
                    |expected| StrategyStepError::InstrumentMismatch {
                        expected,
                        actual: id,
                    },
                )
            })
    }

    pub fn index(
        &self,
        id: InstrumentId,
        allowed: impl FnOnce(&StrategyMarketCallbacks) -> bool,
    ) -> Result<u16, StrategyStepError> {
        let i = self.raw_index(id)?;
        if !self.subscriptions.get(i).is_some_and(allowed) {
            return Err(StrategyStepError::Protocol("unsubscribed source"));
        }
        u16::try_from(i).map_err(|_| StrategyStepError::Protocol("instrument index overflow"))
    }

    pub fn any_index(&self, id: InstrumentId) -> Result<u16, StrategyStepError> {
        u16::try_from(self.raw_index(id)?)
            .map_err(|_| StrategyStepError::Protocol("instrument index overflow"))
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
                .find(|(r, _)| r == s && !velo_command::binding::is_canonical_instrument_id(s))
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

/// Identity of one callback boundary. Run IDs are the per-run session IDs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StepStamp {
    pub run_id: u64,
    pub generation: u64,
    pub seq: u64,
    pub ts_ns: u64,
    pub param_version: u64,
    pub state_version: u64,
}

impl StepStamp {
    pub fn follows(self, previous: Self) -> bool {
        previous.seq.checked_add(1) == Some(self.seq)
            && ((previous.seq == 0 && previous.run_id == 0)
                || (self.run_id == previous.run_id && self.generation == previous.generation))
    }
}

#[derive(Debug)]
pub struct StrategyStepEnvelope<T = StepBatch> {
    pub stamp: StepStamp,
    pub request: T,
}

impl StepBatch {
    pub fn event_time_ns(&self) -> Option<u64> {
        self.execution_events
            .first()
            .map(StrategyExecutionEvent::ts_event_ns)
            .or_else(|| self.mark_funding.first().map(|e| e.ts_event_ns))
            .or_else(|| self.book_deltas.first().map(|d| d.ts_event.as_u64()))
            .or_else(|| self.trades.first().map(|t| t.ts_event.as_u64()))
            .or_else(|| self.quotes.first().map(|q| q.ts_event.as_u64()))
            .or_else(|| self.bars.first().map(|b| b.ts_event.as_u64()))
            .or_else(|| self.timer_now_ms.map(|ms| ms.saturating_mul(1_000_000)))
    }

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyTradeAction {
    pub cloid: String,
    pub trade: StrategyTrade,
}

/// Initial market view owned by one strategy worker. Subsequent changes arrive
/// exclusively in the same ordered frames as the corresponding callbacks.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StrategyMarketSnapshot {
    pub instruments: Vec<velo_command::protocol::InstrumentInfo>,
    pub quotes: Vec<QuoteTick>,
    pub books: Vec<BookSnapshot>,
    pub freshness: Option<std::time::Duration>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum StepRequest {
    StepBatch(Box<StepBatch>),
    QueryResult {
        id: u32,
        result: StrategyQueryResult,
    },
    Warmup(bool),
    Start {
        session: Session,
        market: Box<StrategyMarketSnapshot>,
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
pub enum StepReply {
    Ready {
        callbacks: StrategyMarketCallbacks,
        indicators: StrategyIndicatorSubscriptions,
        execution_callbacks: bool,
        param_schema: BTreeMap<String, StrategyParamSpec>,
        initial_params: BTreeMap<String, serde_json::Value>,
    },
    StepDone {
        trades: Vec<StrategyTradeAction>,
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
pub enum StrategyStepError {
    #[error("strategy_step received session frame before Start")]
    NotBound,
    #[error("strategy_step instrument mismatch: expected {expected}, got {actual}")]
    InstrumentMismatch {
        expected: InstrumentId,
        actual: InstrumentId,
    },
    #[error("strategy_step invalid enum discriminant {value} for {kind}")]
    InvalidEnumDiscriminant { kind: &'static str, value: u8 },
    #[error("strategy_step invalid compact payload: {0}")]
    InvalidPayload(String),
    #[error("strategy_step protocol error: {0}")]
    Protocol(&'static str),
}

// Low-level little-endian binary reader/writer helpers

macro_rules! read_le_methods {
    ($($name:ident -> $ty:ty),* $(,)?) => {
        $(#[inline] fn $name(&mut self) -> Result<$ty, StrategyStepError> {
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
    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8], StrategyStepError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| StrategyStepError::InvalidPayload("binary read overflow".into()))?;
        if end > self.data.len() {
            return Err(StrategyStepError::InvalidPayload(format!(
                "truncated binary payload: need {n} bytes, have {}",
                self.remaining()
            )));
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }
    #[inline]
    fn read_u8(&mut self) -> Result<u8, StrategyStepError> {
        Ok(self.read_bytes(1)?[0])
    }
    read_le_methods!(read_u16 -> u16, read_u32 -> u32, read_u64 -> u64);
    #[inline]
    fn read_if<T>(
        &mut self,
        c: bool,
        f: impl FnOnce(&mut Self) -> Result<T, StrategyStepError>,
    ) -> Result<Option<T>, StrategyStepError> {
        if c { Ok(Some(f(self)?)) } else { Ok(None) }
    }
    #[inline]
    fn read_str(&mut self) -> Result<String, StrategyStepError> {
        self.read_text().map(str::to_owned)
    }
    fn read_text(&mut self) -> Result<&'a str, StrategyStepError> {
        let len = usize::from(self.read_u16()?);
        std::str::from_utf8(self.read_bytes(len)?)
            .map_err(|_| StrategyStepError::InvalidPayload("invalid UTF-8 string".into()))
    }
    #[inline]
    fn read_opt_str(&mut self) -> Result<Option<String>, StrategyStepError> {
        self.read_optional(Self::read_str)
    }
    fn read_optional<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, StrategyStepError>,
    ) -> Result<Option<T>, StrategyStepError> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => f(self).map(Some),
            value => Err(StrategyStepError::InvalidEnumDiscriminant {
                kind: "optional field",
                value,
            }),
        }
    }
    fn read_u16_vec<T>(
        &mut self,
        mut f: impl FnMut(&mut Self) -> Result<T, StrategyStepError>,
    ) -> Result<Vec<T>, StrategyStepError> {
        let n = usize::from(self.read_u16()?);
        // Even the shortest leg (an empty length-prefixed string) needs
        // two bytes. Reject impossible counts before reserving capacity.
        if n > self.remaining() / size_of::<u16>() {
            return Err(StrategyStepError::InvalidPayload(
                "truncated trade list".into(),
            ));
        }
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(f(self)?);
        }
        Ok(out)
    }
    #[inline]
    fn ensure_eof(&self) -> Result<(), StrategyStepError> {
        if self.pos != self.data.len() {
            return Err(StrategyStepError::InvalidPayload(format!(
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
fn write_str(buf: &mut Vec<u8>, s: &str) -> Result<(), StrategyStepError> {
    let bytes = s.as_bytes();
    put_u16(
        buf,
        u16::try_from(bytes.len())
            .map_err(|_| StrategyStepError::InvalidPayload("string exceeds u16::MAX".into()))?,
    );
    buf.extend_from_slice(bytes);
    Ok(())
}
#[inline]
fn write_opt_str(buf: &mut Vec<u8>, s: Option<&str>) -> Result<(), StrategyStepError> {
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
fn write_u16_len(buf: &mut Vec<u8>, len: usize) -> Result<(), StrategyStepError> {
    put_u16(
        buf,
        u16::try_from(len)
            .map_err(|_| StrategyStepError::InvalidPayload("collection exceeds u16::MAX".into()))?,
    );
    Ok(())
}
fn write_u16_vec<T>(
    buf: &mut Vec<u8>,
    items: &[T],
    mut f: impl FnMut(&mut Vec<u8>, &T) -> Result<(), StrategyStepError>,
) -> Result<(), StrategyStepError> {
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
fn decode_side(v: u8) -> Result<OrderSide, StrategyStepError> {
    match v {
        1 => Ok(OrderSide::Buy),
        2 => Ok(OrderSide::Sell),
        _ => Err(StrategyStepError::InvalidEnumDiscriminant {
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
fn decode_tif(v: u8) -> Result<Option<StrategyTimeInForce>, StrategyStepError> {
    match v {
        0 => Ok(None),
        1 => Ok(Some(StrategyTimeInForce::Gtc)),
        2 => Ok(Some(StrategyTimeInForce::Ioc)),
        3 => Ok(Some(StrategyTimeInForce::Alo)),
        _ => Err(StrategyStepError::InvalidEnumDiscriminant {
            kind: "StrategyTimeInForce",
            value: v,
        }),
    }
}
fn read_ro_ttl(r: &mut BinReader<'_>) -> Result<(bool, Option<u64>), StrategyStepError> {
    let f = r.read_u8()?;
    Ok(((f & 1) != 0, r.read_if((f & 2) != 0, BinReader::read_u64)?))
}
fn read_opt_ttl(r: &mut BinReader<'_>) -> Result<Option<u64>, StrategyStepError> {
    r.read_optional(BinReader::read_u64)
}
fn put_trade_hdr(
    buf: &mut Vec<u8>,
    tag: u8,
    idx: u16,
    cloid: &str,
) -> Result<(), StrategyStepError> {
    buf.push(tag);
    put_u16(buf, idx);
    write_str(buf, cloid)
}

fn encode_batch_leg(buf: &mut Vec<u8>, leg: &StrategyBatchOrder) -> Result<(), StrategyStepError> {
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

fn decode_batch_leg(r: &mut BinReader<'_>) -> Result<StrategyBatchOrder, StrategyStepError> {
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
        value => Err(StrategyStepError::InvalidEnumDiscriminant {
            kind: "StrategyBatchOrder",
            value,
        }),
    }
}

pub fn encode_trade_action_binary(
    buf: &mut Vec<u8>,
    action: &StrategyTradeAction,
    session: &Session,
) -> Result<(), StrategyStepError> {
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
) -> Result<StrategyTradeAction, StrategyStepError> {
    // Match the SDK scratch buffer. A wrapped u16 length must never turn
    // a larger payload into a second frame or an ignored suffix.
    if bytes.len() > 64 * 1024 {
        return Err(StrategyStepError::InvalidPayload(
            "trade frame exceeds 64 KiB".into(),
        ));
    }
    let mut r = BinReader::new(bytes);
    let action = read_trade_action(&mut r, session)?;
    r.ensure_eof()?;
    Ok(action)
}

fn read_trade_action(
    r: &mut BinReader<'_>,
    session: &Session,
) -> Result<StrategyTradeAction, StrategyStepError> {
    let (tag, inst_idx, cloid) = (r.read_u8()?, r.read_u16()?, r.read_str()?);
    let client_order_id = (!cloid.is_empty()).then(|| cloid.clone());
    let inst = || {
        session
            .instrument_table
            .get(usize::from(inst_idx))
            .copied()
            .ok_or(StrategyStepError::Protocol(
                "trade instrument index out of range",
            ))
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
            return Err(StrategyStepError::InvalidEnumDiscriminant {
                kind: "TradeAction",
                value,
            });
        }
    };
    Ok(StrategyTradeAction { cloid, trade })
}

#[cfg(test)]
mod trade_decode_tests {
    use super::*;

    fn decode(frame: &[u8]) -> Result<StrategyTradeAction, StrategyStepError> {
        let session = Session::all(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"));
        decode_trade_action_binary(frame, &session)
    }

    #[test]
    fn frame_limit_counts_headers_and_rejects_wrapped_lengths() {
        let mut frame = vec![TRADE_TAG_CANCEL, 0, 0, 0, 0];
        write_str(&mut frame, &"x".repeat(65536 - 7)).unwrap();
        assert_eq!(frame.len(), 65536);
        assert!(decode(&frame).is_ok());
        frame.push(b'x');
        frame[5..7].copy_from_slice(&65530_u16.to_le_bytes());
        assert!(decode(&frame).is_err()); // well-formed, one byte over
        frame.resize(65536 + 7, b'x');
        frame[5..7].fill(0);
        assert!(decode(&frame).is_err());
        assert!(decode(&frame[..8]).is_err()); // one unconsumed byte
    }

    #[test]
    fn last_field_must_be_complete_utf8_and_exactly_consume_frame() {
        let mut frame = vec![TRADE_TAG_CLOSE, 0, 0, 0, 0, 0, 1];
        write_str(&mut frame, "\u{1f680}").unwrap();
        assert!(decode(&frame).is_ok());
        for n in 0..frame.len() {
            assert!(decode(&frame[..n]).is_err(), "prefix {n}");
        }
        frame[6] = 2;
        assert!(decode(&frame).is_err());
        frame[6] = 1;
        frame[7] = 3;
        assert!(decode(&frame[..frame.len() - 1]).is_err()); // split scalar
        frame[7] = 4;
        frame.push(0);
        assert!(decode(&frame).is_err());
        assert!(decode(&[TRADE_TAG_BATCH, 0, 0, 0, 0, 0, 255, 255]).is_err());
        assert!(decode(&[TRADE_TAG_CANCEL, 0, 0, 0, 0, 255, 255, 1]).is_err());
    }
}
