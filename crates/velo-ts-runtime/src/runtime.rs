// SPDX-License-Identifier: LGPL-3.0-or-later
#[cfg(test)]
mod bundle_tests;
mod entered;
mod execution;
mod market;
mod sourcemap;
pub mod testing;
use crate::{
    allocator::MemoryBudget,
    channel::SharedChannel,
    guard::{DEFAULT_BUFFER_LIMIT_BYTES, DEFAULT_HEAP_LIMIT_BYTES, GuardFault, RuntimeGuardConfig},
    indicators::{IndicatorRegistry, Input},
};
use deno_core::{
    JsRuntime, ModuleLoadOptions, ModuleLoadReferrer, ModuleLoadResponse, ModuleLoader,
    ModuleSource, ModuleSourceCode, ModuleSpecifier, ModuleType, OpState, PollEventLoopOptions,
    ResolutionKind, RuntimeOptions, op2, serde_v8, v8,
};
use deno_error::JsErrorBox;
use entered::GuardedJsRuntime;
use market::LocalMarket;
use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BarAggregation, BookAction, OrderSide},
    identifiers::InstrumentId,
};
use oxc::{
    allocator::Allocator,
    codegen::Codegen,
    parser::Parser,
    semantic::SemanticBuilder,
    span::SourceType,
    transformer::{TransformOptions, Transformer},
};
use serde_json::Value;
use sourcemap::LazyMap;
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{Arc, OnceLock},
};
use velo_command::{
    sdk_assets::SDK_SOURCE,
    strategy::{
        StrategyIndicatorSubscriptions, StrategyMarketCallbacks, StrategyParamSpec,
        StrategyQueryResult, validate_param_schema, validate_param_updates,
    },
};
use velo_strategy_bundler::{HEADER, MAX_BUNDLE_BYTES, Tier, verify_bundle};
use velo_strategy_step::{
    BookSnapshot, InputGap, MarkFundingEvent, Session, StepBatch, StrategyExecutionEvent,
    StrategyMarketSnapshot, StrategyQuery, build_bar_type_table, decode_trade_action_binary,
};

const STRATEGY_MODULE: &str = "velo:strategy.ts";
const SDK_IMPORT: &str = "@velo/strategy-sdk";
const SDK_MODULE: &str = "velo:strategy-sdk";
const BOOTSTRAP: &str = include_str!("bootstrap.js");
const MAX_SOURCE_BYTES: usize = 1024 * 1024;
static TRANSPILED_SDK: OnceLock<String> = OnceLock::new();

fn transpiled_sdk() -> Result<String, String> {
    if let Some(cached) = TRANSPILED_SDK.get() {
        return Ok(cached.clone());
    }
    let built = transpile(Path::new("strategy-sdk.ts"), SDK_SOURCE, false)?;
    let _ = TRANSPILED_SDK.set(built.clone());
    Ok(built)
}

/// Immutable output for one staged entry module. Imports still resolve in each isolate.
#[derive(Clone)]
pub struct PreparedStrategy {
    source: Arc<str>,
    tier: Option<Tier>,
    sourcemap: Option<Arc<LazyMap>>,
    on_isolate: Option<Arc<dyn Fn(std::time::Duration) + Send + Sync>>,
}

impl PreparedStrategy {
    pub fn compile(path: &Path, source: &str) -> Result<Self, String> {
        if source.starts_with(HEADER) || path.extension().is_some_and(|ext| ext == "mjs") {
            return Self::from_bundle(source.as_bytes(), None, None);
        }
        Ok(Self {
            source: transpile(path, source, true)?.into(),
            tier: None,
            sourcemap: None,
            on_isolate: None,
        })
    }

    /// Verify the actual bytes before creating an isolate. Do not reprint
    /// JavaScript here: that would invalidate source map line offsets.
    pub fn from_bundle(
        bytes: &[u8],
        expected_sha256: Option<&str>,
        map: Option<PathBuf>,
    ) -> Result<Self, String> {
        let header = verify_bundle(
            bytes,
            expected_sha256,
            velo_command::sdk_assets::SDK_VERSION,
        )?;
        Ok(Self {
            source: std::str::from_utf8(bytes)
                .map_err(|e| e.to_string())?
                .into(),
            tier: Some(header.tier),
            sourcemap: map.map(LazyMap::new).transpose()?.map(Arc::new),
            on_isolate: None,
        })
    }

    /// Observe JsRuntime construction only. No handle or strategy data leaves the isolate.
    pub fn with_isolate_observer(
        mut self,
        observe: impl Fn(std::time::Duration) + Send + Sync + 'static,
    ) -> Self {
        self.on_isolate = Some(Arc::new(observe));
        self
    }
}

#[derive(Default)]
struct NativeIndicators {
    registry: IndicatorRegistry,
    aliases: BTreeMap<String, u32>,
}

#[op2]
#[serde]
fn op_strategy_query(
    state: &OpState,
    #[string] query: String,
) -> Result<StrategyQueryResult, JsErrorBox> {
    let query = serde_json::from_str::<StrategyQuery>(&query)
        .map_err(|e| JsErrorBox::type_error(format!("Invalid strategy query: {e}")))?;
    if let Some(reply) = state.borrow::<LocalMarket>().query(&query) {
        return Ok(reply);
    }
    let channel = state
        .try_borrow::<SharedChannel>()
        .ok_or_else(|| JsErrorBox::generic("Strategy query connection is unavailable"))?;
    channel
        .borrow_mut()
        .query(query)
        .map_err(|e| JsErrorBox::generic(e.to_string()))
}

// Inspect the heap before a trade can escape the isolate. This needs the
// normal op path because V8 fast callbacks cannot use the isolate API.
#[op2(nofast)]
fn op_strategy_trade_bin(
    isolate: &mut v8::Isolate,
    state: &OpState,
    #[buffer] buf: &[u8],
) -> Result<(), JsErrorBox> {
    if state.borrow::<Arc<MemoryBudget>>().check_heap(isolate) {
        return Err(JsErrorBox::generic(GuardFault::OutOfMemory.message()));
    }
    let session = state
        .try_borrow::<Session>()
        .ok_or_else(|| JsErrorBox::type_error("Unbound session"))?;
    let action = decode_trade_action_binary(buf, session)
        .map_err(|e| JsErrorBox::type_error(format!("Invalid binary trade action: {e}")))?;
    let channel = state
        .try_borrow::<SharedChannel>()
        .ok_or_else(|| JsErrorBox::generic("Strategy trade connection is unavailable"))?;
    channel
        .borrow_mut()
        .submit(session, action, buf.len())
        .map_err(|e| JsErrorBox::generic(e.to_string()))
}

struct BookV8Keys {
    names: [v8::Global<v8::String>; 4],
    inst_strs: HashMap<InstrumentId, v8::Global<v8::String>>,
}

#[op2]
fn op_strategy_book<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    state: &mut OpState,
    inst_idx: u32,
    depth: u32,
) -> Result<v8::Local<'s, v8::Value>, JsErrorBox> {
    let Some(inst_id) = state
        .try_borrow::<Session>()
        .and_then(|s| s.instrument_table.get(inst_idx as usize).copied())
    else {
        return Ok(v8::null(scope).into());
    };
    let limit = (depth as usize).max(1);
    let Some(snap) = state.borrow_mut::<LocalMarket>().read_book(inst_id, limit) else {
        return Ok(v8::null(scope).into());
    };
    let build_levels = |scope: &mut v8::PinScope<'s, '_>, levels: &[(f64, f64)]| {
        let mut elems: Vec<v8::Local<'s, v8::Value>> = Vec::with_capacity(levels.len());
        for &(px, sz) in levels {
            let pair = [
                v8::Number::new(scope, px).into(),
                v8::Number::new(scope, sz).into(),
            ];
            elems.push(v8::Array::new_with_elements(scope, &pair).into());
        }
        v8::Array::new_with_elements(scope, &elems)
    };
    let bids = build_levels(scope, &snap.bids[..limit.min(snap.bids.len())]);
    let asks = build_levels(scope, &snap.asks[..limit.min(snap.asks.len())]);
    let ts_v8 = v8::Number::new(scope, snap.ts_ms as f64);
    let (names, inst_v8): ([v8::Local<'s, v8::Name>; 4], v8::Local<'s, v8::String>) = {
        let keys = state.borrow_mut::<BookV8Keys>();
        let names = [
            v8_name(scope, &keys.names[0]),
            v8_name(scope, &keys.names[1]),
            v8_name(scope, &keys.names[2]),
            v8_name(scope, &keys.names[3]),
        ];
        let inst_v8 = if let Some(g) = keys.inst_strs.get(&inst_id) {
            v8::Local::new(scope, g)
        } else {
            let s = v8::String::new_from_utf8(
                scope,
                inst_id.to_string().as_bytes(),
                v8::NewStringType::Internalized,
            )
            .ok_or_else(|| JsErrorBox::generic("Could not allocate instrument string"))?;
            keys.inst_strs.insert(inst_id, v8::Global::new(scope, s));
            s
        };
        (names, inst_v8)
    };
    let values: [v8::Local<'s, v8::Value>; 4] =
        [inst_v8.into(), bids.into(), asks.into(), ts_v8.into()];
    Ok(build_null_record(scope, &names, &values).into())
}

#[op2]
#[serde]
fn op_strategy_indicator_read(
    state: &OpState,
    #[string] alias: &str,
) -> Result<Option<Value>, JsErrorBox> {
    let indicators = state.borrow::<NativeIndicators>();
    let id = indicators
        .aliases
        .get(alias)
        .ok_or_else(|| JsErrorBox::type_error(format!("Unknown native indicator '{alias}'")))?;
    indicators.registry.get(*id).map_err(JsErrorBox::generic)
}

#[op2(fast)]
fn op_strategy_log(state: &OpState, #[string] raw: &str) -> bool {
    if let Some(sink) = state.try_borrow::<crate::LogSink>()
        && let Ok(line) = serde_json::from_str(raw)
    {
        return (sink.0)(line);
    }
    false
}

deno_core::extension!(
    strategy_ops,
    ops = [
        op_strategy_log,
        op_strategy_query,
        op_strategy_trade_bin,
        op_strategy_book,
        op_strategy_indicator_read
    ]
);

#[inline]
fn v8_interned<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    text: &str,
) -> Result<v8::Global<v8::String>, String> {
    let local = v8::String::new_from_utf8(scope, text.as_bytes(), v8::NewStringType::Internalized)
        .ok_or_else(|| format!("Could not intern V8 string '{text}'"))?;
    Ok(v8::Global::new(scope, local))
}

#[inline]
fn v8_str_bytes<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    bytes: &[u8],
) -> Result<v8::Local<'s, v8::String>, String> {
    v8::String::new_from_utf8(scope, bytes, v8::NewStringType::Normal)
        .ok_or_else(|| "Could not allocate V8 string".to_owned())
}

#[inline]
fn v8_name<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    k: &v8::Global<v8::String>,
) -> v8::Local<'s, v8::Name> {
    v8::Local::new(scope, k).into()
}

#[inline]
fn v8_val<'s, T>(v: v8::Local<'s, T>) -> v8::Local<'s, v8::Value>
where
    v8::Local<'s, T>: Into<v8::Local<'s, v8::Value>>,
{
    v.into()
}

#[inline]
fn v8_num<'s>(scope: &mut v8::PinScope<'s, '_>, v: f64) -> v8::Local<'s, v8::Number> {
    v8::Number::new(scope, v)
}

#[inline]
fn v8_ms<'s>(scope: &mut v8::PinScope<'s, '_>, ns: u64) -> v8::Local<'s, v8::Number> {
    v8::Number::new(scope, (ns / 1_000_000) as f64)
}

#[inline]
fn build_null_record<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    names: &[v8::Local<'s, v8::Name>],
    values: &[v8::Local<'s, v8::Value>],
) -> v8::Local<'s, v8::Object> {
    let null_proto: v8::Local<'s, v8::Value> = v8::null(scope).into();
    v8::Object::with_prototype_and_properties(scope, null_proto, names, values)
}

macro_rules! v8_keys {
    ($($field:ident => $lit:literal),* $(,)?) => {
        struct V8Keys { $($field: v8::Global<v8::String>,)* }
        impl V8Keys {
            fn new(scope: &mut v8::PinScope<'_, '_>) -> Result<Self, String> {
                Ok(Self { $($field: v8_interned(scope, $lit)?,)* })
            }
        }
    };
}

macro_rules! v8_record {
    ($scope:expr, $keys:expr, $($k:ident : $v:expr),* $(,)?) => {{
        let names = [$(v8_name($scope, &$keys.$k)),*];
        let values = [$(v8_val($v)),*];
        build_null_record($scope, &names, &values)
    }};
}

v8_keys! {
    k_type => "type", k_instrument_id => "instrument_id", k_bid_price => "bid_price",
    k_ask_price => "ask_price", k_bid_size => "bid_size", k_ask_size => "ask_size",
    k_ts_event => "ts_event", k_ts_init => "ts_init", k_price => "price", k_size => "size",
    k_aggressor_side => "aggressor_side", k_trade_id => "trade_id", k_deltas => "deltas",
    k_flags => "flags", k_sequence => "sequence", k_action => "action", k_order => "order",
    k_side => "side", k_order_id => "order_id", k_bar_type => "bar_type", k_timeframe => "timeframe", k_open => "open",
    k_high => "high", k_low => "low", k_close => "close", k_volume => "volume",
    k_mark_price => "mark_price", k_index_price => "index_price",
    k_funding_rate => "funding_rate", k_next_funding_ts_ms => "next_funding_ts_ms",
    v_quote_tick => "QuoteTick", v_trade_tick => "TradeTick",
    v_order_book_delta => "OrderBookDelta", v_bar => "Bar",
    v_action_add => "ADD", v_action_update => "UPDATE", v_action_delete => "DELETE", v_action_clear => "CLEAR",
    v_side_buy => "BUY", v_side_sell => "SELL", v_side_none => "NO_ORDER_SIDE", v_aggressor_none => "NO_AGGRESSOR",
    hook_quote => "on_quote", hook_trade => "on_trade", hook_book_deltas => "on_book_deltas",
    hook_bar => "on_bar", hook_timer => "on_timer", hook_mark_funding => "on_mark_funding", hook_execution => "execution",
}

struct BarStrings {
    bar_type: v8::Global<v8::String>,
    instrument_id: v8::Global<v8::String>,
    timeframe: v8::Global<v8::String>,
}

/// Pre-interned V8 property keys, enum literals, and multi-instrument string caches.
struct V8MarketCache {
    k: V8Keys,
    instrument_strs: HashMap<InstrumentId, v8::Global<v8::String>>,
    bar_type_strs: HashMap<BarType, BarStrings>,
}

impl V8MarketCache {
    fn new(scope: &mut v8::PinScope<'_, '_>) -> Result<Self, String> {
        Ok(Self {
            k: V8Keys::new(scope)?,
            instrument_strs: HashMap::new(),
            bar_type_strs: HashMap::new(),
        })
    }

    #[inline]
    fn intern_cached<'s, K: Copy + Eq + std::hash::Hash + ToString>(
        map: &mut HashMap<K, v8::Global<v8::String>>,
        scope: &mut v8::PinScope<'s, '_>,
        key: K,
    ) -> Result<v8::Local<'s, v8::String>, String> {
        if let Some(g) = map.get(&key) {
            return Ok(v8::Local::new(scope, g));
        }
        let g = v8_interned(scope, &key.to_string())?;
        let ret = v8::Local::new(scope, &g);
        map.insert(key, g);
        Ok(ret)
    }

    #[inline]
    fn build_quote<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        tick: &QuoteTick,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = Self::intern_cached(&mut self.instrument_strs, scope, tick.instrument_id)?;
        let ty = v8::Local::new(scope, &self.k.v_quote_tick);
        Ok(v8_record!(scope, self.k,
            k_type: ty, k_instrument_id: inst,
            k_bid_price: v8_num(scope, tick.bid_price.as_f64()), k_ask_price: v8_num(scope, tick.ask_price.as_f64()),
            k_bid_size: v8_num(scope, tick.bid_size.as_f64()), k_ask_size: v8_num(scope, tick.ask_size.as_f64()),
            k_ts_event: v8_ms(scope, tick.ts_event.as_u64()), k_ts_init: v8_ms(scope, tick.ts_init.as_u64()),
        ).into())
    }

    #[inline]
    fn build_trade<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        tick: &TradeTick,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = Self::intern_cached(&mut self.instrument_strs, scope, tick.instrument_id)?;
        let side = v8::Local::new(
            scope,
            match tick.aggressor_side {
                AggressorSide::Buy => &self.k.v_side_buy,
                AggressorSide::Sell => &self.k.v_side_sell,
                AggressorSide::NoAggressor => &self.k.v_aggressor_none,
            },
        );
        let trade_id = v8_str_bytes(scope, tick.trade_id.as_str().as_bytes())?;
        let ty = v8::Local::new(scope, &self.k.v_trade_tick);
        Ok(v8_record!(scope, self.k,
            k_type: ty, k_instrument_id: inst,
            k_price: v8_num(scope, tick.price.as_f64()), k_size: v8_num(scope, tick.size.as_f64()),
            k_aggressor_side: side, k_trade_id: trade_id,
            k_ts_event: v8_ms(scope, tick.ts_event.as_u64()), k_ts_init: v8_ms(scope, tick.ts_init.as_u64()),
        ).into())
    }

    fn build_book_deltas<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        batch: &OrderBookDeltas,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let _ = i32::try_from(batch.deltas.len())
            .map_err(|_| "OrderBookDeltas length exceeds V8 array limit".to_owned())?;
        let batch_inst =
            Self::intern_cached(&mut self.instrument_strs, scope, batch.instrument_id)?;
        let delta_ty = v8::Local::new(scope, &self.k.v_order_book_delta);
        let order_names = [
            v8_name(scope, &self.k.k_side),
            v8_name(scope, &self.k.k_price),
            v8_name(scope, &self.k.k_size),
            v8_name(scope, &self.k.k_order_id),
        ];
        let delta_names = [
            v8_name(scope, &self.k.k_type),
            v8_name(scope, &self.k.k_instrument_id),
            v8_name(scope, &self.k.k_action),
            v8_name(scope, &self.k.k_order),
            v8_name(scope, &self.k.k_flags),
            v8_name(scope, &self.k.k_sequence),
            v8_name(scope, &self.k.k_ts_event),
            v8_name(scope, &self.k.k_ts_init),
        ];
        let mut elements: Vec<v8::Local<'s, v8::Value>> = Vec::with_capacity(batch.deltas.len());
        for d in &batch.deltas {
            let side = v8::Local::new(
                scope,
                match d.order.side {
                    Some(OrderSide::Buy) => &self.k.v_side_buy,
                    Some(OrderSide::Sell) => &self.k.v_side_sell,
                    None => &self.k.v_side_none,
                },
            );
            let o_vals = [
                v8_val(side),
                v8_val(v8_num(scope, d.order.price.as_f64())),
                v8_val(v8_num(scope, d.order.size.as_f64())),
                v8_val(v8_num(scope, d.order.order_id as f64)),
            ];
            let o_obj = build_null_record(scope, &order_names, &o_vals);
            let d_inst = if d.instrument_id == batch.instrument_id {
                batch_inst
            } else {
                Self::intern_cached(&mut self.instrument_strs, scope, d.instrument_id)?
            };
            let action = v8::Local::new(
                scope,
                match d.action {
                    BookAction::Add => &self.k.v_action_add,
                    BookAction::Update => &self.k.v_action_update,
                    BookAction::Delete => &self.k.v_action_delete,
                    BookAction::Clear => &self.k.v_action_clear,
                },
            );
            let d_vals = [
                v8_val(delta_ty),
                v8_val(d_inst),
                v8_val(action),
                v8_val(o_obj),
                v8_val(v8::Integer::new_from_unsigned(scope, u32::from(d.flags))),
                v8_val(v8_num(scope, d.sequence as f64)),
                v8_val(v8_ms(scope, d.ts_event.as_u64())),
                v8_val(v8_ms(scope, d.ts_init.as_u64())),
            ];
            elements.push(build_null_record(scope, &delta_names, &d_vals).into());
        }
        let arr = v8::Array::new_with_elements(scope, &elements);
        Ok(v8_record!(scope, self.k,
            k_instrument_id: batch_inst, k_deltas: arr,
            k_flags: v8::Integer::new_from_unsigned(scope, u32::from(batch.flags)),
            k_sequence: v8_num(scope, batch.sequence as f64),
            k_ts_event: v8_ms(scope, batch.ts_event.as_u64()), k_ts_init: v8_ms(scope, batch.ts_init.as_u64()),
        ).into())
    }

    fn prepare_bars(
        &mut self,
        scope: &mut v8::PinScope<'_, '_>,
        bars: &[BarType],
    ) -> Result<(), String> {
        for &bar in bars {
            let spec = bar.spec();
            let unit = match spec.aggregation {
                BarAggregation::Second => "s",
                BarAggregation::Minute => "m",
                BarAggregation::Hour => "h",
                BarAggregation::Day => "d",
                BarAggregation::Week => "w",
                _ => return Err(format!("Unsupported bar timeframe: {bar}")),
            };
            self.bar_type_strs.insert(
                bar,
                BarStrings {
                    bar_type: v8_interned(scope, &bar.to_string())?,
                    instrument_id: v8_interned(scope, &bar.instrument_id().to_string())?,
                    timeframe: v8_interned(scope, &format!("{}{unit}", spec.step))?,
                },
            );
        }
        Ok(())
    }

    #[inline]
    fn build_bar<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        bar: &Bar,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let strings = self
            .bar_type_strs
            .get(&bar.bar_type)
            .ok_or("Unbound bar type")?;
        let bar_type = v8::Local::new(scope, &strings.bar_type);
        let instrument_id = v8::Local::new(scope, &strings.instrument_id);
        let timeframe = v8::Local::new(scope, &strings.timeframe);
        let ty = v8::Local::new(scope, &self.k.v_bar);
        Ok(v8_record!(scope, self.k,
            k_type: ty, k_bar_type: bar_type, k_instrument_id: instrument_id, k_timeframe: timeframe,
            k_open: v8_num(scope, bar.open.as_f64()), k_high: v8_num(scope, bar.high.as_f64()),
            k_low: v8_num(scope, bar.low.as_f64()), k_close: v8_num(scope, bar.close.as_f64()),
            k_volume: v8_num(scope, bar.volume.as_f64()),
            k_ts_event: v8_ms(scope, bar.ts_event.as_u64()), k_ts_init: v8_ms(scope, bar.ts_init.as_u64()),
        ).into())
    }

    #[inline]
    fn build_mark_funding<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        ev: &MarkFundingEvent,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = Self::intern_cached(&mut self.instrument_strs, scope, ev.instrument_id)?;
        Ok(v8_record!(scope, self.k,
            k_instrument_id: inst,
            k_mark_price: v8_num(scope, ev.mark_price), k_index_price: v8_num(scope, ev.index_price),
            k_funding_rate: v8_num(scope, ev.funding_rate),
            k_next_funding_ts_ms: v8_num(scope, ev.next_funding_ts_ms as f64),
            k_ts_event: v8_ms(scope, ev.ts_event_ns),
        ).into())
    }
}

pub struct TsStrategyCore {
    invoke: Option<v8::Global<v8::Function>>,
    market_cache: Option<V8MarketCache>,
    runtime: GuardedJsRuntime,
    declaration: StrategyIndicatorSubscriptions,
    native_declarations: BTreeMap<String, Value>,
    param_schema: BTreeMap<String, StrategyParamSpec>,
    params: BTreeMap<String, Value>,
    param_version: u64,
    started: bool,
    has_custom_indicators: bool,
    callbacks: StrategyMarketCallbacks,
    quote_cache_only: bool,
    pub execution_callbacks: bool,
}

impl Drop for TsStrategyCore {
    fn drop(&mut self) {
        self.runtime
            .drop_handles((self.market_cache.take(), self.invoke.take()));
    }
}

#[derive(Clone, Copy)]
pub enum MarketEvent<'a> {
    Quote(&'a QuoteTick),
    Trade(&'a TradeTick),
    BookDeltas(&'a OrderBookDeltas),
    Bar(&'a Bar),
}

enum FastCall<'a> {
    Market(&'a str, MarketEvent<'a>),
    Timer(u64),
    MarkFunding(&'a MarkFundingEvent),
    Execution(&'a StrategyExecutionEvent),
}

fn bind_native(
    session: &Session,
    declarations: BTreeMap<String, Value>,
    bar_type: Option<BarType>,
    indicator_bars: &BTreeMap<String, BarType>,
) -> Result<NativeIndicators, String> {
    let mut indicators = NativeIndicators::default();
    for (name, mut decl) in declarations {
        let target = decl
            .as_object_mut()
            .ok_or("invalid indicator")?
            .remove("instrument");
        let (instrument_id, indicator_bar) = session.indicator_source(
            target
                .as_ref()
                .map(|v| v.as_str().ok_or("invalid indicator target"))
                .transpose()?,
            decl["input"].as_str().ok_or("missing input")?,
            decl.get("timeframe").and_then(Value::as_str),
            bar_type,
            indicator_bars,
        )?;
        let id = indicators
            .registry
            .add(decl, instrument_id, indicator_bar)
            .map_err(|e| format!("Indicator '{name}': {e}"))?;
        if name.is_empty() || indicators.aliases.insert(name, id).is_some() {
            return Err("invalid or duplicate indicator alias".into());
        }
    }
    Ok(indicators)
}

impl TsStrategyCore {
    pub async fn new(
        path: &Path,
        source: &str,
        channel: Option<SharedChannel>,
        sourcemap: Option<PathBuf>,
    ) -> Result<
        (
            Self,
            StrategyMarketCallbacks,
            StrategyIndicatorSubscriptions,
        ),
        String,
    > {
        Self::new_with_guard(path, source, channel, sourcemap, None).await
    }

    pub async fn new_with_guard(
        path: &Path,
        source: &str,
        channel: Option<SharedChannel>,
        sourcemap: Option<PathBuf>,
        guard_config: Option<RuntimeGuardConfig>,
    ) -> Result<
        (
            Self,
            StrategyMarketCallbacks,
            StrategyIndicatorSubscriptions,
        ),
        String,
    > {
        let prepared = PreparedStrategy::compile(path, source)?;
        Self::from_prepared(&prepared, channel, sourcemap, guard_config).await
    }

    pub async fn from_prepared(
        prepared: &PreparedStrategy,
        channel: Option<SharedChannel>,
        sourcemap: Option<PathBuf>,
        guard_config: Option<RuntimeGuardConfig>,
    ) -> Result<
        (
            Self,
            StrategyMarketCallbacks,
            StrategyIndicatorSubscriptions,
        ),
        String,
    > {
        let guard_config = if let Some(tier) = prepared.tier {
            Some(guard_config.unwrap_or_default().with_bundle_tier(tier))
        } else {
            guard_config
        };
        let source = prepared.source.clone();
        let sdk = transpiled_sdk()?;
        let heap_limit_bytes = guard_config
            .as_ref()
            .map_or(DEFAULT_HEAP_LIMIT_BYTES, |c| c.heap_limit_bytes);
        crate::init_platform();
        let budget = MemoryBudget::new(
            guard_config
                .as_ref()
                .map_or(DEFAULT_BUFFER_LIMIT_BYTES, |c| c.buffer_limit_bytes),
            heap_limit_bytes,
        );
        let start = prepared
            .on_isolate
            .as_ref()
            .map(|_| std::time::Instant::now());
        let raw_runtime = JsRuntime::try_new(RuntimeOptions {
            module_loader: Some(Rc::new(StrategyLoader { sdk })),
            extensions: vec![strategy_ops::init()],
            create_params: Some(
                v8::CreateParams::default()
                    .heap_limits(0, heap_limit_bytes)
                    .array_buffer_allocator(budget.allocator()),
            ),
            ..Default::default()
        })
        .map_err(|e| e.to_string())?;
        if let (Some(observe), Some(start)) = (&prepared.on_isolate, start) {
            observe(start.elapsed());
        }
        let mut runtime =
            GuardedJsRuntime::new(raw_runtime, guard_config.as_ref(), budget.clone())?;
        runtime.sourcemap = match sourcemap {
            Some(path) => Some(Arc::new(LazyMap::new(path)?)),
            None => prepared.sourcemap.clone(),
        };
        let (
            invoke,
            callbacks,
            subscriptions,
            native_declarations,
            execution_callbacks,
            param_schema,
            params,
            has_custom_indicators,
            market_cache,
        ) = runtime
            .run(true, async move |js| {
                {
                    let state = js.op_state();
                    let mut state = state.borrow_mut();
                    if let Some(channel) = channel {
                        state.put(channel);
                    }
                    state.put(budget.clone());
                    state.put(NativeIndicators::default());
                    state.put(LocalMarket::default());
                }
                {
                    let book_keys = {
                        deno_core::scope!(scope, js);
                        BookV8Keys {
                            names: [
                                v8_interned(scope, "instrument_id")?,
                                v8_interned(scope, "bids")?,
                                v8_interned(scope, "asks")?,
                                v8_interned(scope, "ts_ms")?,
                            ],
                            inst_strs: HashMap::new(),
                        }
                    };
                    js.op_state().borrow_mut().put(book_keys);
                }

                if let Some(seed) = guard_config.as_ref().and_then(|g| g.historical_seed) {
                    js.execute_script(
                        "velo:historical-rng",
                        format!(
                            "(() => {{ globalThis.__veloHistorical = true; let n = Number(BigInt.asUintN(32, {seed}n ^ ({seed}n >> 32n))); \
                             Math.random = () => {{ n = (n + 0x6D2B79F5) | 0; \
                             let t = Math.imul(n ^ (n >>> 15), n | 1); \
                             t ^= t + Math.imul(t ^ (t >>> 7), t | 61); \
                             return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }}; }})();"
                        ),
                    ).map_err(|e| e.to_string())?;
                }
                let level = guard_config.as_ref().map_or(1,|c|c.log_level.map_or(4,|l|l as u32));
                let sink=guard_config.and_then(|c|c.log_sink);
                let send_logs=sink.is_some();
                if let Some(sink)=sink {js.op_state().borrow_mut().put(sink);}
                let bootstrap = js
                    .execute_script("velo:bootstrap", BOOTSTRAP)
                    .map_err(|e| e.to_string())?;
                let bootstrap = as_function(js, bootstrap)?;
                // Disable string compilation before any strategy module runs.
                {
                    deno_core::scope!(scope, js);
                    scope.get_current_context().set_allow_generation_from_strings(false);
                }

                let specifier =
                    ModuleSpecifier::parse(STRATEGY_MODULE).map_err(|e| e.to_string())?;
                let entry = js
                    .load_main_es_module_from_code(&specifier, source)
                    .await
                    .map_err(|e| e.to_string())?;
                let eval = js.mod_evaluate(entry);
                if budget.check_heap(js.v8_isolate()) {
                    return Err(GuardFault::OutOfMemory.message().to_owned());
                }
                js.with_event_loop_promise(eval, PollEventLoopOptions::default())
                    .await
                    .map_err(|e| e.to_string())?;
                if budget.check_heap(js.v8_isolate()) {
                    return Err(GuardFault::OutOfMemory.message().to_owned());
                }
                let namespace = js.get_module_namespace(entry).map_err(|e| e.to_string())?;
                let args = {
                    deno_core::scope!(scope, js);
                    let ns = v8::Local::new(scope, namespace);
                    let level = v8::Integer::new_from_unsigned(scope,level);
                    let send_logs = v8::Boolean::new(scope,send_logs);
                    let limit = v8::Integer::new_from_unsigned(scope, 128);
                    [
                        v8::Global::new(scope, v8_val(ns)),
                        v8::Global::new(scope, v8_val(limit)),
                        v8::Global::new(scope,v8_val(level)),
                        v8::Global::new(scope,v8_val(send_logs)),
                    ]
                };
                let prepared = js
                    .call_with_args(&bootstrap, &args)
                    .await
                    .map_err(|e| e.to_string())?;
                let (
                    invoke,
                    callbacks,
                    subscriptions,
                    native_declarations,
                    execution_callbacks,
                    param_schema,
                    params,
                    has_custom_indicators,
                ) = {
                    deno_core::scope!(scope, js);
                    let arr = v8::Local::<v8::Array>::try_from(v8::Local::new(scope, prepared))
                        .map_err(|e| e.to_string())?;
                    let v0 = arr
                        .get_index(scope, 0)
                        .ok_or("Missing strategy dispatcher")?;
                    let invoke =
                        v8::Local::<v8::Function>::try_from(v0).map_err(|e| e.to_string())?;
                    let v1 = arr
                        .get_index(scope, 1)
                        .ok_or("Missing strategy market callbacks")?;
                    let callbacks: StrategyMarketCallbacks =
                        serde_v8::from_v8(scope, v1).map_err(|e| e.to_string())?;
                    let v2 = arr
                        .get_index(scope, 2)
                        .ok_or("Missing strategy indicator subscriptions")?;
                    let subscriptions: StrategyIndicatorSubscriptions =
                        serde_v8::from_v8(scope, v2).map_err(|e| e.to_string())?;
                    let v3 = arr
                        .get_index(scope, 3)
                        .ok_or("Missing native indicator declarations")?;
                    let native = v8::Local::<v8::String>::try_from(v3)
                        .map_err(|e| e.to_string())?
                        .to_rust_string_lossy(scope);
                    let native_declarations =
                        serde_json::from_str(&native).map_err(|e| e.to_string())?;
                    let execution_callbacks = arr.get_index(scope, 4).is_some_and(|v| v.is_true());
                    let v5 = arr
                        .get_index(scope, 5)
                        .ok_or("Missing strategy param declarations")?;
                    let raw_params = v8::Local::<v8::String>::try_from(v5)
                        .map_err(|e| e.to_string())?
                        .to_rust_string_lossy(scope);
                    let raw_schema: BTreeMap<String, StrategyParamSpec> =
                        serde_json::from_str(&raw_params)
                            .map_err(|e| format!("Invalid strategy params schema: {e}"))?;
                    let (param_schema, params) = validate_param_schema(raw_schema)?;
                    let has_custom_indicators =
                        arr.get_index(scope, 6).is_some_and(|v| v.is_true());
                    (
                        v8::Global::new(scope, invoke),
                        callbacks,
                        subscriptions,
                        native_declarations,
                        execution_callbacks,
                        param_schema,
                        params,
                        has_custom_indicators,
                    )
                };
                if !params.is_empty() {
                    let init_args = {
                        deno_core::scope!(scope, js);
                        let hook = v8::String::new(scope, "__init_params")
                            .ok_or("Could not allocate param init hook name")?;
                        let params_v8 =
                            serde_v8::to_v8(scope, &params).map_err(|e| e.to_string())?;
                        let ver_v8 = v8::Integer::new_from_unsigned(scope, 1);
                        [
                            v8::Global::new(scope, v8_val(hook)),
                            v8::Global::new(scope, params_v8),
                            v8::Global::new(scope, v8_val(ver_v8)),
                        ]
                    };
                    js.call_with_args(&invoke, &init_args)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                IndicatorRegistry::validate_declarations(&native_declarations)?;
                let market_cache = {
                    deno_core::scope!(scope, js);
                    V8MarketCache::new(scope)?
                };
                Ok((
                    invoke,
                    callbacks,
                    subscriptions,
                    native_declarations,
                    execution_callbacks,
                    param_schema,
                    params,
                    has_custom_indicators,
                    market_cache,
                ))
            })
            .await?;
        Ok((
            Self {
                invoke: Some(invoke),
                market_cache: Some(market_cache),
                runtime,
                declaration: subscriptions.clone(),
                native_declarations,
                param_schema,
                params,
                param_version: 1,
                started: false,
                has_custom_indicators,
                callbacks,
                quote_cache_only: subscriptions.roles.is_empty()
                    && !callbacks.quote
                    && !subscriptions.inputs.quote,
                execution_callbacks,
            },
            callbacks,
            subscriptions,
        ))
    }

    #[must_use]
    pub fn guard_fault(&self) -> Option<GuardFault> {
        self.runtime.guard_fault()
    }
    #[must_use]
    pub fn is_oom(&self) -> bool {
        self.guard_fault() == Some(GuardFault::OutOfMemory)
    }
    #[must_use]
    pub fn param_schema(&self) -> &BTreeMap<String, StrategyParamSpec> {
        &self.param_schema
    }
    #[must_use]
    pub fn params(&self) -> &BTreeMap<String, Value> {
        &self.params
    }
    #[must_use]
    pub fn param_version(&self) -> u64 {
        self.param_version
    }

    #[must_use]
    pub fn has_indicator_deps(&self) -> bool {
        self.declaration
            .roles
            .iter()
            .any(|r| r.depends_on.iter().any(|d| d.starts_with("indicator:")))
    }

    /// Returns sorted aliases of currently initialized native & custom indicators.
    pub async fn warmed_indicators(&mut self) -> Vec<String> {
        let mut warmed: Vec<String> = {
            let state = self.runtime.op_state();
            let state = state.borrow();
            let ind = state.borrow::<NativeIndicators>();
            ind.aliases
                .iter()
                .filter(|&(_, &id)| ind.registry.is_warmed(id))
                .map(|(k, _)| k.clone())
                .collect()
        };
        if self.has_custom_indicators
            && let Ok(custom) = self.invoke("__warmed", None).await
        {
            warmed.extend(custom);
        }
        warmed.sort();
        warmed.dedup();
        warmed
    }

    pub(crate) fn bind_market(
        &mut self,
        session: &Session,
        snapshot: StrategyMarketSnapshot,
    ) -> Result<(), String> {
        self.runtime
            .op_state()
            .borrow_mut()
            .borrow_mut::<LocalMarket>()
            .bind(session, snapshot)
    }

    /// For synchronous single-market backtests only. The cache must still
    /// represent the delivered quote when the strategy reads its book.
    pub fn defer_quote_book(
        &mut self,
        read: impl Fn(&QuoteTick, usize) -> Option<BookSnapshot> + 'static,
    ) {
        self.runtime
            .op_state()
            .borrow_mut()
            .borrow_mut::<LocalMarket>()
            .defer_quote_book(Box::new(read));
    }

    /// Updates the zero-latency local L2 order book cache read by `ctx.book()`.
    pub fn update_book_snapshot(&mut self, snapshot: BookSnapshot) {
        self.runtime
            .op_state()
            .borrow_mut()
            .borrow_mut::<LocalMarket>()
            .update_book(snapshot);
    }

    pub async fn start(
        &mut self,
        instrument_id: InstrumentId,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
    ) -> Result<Vec<String>, String> {
        self.start_with_params(instrument_id, bar_type, indicator_bars, BTreeMap::new())
            .await
    }

    pub async fn start_with_params(
        &mut self,
        instrument_id: InstrumentId,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        initial_params: BTreeMap<String, Value>,
    ) -> Result<Vec<String>, String> {
        let bars = build_bar_type_table(bar_type, &indicator_bars);
        self.start_session(
            Session::all(instrument_id),
            bar_type,
            indicator_bars,
            bars,
            initial_params,
        )
        .await
    }

    pub async fn start_session(
        &mut self,
        session: Session,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        bars: Vec<BarType>,
        initial_params: BTreeMap<String, Value>,
    ) -> Result<Vec<String>, String> {
        self.initialize_session(
            session,
            bar_type,
            indicator_bars,
            bars,
            initial_params,
            false,
        )
        .await
    }

    pub async fn initialize_session(
        &mut self,
        session: Session,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        bars: Vec<BarType>,
        initial_params: BTreeMap<String, Value>,
        defer_start: bool,
    ) -> Result<Vec<String>, String> {
        self.runtime.check_preconditions()?;
        if self.started {
            return Err("duplicate Start".into());
        }
        session.validate_start(&self.declaration, bar_type, &indicator_bars, &bars)?;
        let resolved_params = if initial_params.is_empty() {
            self.params.clone()
        } else {
            validate_param_updates(&self.param_schema, &self.params, &initial_params)?
        };
        let indicators = bind_native(
            &session,
            std::mem::take(&mut self.native_declarations),
            bar_type,
            &indicator_bars,
        )?;
        self.params = resolved_params;
        self.param_version = 1;
        let invoke = self.invoke.as_ref().ok_or("Missing dispatcher")?;
        let cache = self.market_cache.as_mut().ok_or("Missing market cache")?;
        let res = self.runtime.run(true, async |js| {
            {
                deno_core::scope!(scope, js);
                cache.prepare_bars(scope, &bars)?;
            }
            {
                let state = js.op_state();
                let mut state = state.borrow_mut();
                state.put(indicators);
                state.put(session.clone());
                state.put(bars);
            }
            let args = {
                deno_core::scope!(scope, js);
                let hook = v8::String::new(scope, if defer_start { "__prepare" } else { "on_start" })
                    .ok_or("Could not allocate startup hook name")?;
                let event = v8::undefined(scope);
                let details = serde_v8::to_v8(scope, serde_json::json!({
                    "bar_type": bar_type, "indicator_bars": indicator_bars,
                    "params": self.params, "param_version": self.param_version,
                    "session": {
                        "session_id": session.session_id, "instrument_table": session.instrument_table,
                        "tradable_indices": session.tradable_indices, "roles": session.roles,
                        "subscriptions": session.subscriptions,
                    },
                })).map_err(|e| e.to_string())?;
                [
                    v8::Global::new(scope, v8_val(hook)),
                    v8::Global::new(scope, v8_val(event)),
                    v8::Global::new(scope, details),
                ]
            };
            call_logs(js, invoke, &args).await
        }).await;
        if res.is_ok() {
            self.started = true;
        }
        res
    }

    pub async fn update_params(
        &mut self,
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
    ) -> Result<(u64, BTreeMap<String, Value>, Vec<String>), String> {
        self.runtime.check_preconditions()?;
        if let Some(expected) = expected_version
            && expected != self.param_version
        {
            return Err(format!(
                "Parameter version mismatch: expected {expected}, current is {}",
                self.param_version
            ));
        }
        let next_params = validate_param_updates(&self.param_schema, &self.params, &updates)?;
        let next_version = self
            .param_version
            .checked_add(1)
            .ok_or_else(|| "Parameter version overflow".to_owned())?;
        let invoke = self.invoke.as_ref().ok_or("Missing dispatcher")?;
        let res = self
            .runtime
            .run(false, async |js| {
                let args = {
                    deno_core::scope!(scope, js);
                    let hook = v8::String::new(scope, "__update_params")
                        .ok_or("Could not allocate update_params hook name")?;
                    let params_v8 =
                        serde_v8::to_v8(scope, &next_params).map_err(|e| e.to_string())?;
                    let ver_v8 = v8::Number::new(scope, next_version as f64);
                    [
                        v8::Global::new(scope, v8_val(hook)),
                        v8::Global::new(scope, params_v8),
                        v8::Global::new(scope, v8_val(ver_v8)),
                    ]
                };
                call_logs(js, invoke, &args).await
            })
            .await;
        let logs = match res {
            Ok(logs) => logs,
            Err(err) => {
                if self.guard_fault().is_none() {
                    let _ = self.invoke("__rollback_params", None).await;
                    if let Some(fault) = self.guard_fault() {
                        return Err(fault.message().to_owned());
                    }
                }
                return Err(err);
            }
        };
        self.invoke("__commit_params", None).await?;
        self.params = next_params;
        self.param_version = next_version;
        Ok((self.param_version, self.params.clone(), logs))
    }

    pub async fn invoke(
        &mut self,
        hook: &str,
        event: Option<MarketEvent<'_>>,
    ) -> Result<Vec<String>, String> {
        if let Some(ev) = event {
            return self.invoke_fast(FastCall::Market(hook, ev)).await;
        }
        let invoke = self.invoke.as_ref().ok_or("Missing dispatcher")?;
        self.runtime
            .run(hook == "on_start", async |js| {
                let args = {
                    deno_core::scope!(scope, js);
                    let h = v8::String::new(scope, hook).ok_or("Could not allocate hook name")?;
                    let u = v8::undefined(scope);
                    [
                        v8::Global::new(scope, v8_val(h)),
                        v8::Global::new(scope, v8_val(u)),
                    ]
                };
                call_logs(js, invoke, &args).await
            })
            .await
    }

    /// Invokes `on_timer(ctx, now_ms)` on the single-scope fast path.
    pub async fn invoke_timer(&mut self, now_ms: u64) -> Result<Vec<String>, String> {
        self.invoke_fast(FastCall::Timer(now_ms)).await
    }

    /// Invokes `on_mark_funding(ctx, ev)` with pure numeric fields on the single-scope fast path.
    pub async fn invoke_mark_funding(
        &mut self,
        ev: &MarkFundingEvent,
    ) -> Result<Vec<String>, String> {
        self.invoke_fast(FastCall::MarkFunding(ev)).await
    }

    pub async fn invoke_execution(
        &mut self,
        event: &StrategyExecutionEvent,
    ) -> Result<Vec<String>, String> {
        self.invoke_fast(FastCall::Execution(event)).await
    }

    /// Each callback in a coalesced batch gets its own execution window.
    pub async fn process_step_batch(
        &mut self,
        batch: &StepBatch,
        warming_up: bool,
    ) -> Result<Vec<String>, String> {
        self.runtime.check_preconditions()?;
        let mut all_logs = Vec::new();
        for &(id, source) in &batch.gaps {
            all_logs.extend(self.invalidate(id, source).await?);
        }
        for ev in &batch.execution_events {
            all_logs.extend(self.invoke_execution(ev).await?);
        }
        // A quote and its snapshot become visible together just before the
        // callback. Earlier callbacks must not observe the tail of the batch.
        for snap in &batch.book_snapshots {
            if !batch
                .quotes
                .iter()
                .any(|q| q.instrument_id == snap.instrument_id)
                && !batch
                    .book_deltas
                    .iter()
                    .any(|d| d.instrument_id == snap.instrument_id)
            {
                self.update_book_snapshot(snap.clone());
            }
        }
        if !warming_up {
            for mf in &batch.mark_funding {
                all_logs.extend(self.invoke_mark_funding(mf).await?);
            }
        }
        for d in &batch.book_deltas {
            all_logs.extend(
                self.process_market_frame(
                    MarketEvent::BookDeltas(d),
                    warming_up,
                    Some(&batch.book_snapshots),
                )
                .await?,
            );
        }
        for t in &batch.trades {
            all_logs.extend(
                self.process_market(MarketEvent::Trade(t), warming_up)
                    .await?,
            );
        }
        for q in &batch.quotes {
            all_logs.extend(
                self.process_market_frame(
                    MarketEvent::Quote(q),
                    warming_up,
                    Some(&batch.book_snapshots),
                )
                .await?,
            );
        }
        for b in &batch.bars {
            all_logs.extend(self.process_market(MarketEvent::Bar(b), warming_up).await?);
        }
        if let Some(now_ms) = batch.timer_now_ms
            && !warming_up
        {
            all_logs.extend(self.invoke_timer(now_ms).await?);
        }
        Ok(all_logs)
    }

    async fn invoke_fast(&mut self, call: FastCall<'_>) -> Result<Vec<String>, String> {
        let is_start = matches!(call, FastCall::Market("on_start", _));
        let invoke_global = self.invoke.as_ref().ok_or("Missing dispatcher")?;
        let cache = self.market_cache.as_mut().ok_or("Missing market cache")?;
        self.runtime
            .run(is_start, async move |js| {
                let logs = (|| -> Result<Vec<String>, String> {
                    deno_core::scope!(scope, js);
                    let (hook_local, arg_local): (v8::Local<v8::Value>, v8::Local<v8::Value>) =
                        match call {
                            FastCall::Market(hook, ev) => {
                                let h = match hook {
                                    "on_quote" => v8::Local::new(scope, &cache.k.hook_quote).into(),
                                    "on_trade" => v8::Local::new(scope, &cache.k.hook_trade).into(),
                                    "on_book_deltas" => {
                                        v8::Local::new(scope, &cache.k.hook_book_deltas).into()
                                    }
                                    "on_bar" => v8::Local::new(scope, &cache.k.hook_bar).into(),
                                    other => v8_str_bytes(scope, other.as_bytes())?.into(),
                                };
                                let a = match ev {
                                    MarketEvent::Quote(t) => cache.build_quote(scope, t)?,
                                    MarketEvent::Trade(t) => cache.build_trade(scope, t)?,
                                    MarketEvent::BookDeltas(d) => {
                                        cache.build_book_deltas(scope, d)?
                                    }
                                    MarketEvent::Bar(b) => cache.build_bar(scope, b)?,
                                };
                                (h, a)
                            }
                            FastCall::Timer(now_ms) => (
                                v8::Local::new(scope, &cache.k.hook_timer).into(),
                                v8_num(scope, now_ms as f64).into(),
                            ),
                            FastCall::MarkFunding(ev) => (
                                v8::Local::new(scope, &cache.k.hook_mark_funding).into(),
                                cache.build_mark_funding(scope, ev)?,
                            ),
                            FastCall::Execution(ev) => (
                                v8::Local::new(scope, &cache.k.hook_execution).into(),
                                serde_v8::to_v8(scope, execution::ExecutionPayload(ev))
                                    .map_err(|e| e.to_string())?,
                            ),
                        };
                    let func = v8::Local::new(scope, invoke_global);
                    let recv = v8::undefined(scope).into();
                    v8::tc_scope!(let tc_scope, scope);
                    match func.call(tc_scope, recv, &[hook_local, arg_local]) {
                        Some(val) => extract_logs_fast(tc_scope, val),
                        None => Err(tc_scope.exception().map_or_else(
                            || "Strategy execution terminated".to_owned(),
                            |exc| {
                                deno_core::error::JsError::from_v8_exception(tc_scope, exc)
                                    .to_string()
                            },
                        )),
                    }
                })()?;
                js.run_event_loop(PollEventLoopOptions::default())
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(logs)
            })
            .await
    }

    pub async fn invalidate(
        &mut self,
        id: InstrumentId,
        source: InputGap,
    ) -> Result<Vec<String>, String> {
        {
            let state = self.runtime.op_state();
            let mut state = state.borrow_mut();
            state.borrow_mut::<LocalMarket>().gap(id, source);
            state
                .borrow_mut::<NativeIndicators>()
                .registry
                .invalidate(id, source);
        }
        let invoke = self.invoke.as_ref().ok_or("Missing dispatcher")?;
        self.runtime
            .run(false, async |js| {
                let args = {
                    deno_core::scope!(scope, js);
                    let hook = v8::String::new(scope, "__input_gap")
                        .ok_or("gap hook allocation failed")?;
                    let info = serde_v8::to_v8(scope, serde_json::json!([id, source]))
                        .map_err(|e| e.to_string())?;
                    [
                        v8::Global::new(scope, v8_val(hook)),
                        v8::Global::new(scope, info),
                    ]
                };
                call_logs(js, invoke, &args).await
            })
            .await
    }

    pub async fn invoke_market(&mut self, event: MarketEvent<'_>) -> Result<Vec<String>, String> {
        self.process_market(event, false).await
    }

    pub async fn process_market(
        &mut self,
        event: MarketEvent<'_>,
        warming_up: bool,
    ) -> Result<Vec<String>, String> {
        self.process_market_frame(event, warming_up, None).await
    }

    async fn process_market_frame(
        &mut self,
        event: MarketEvent<'_>,
        warming_up: bool,
        snapshots: Option<&[BookSnapshot]>,
    ) -> Result<Vec<String>, String> {
        self.runtime.check_preconditions()?;
        let (hook, input, registered) = match event {
            MarketEvent::Quote(q) => ("on_quote", Input::Quote(q), self.callbacks.quote),
            MarketEvent::Trade(t) => ("on_trade", Input::Trade(t), self.callbacks.trade),
            MarketEvent::BookDeltas(d) => (
                "on_book_deltas",
                Input::BookDeltas(d),
                self.callbacks.book_deltas,
            ),
            MarketEvent::Bar(b) => ("on_bar", Input::Bar(b), self.callbacks.bar),
        };
        {
            let state = self.runtime.op_state();
            let state = state.borrow();
            if let Some(s) = state.try_borrow::<Session>() {
                match event {
                    MarketEvent::Quote(q) => s.index(q.instrument_id, |x| x.quote),
                    MarketEvent::Trade(t) => s.index(t.instrument_id, |x| x.trade),
                    MarketEvent::BookDeltas(d) => s.index(d.instrument_id, |x| {
                        x.book_deltas && d.deltas.iter().all(|e| e.instrument_id == d.instrument_id)
                    }),
                    MarketEvent::Bar(b) => s.index(b.instrument_id(), |x| {
                        x.bar && state.borrow::<Vec<BarType>>().contains(&b.bar_type)
                    }),
                }
                .map_err(|e| e.to_string())?;
            }
        }
        if let MarketEvent::Quote(q) = event {
            let state = self.runtime.op_state();
            let mut state = state.borrow_mut();
            let market = state.borrow_mut::<LocalMarket>();
            if snapshots.is_some() || market.is_worker() {
                let book = snapshots
                    .unwrap_or_default()
                    .iter()
                    .filter(|s| {
                        s.instrument_id == q.instrument_id && s.ts_ms <= q.ts_event.as_millis()
                    })
                    .max_by_key(|s| s.ts_ms);
                market.quote(*q, book);
                // Form A may need current prices for timer or order callbacks
                // even when neither a hook nor an indicator consumes quotes.
                if self.quote_cache_only && market.is_worker() {
                    return Ok(Vec::new());
                }
            }
        }
        let gap = self
            .runtime
            .op_state()
            .borrow()
            .borrow::<NativeIndicators>()
            .registry
            .discontinuity(input);
        if let Some((id, source)) = gap {
            self.invalidate(id, source).await?;
        }
        if self
            .runtime
            .op_state()
            .borrow()
            .borrow::<NativeIndicators>()
            .registry
            .waiting_for_snapshot(input)
        {
            if let MarketEvent::BookDeltas(d) = event {
                self.runtime
                    .op_state()
                    .borrow_mut()
                    .borrow_mut::<LocalMarket>()
                    .gap(d.instrument_id, InputGap::BookDeltas);
            }
            return Ok(vec![]);
        }
        self.runtime
            .op_state()
            .borrow_mut()
            .borrow_mut::<NativeIndicators>()
            .registry
            .update(input)?;
        // Never publish a cache snapshot until its associated deltas have
        // passed continuity checks, including the first snapshot after a gap.
        if let MarketEvent::BookDeltas(d) = event {
            let state = self.runtime.op_state();
            let mut state = state.borrow_mut();
            let market = state.borrow_mut::<LocalMarket>();
            market.book_in_sync(d.instrument_id);
            if let Some(snapshot) = snapshots
                .unwrap_or_default()
                .iter()
                .find(|s| s.instrument_id == d.instrument_id && s.ts_ms <= d.ts_event.as_millis())
            {
                market.update_book(snapshot.clone());
            }
        }
        // Native indicators and role subscriptions can require input without
        // a JS consumer. Preserve cancellation even when skipping V8.
        if !self.has_custom_indicators && (warming_up || !registered) {
            return Ok(Vec::new());
        }
        if warming_up {
            return self.invoke(&format!("__warmup_{hook}"), Some(event)).await;
        }
        self.invoke(hook, Some(event)).await
    }
}

async fn call_logs(
    js: &mut JsRuntime,
    invoke: &v8::Global<v8::Function>,
    args: &[v8::Global<v8::Value>],
) -> Result<Vec<String>, String> {
    let result = js
        .call_with_args(invoke, args)
        .await
        .map_err(|e| e.to_string())?;
    js.run_event_loop(PollEventLoopOptions::default())
        .await
        .map_err(|e| e.to_string())?;
    deno_core::scope!(scope, js);
    let logs = v8::Local::new(scope, result);
    extract_logs_fast(scope, logs)
}

fn extract_logs_fast<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
) -> Result<Vec<String>, String> {
    if let Ok(arr) = v8::Local::<v8::Array>::try_from(value) {
        let len = arr.length();
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut logs = Vec::with_capacity(len as usize);
        for i in 0..len {
            let item = arr
                .get_index(scope, i)
                .ok_or_else(|| "Missing strategy log item".to_owned())?;
            logs.push(
                v8::Local::<v8::String>::try_from(item)
                    .map_err(|e| e.to_string())?
                    .to_rust_string_lossy(scope),
            );
        }
        return Ok(logs);
    }
    serde_v8::from_v8(scope, value).map_err(|e| e.to_string())
}

/// Format both deno_core errors and direct callback exceptions after leaving
/// the isolate so debug information stays entirely on the Rust side.
fn format_v8_exception(error: String, sourcemap: Option<&LazyMap>) -> String {
    match sourcemap {
        Some(map) => map.format(error),
        None => error,
    }
}

fn as_function(
    runtime: &mut JsRuntime,
    value: v8::Global<v8::Value>,
) -> Result<v8::Global<v8::Function>, String> {
    deno_core::scope!(scope, runtime);
    let func = v8::Local::<v8::Function>::try_from(v8::Local::new(scope, value))
        .map_err(|e| e.to_string())?;
    Ok(v8::Global::new(scope, func))
}

use velo_strategy_bundler::aliases;

fn transpile(path: &Path, source: &str, strategy: bool) -> Result<String, String> {
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, source, SourceType::ts()).parse();
    if let Some(err) = parsed.errors.first() {
        return Err(format!("TypeScript parse error: {err}"));
    }
    let mut program = parsed.program;
    let analysis = SemanticBuilder::new()
        .with_check_syntax_error(true)
        .build(&program);
    if let Some(err) = analysis.errors.first() {
        return Err(format!("TypeScript syntax error: {err}"));
    }
    if strategy {
        aliases::validate(&program, &analysis.semantic)?;
    }
    let result = Transformer::new(&allocator, path, &TransformOptions::default())
        .build_with_scoping(analysis.semantic.into_scoping(), &mut program);
    if let Some(err) = result.errors.first() {
        return Err(format!("TypeScript transform error: {err}"));
    }
    Ok(Codegen::new().build(&program).code)
}

pub fn read_source(path: &Path) -> Result<String, String> {
    let file = File::open(path).map_err(|e| format!("Could not open strategy source: {e}"))?;
    let mut source = String::new();
    let limit = if path.extension().is_some_and(|ext| ext == "mjs") {
        MAX_BUNDLE_BYTES
    } else {
        MAX_SOURCE_BYTES
    };
    file.take(limit as u64 + 1)
        .read_to_string(&mut source)
        .map_err(|e| format!("Could not read UTF-8 strategy source: {e}"))?;
    if source.len() > limit {
        return Err(format!("Strategy source exceeds {limit} bytes"));
    }
    Ok(source)
}

struct StrategyLoader {
    sdk: String,
}

impl ModuleLoader for StrategyLoader {
    fn resolve(
        &self,
        specifier: &str,
        _referrer: &str,
        kind: ResolutionKind,
    ) -> Result<ModuleSpecifier, JsErrorBox> {
        let resolved = match (kind, specifier) {
            (ResolutionKind::MainModule, STRATEGY_MODULE) => STRATEGY_MODULE,
            (ResolutionKind::Import, SDK_IMPORT) => SDK_MODULE,
            _ => {
                return Err(JsErrorBox::generic(format!(
                    "Strategy import is not allowed: {specifier}"
                )));
            }
        };
        ModuleSpecifier::parse(resolved).map_err(|e| JsErrorBox::generic(e.to_string()))
    }

    fn load(
        &self,
        specifier: &ModuleSpecifier,
        _referrer: Option<&ModuleLoadReferrer>,
        _options: ModuleLoadOptions,
    ) -> ModuleLoadResponse {
        let source = if specifier.as_str() == SDK_MODULE {
            Ok(self.sdk.clone())
        } else {
            Err(format!("Unsupported strategy module: {specifier}"))
        };
        ModuleLoadResponse::Sync(
            source
                .map(|code| {
                    ModuleSource::new(
                        ModuleType::JavaScript,
                        ModuleSourceCode::String(code.into()),
                        specifier,
                        None,
                    )
                })
                .map_err(JsErrorBox::generic),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, io, rc::Rc};

    use nautilus_model::{
        data::QuoteTick,
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };
    use velo_command::strategy::StrategyQueryResult;
    use velo_strategy_step::{
        BookSnapshot, MarkFundingEvent, Session, StepBatch, StrategyQuery, StrategyTrade,
        StrategyTradeAction,
    };

    use super::*;
    use crate::channel::StrategyHostChannel;

    #[derive(Default)]
    struct TestChannel {
        trades: Vec<StrategyTradeAction>,
        queries: Vec<StrategyQuery>,
    }

    impl StrategyHostChannel for TestChannel {
        fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
            self.queries.push(query);
            Ok(StrategyQueryResult::Ok {
                data: serde_json::json!({ "ok": true }),
            })
        }

        fn push_trade(&mut self, action: StrategyTradeAction) -> io::Result<()> {
            self.trades.push(action);
            Ok(())
        }
    }

    #[tokio::test]
    async fn numeric_v8_hot_path_binary_trade_book_timer_and_mark_funding() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let source = r#"
import { defineStrategy } from "@velo/strategy-sdk";

let lastBidCloid = "";

export default defineStrategy({
  roles: [
    { name: "btc", permission: "trade", inputs: ["quote"] },
    { name: "eth", permission: "trade", inputs: ["quote"] },
  ],
  timer_ms: 250,
  on_quote(ctx, q) {
    if (typeof q.bid_price !== "number" || typeof q.ts_event !== "number") {
      throw new Error("Expected numeric market fields");
    }
    if (Object.isFrozen(q)) {
      throw new Error("Market object should not be Object.freeze'd on hot path");
    }
    const snap = ctx.book(q.instrument_id, 2);
    if (!snap || snap.bids.length === 0) {
      throw new Error("Expected zero-latency local book snapshot");
    }
    lastBidCloid = ctx.trade.limit({
      instrument: q.instrument_id,
      side: "BUY",
      amount: 0.01,
      price: q.bid_price - 1,
      tif: "alo",
      ttl_ms: 1500,
    });
    if (typeof lastBidCloid !== "string" || !lastBidCloid.startsWith("S")) {
      throw new Error("Expected synchronous deterministic cloid string");
    }
  },
  on_timer(ctx, nowMs) {
    if (lastBidCloid) {
      ctx.trade.batchModify({
        instrument: "btc",
        modifies: [{ order_id: lastBidCloid, price: 49995.5 }],
        ttl_ms: 1000,
      });
      ctx.log("timer:" + nowMs);
    }
  },
  on_mark_funding(ctx, ev) {
    if (typeof ev.mark_price !== "number" || typeof ev.funding_rate !== "number") {
      throw new Error("Expected numeric mark/funding");
    }
    ctx.log("mf:" + ev.mark_price + ":" + ev.funding_rate);
  },
});
"#;
        let chan = Rc::new(RefCell::new(TestChannel::default()));
        let (mut rt, callbacks, _) =
            TsStrategyCore::new(Path::new("hft.ts"), source, Some(chan.clone()), None)
                .await
                .unwrap();
        assert!(callbacks.quote);
        assert!(callbacks.mark_funding);
        assert_eq!(callbacks.timer_ms, Some(250));

        let session = Session::multi(
            vec![("btc".into(), btc), ("eth".into(), eth)],
            vec![callbacks, callbacks],
        );
        rt.start_session(session, None, BTreeMap::new(), vec![], BTreeMap::new())
            .await
            .unwrap();

        let batch = StepBatch {
            execution_events: vec![],
            timer_now_ms: Some(1_700_000_000_250),
            mark_funding: vec![MarkFundingEvent {
                instrument_id: btc,
                mark_price: 50001.25,
                index_price: 50000.0,
                funding_rate: 0.0001,
                next_funding_ts_ms: 1_700_003_600_000,
                ts_event_ns: 1_700_000_000_000_000_000,
                ts_init_ns: 0,
            }],
            quotes: vec![QuoteTick::new(
                btc,
                Price::from("50000.0"),
                Price::from("50000.5"),
                Quantity::from("1.0"),
                Quantity::from("2.0"),
                1_700_000_000_000_000_000u64.into(),
                1_700_000_000_000_000_000u64.into(),
            )],
            trades: vec![],
            book_deltas: vec![],
            book_snapshots: vec![BookSnapshot {
                instrument_id: btc,
                bids: vec![(50000.0, 1.0), (49999.0, 2.0)],
                asks: vec![(50000.5, 2.0)],
                ts_ms: 1_700_000_000_000,
            }],
            bars: vec![],
            gaps: vec![],
        };
        let logs = rt.process_step_batch(&batch, false).await.unwrap();
        assert_eq!(logs, vec!["mf:50001.25:0.0001", "timer:1700000000250"]);

        let trades = &chan.borrow().trades;
        assert_eq!(trades.len(), 2);
        assert!(matches!(
            &trades[0].trade,
            StrategyTrade::Limit {
                instrument_id,
                price,
                ttl_ms: Some(1500),
                ..
            } if *instrument_id == btc && price == "49999"
        ));
        assert!(matches!(
            &trades[1].trade,
            StrategyTrade::BatchModify {
                instrument_id,
                modifies,
                ttl_ms: Some(1000),
            } if *instrument_id == btc && modifies.len() == 1 && modifies[0].order_id == trades[0].cloid
        ));
    }

    #[tokio::test]
    async fn a_gap_blocks_attached_depth_until_a_fresh_snapshot() {
        use nautilus_model::{
            data::{BookOrder, OrderBookDelta, OrderBookDeltas},
            enums::{BookAction, OrderSide},
        };
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let (mut rt, callbacks, _) = TsStrategyCore::new(
            Path::new("depth.ts"),
            "export default { on_book_deltas() {}, on_quote() {} };",
            Some(Rc::new(RefCell::new(TestChannel::default()))),
            None,
        )
        .await
        .unwrap();
        rt.start_session(
            Session::single(btc, callbacks),
            None,
            BTreeMap::new(),
            vec![],
            BTreeMap::new(),
        )
        .await
        .unwrap();
        let depth = |rt: &mut TsStrategyCore| {
            rt.runtime
                .op_state()
                .borrow()
                .borrow::<LocalMarket>()
                .book(btc)
                .map(|b| b.bids.len())
        };
        let snap = BookSnapshot {
            instrument_id: btc,
            bids: vec![(100.0, 1.0), (99.0, 1.0)],
            asks: vec![(101.0, 1.0)],
            ts_ms: 0,
        };
        let p = Price::from("100.0");
        let q = Quantity::from("1.0");
        for seq in [1_u64, 3, 4, 5] {
            let ts = seq.into();
            let reset = matches!(seq, 1 | 5);
            let delta = if reset {
                OrderBookDelta::clear(btc, seq, ts, ts)
            } else {
                OrderBookDelta::new(
                    btc,
                    BookAction::Add,
                    BookOrder::new(OrderSide::Buy, p, q, seq),
                    0,
                    seq,
                    ts,
                    ts,
                )
            };
            let mut batch = StepBatch {
                book_deltas: vec![OrderBookDeltas::new(btc, vec![delta])],
                book_snapshots: vec![snap.clone()],
                ..Default::default()
            };
            rt.process_step_batch(&batch, false).await.unwrap();
            assert_eq!(depth(&mut rt), reset.then_some(2));
            batch.book_deltas.clear();
            batch
                .quotes
                .push(QuoteTick::new(btc, p, Price::from("101.0"), q, q, ts, ts));
            rt.process_step_batch(&batch, false).await.unwrap();
            assert_eq!(depth(&mut rt), Some(if reset { 2 } else { 1 }));
        }
    }

    #[tokio::test]
    async fn params_rollback_and_readonly_on_param_change() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let source = r#"
export default {
  params: {
    spread: { type: "number", default: 5, min: 1, max: 50 },
  },
  on_param_change(ctx, next) {
    if (next.spread === 20) {
      ctx.trade.limit({ side: "BUY", amount: "0.01", price: "50000" });
    }
    if (next.spread === 30) {
      throw new Error("bad spread");
    }
    ctx.log("updated:" + next.spread);
  },
};
"#;
        let chan = Rc::new(RefCell::new(TestChannel::default()));
        let (mut rt, _, _) = TsStrategyCore::new(Path::new("p.ts"), source, Some(chan), None)
            .await
            .unwrap();
        rt.start(btc, None, BTreeMap::new()).await.unwrap();

        assert!(
            rt.update_params(
                BTreeMap::from([("spread".into(), serde_json::json!(20))]),
                Some(1),
            )
            .await
            .is_err()
        );
        assert_eq!(rt.param_version(), 1);
        assert!(
            rt.update_params(
                BTreeMap::from([("spread".into(), serde_json::json!(30))]),
                Some(1),
            )
            .await
            .is_err()
        );
        assert_eq!(rt.param_version(), 1);

        let (ver, params, logs) = rt
            .update_params(
                BTreeMap::from([("spread".into(), serde_json::json!(12))]),
                Some(1),
            )
            .await
            .unwrap();
        assert_eq!(ver, 2);
        assert_eq!(params["spread"], serde_json::json!(12.0));
        assert_eq!(logs, vec!["updated:12"]);
    }

    #[tokio::test]
    async fn structured_logs_bound_fields_and_skip_disabled_debug() {
        use velo_command::strategy_log::{LogLevel, LogLine};
        let rows = Arc::new(std::sync::Mutex::new(Vec::<LogLine>::new()));
        let capture = rows.clone();
        let config = RuntimeGuardConfig {
            log_sink: Some(crate::LogSink(Arc::new(move |row| {
                capture.lock().unwrap().push(row);
                true
            }))),
            ..Default::default()
        };
        let source = r#"
        export default {timer_ms:100,on_timer(ctx){
            const bad={get data(){throw Error("getter")}};
            for(let i=0;i<1000000;i++) ctx.log.debug(null,bad);
        },on_start(ctx){
            if (!Object.isFrozen(ctx.log) || typeof globalThis.console !== "undefined") throw Error("logger");
            ctx.log("plain");
            const fields=Object.create({inherited:1});
            Object.assign(fields,{n:1,missing:null,ok:true,nested:{a:1},array:[0],bad:Infinity,fn:()=>1});
            Object.defineProperty(fields,"getter",{get(){throw Error("accessed")},enumerable:true});
            ctx.log.info("a\u0000b\n",fields);
            ctx.log.warn("width",{a:1,b:2,c:3,d:4,e:5,f:6,g:7,h:8,i:9});
            ctx.log.error("x".repeat(600),{v:"s".repeat(200)});
            ctx.log("界".repeat(512),{v:"你".repeat(128)});
            for(let i=0;i<20;i++)ctx.log("last");
        }}"#;
        let (mut rt, _, _) =
            TsStrategyCore::new_with_guard(Path::new("log.ts"), source, None, None, Some(config))
                .await
                .unwrap();
        let text = rt
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap();
        assert!(rt.invoke_timer(100).await.unwrap().is_empty());
        let t = std::time::Instant::now();
        for i in 2..=11 {
            assert!(rt.invoke_timer(i * 100).await.unwrap().is_empty());
        }
        eprintln!(
            "10M warmed, gated debug calls including ten dispatches: {:?}",
            t.elapsed()
        );
        assert_eq!(text.len(), 16);
        assert_eq!(&text[..2], ["plain", "ab"]);
        let rows = rows.lock().unwrap();
        assert_eq!(rows.len(), 16);
        assert_eq!(rows[0].level, LogLevel::Info);
        assert_eq!(rows[0].hook.as_deref(), Some("on_start"));
        assert_eq!(rows[1].fields.len(), 3);
        assert_eq!(rows[2].level, LogLevel::Warn);
        assert_eq!(rows[2].fields.len(), 8);
        assert_eq!(rows[3].level, LogLevel::Error);
        assert_eq!(rows[3].msg.len(), 512);
        assert_eq!(rows[3].fields["v"].as_str().unwrap().len(), 128);
        assert!(
            rows.iter()
                .all(|r| serde_json::to_vec(r).unwrap().len() <= 1024)
        );
    }

    #[tokio::test]
    async fn form_b_roles_query_precedence_and_warmed_indicators() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let sol = InstrumentId::from("SOL-USD-PERP.HYPERLIQUID");
        let source = r#"
import { Indicators, VeloIndicator, VeloStrategy } from "@velo/strategy-sdk";

const CustomSig = VeloIndicator({
  input: "quote",
  create: () => ({ update: () => ({ ok: 1 }) }),
});

export default VeloStrategy({
  roles: [
    { name: "leader", permission: "observe", inputs: ["quote"] },
    { name: "BTC", permission: "trade", inputs: ["quote"], depends_on: ["indicator:fast", "indicator:custom_sig"] },
  ],
  indicators: {
    fast: Indicators.ema({ period: 1, input: "quote", instrument: "leader" }),
    custom_sig: CustomSig({ instrument: "leader" }),
  },
  on_start(ctx) {
    if (!Object.isFrozen(ctx.roles) || ctx.roles.leader !== "BTC-USD-PERP.HYPERLIQUID" || ctx.roles.BTC !== "ETH-USD-PERP.HYPERLIQUID") {
      throw new Error("bad ctx.roles");
    }
    ctx.query.positions("BTC");
    ctx.query.fills("BTC");
    try {
      ctx.query.positions("SOL");
      throw new Error("expected unknown_instrument for unbound SOL");
    } catch (e) {
      if (e.code !== "unknown_instrument") throw e;
    }
    try {
      ctx.trade.market({ instrument: "leader", side: "BUY", amount: "0.01" });
      throw new Error("expected unauthorized_instrument for observe role");
    } catch (e) {
      if (e.code !== "unauthorized_instrument") throw e;
    }
    ctx.trade.cancelAll({ all_owned: true });
  },
});
"#;
        struct ResolveChannel {
            queries: Vec<StrategyQuery>,
            trades: Vec<StrategyTradeAction>,
            sol: InstrumentId,
        }
        impl StrategyHostChannel for ResolveChannel {
            fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
                if let StrategyQuery::ResolveMarket { ref instrument } = query {
                    if instrument == "SOL" {
                        return Ok(StrategyQueryResult::Ok {
                            data: serde_json::json!(self.sol.to_string()),
                        });
                    }
                    return Ok(StrategyQueryResult::Error {
                        error: velo_command::protocol::CommandError::new(
                            "unknown_instrument",
                            "not found",
                        ),
                    });
                }
                self.queries.push(query);
                Ok(StrategyQueryResult::Ok {
                    data: serde_json::json!([]),
                })
            }
            fn push_trade(&mut self, action: StrategyTradeAction) -> io::Result<()> {
                self.trades.push(action);
                Ok(())
            }
        }
        let chan = Rc::new(RefCell::new(ResolveChannel {
            queries: vec![],
            trades: vec![],
            sol,
        }));
        let (mut rt, _, subs) =
            TsStrategyCore::new(Path::new("form_b.ts"), source, Some(chan.clone()), None)
                .await
                .unwrap();
        assert_eq!(subs.roles.len(), 2);
        assert!(rt.has_indicator_deps());
        let plan = velo_strategy_step::RolePlan::compile(
            &subs,
            &BTreeMap::from([("leader".into(), btc), ("BTC".into(), eth)]),
        )
        .unwrap()
        .unwrap();
        let bar_table = plan.bars.values().copied().collect();
        rt.start_session(plan.session, None, plan.bars, bar_table, BTreeMap::new())
            .await
            .unwrap();
        assert!(rt.warmed_indicators().await.is_empty());

        let q = QuoteTick::new(
            btc,
            Price::from("50000"),
            Price::from("50001"),
            Quantity::from("1"),
            Quantity::from("1"),
            1_000_000_000u64.into(),
            1_000_000_000u64.into(),
        );
        rt.invoke_market(MarketEvent::Quote(&q)).await.unwrap();
        assert_eq!(rt.warmed_indicators().await, vec!["custom_sig", "fast"]);

        let ch = chan.borrow();
        assert_eq!(
            ch.queries,
            vec![
                StrategyQuery::Positions {
                    instrument: Some(eth.to_string())
                },
                StrategyQuery::Fills {
                    instrument: Some(eth.to_string()),
                    from_ms: None,
                    to_ms: None
                },
            ]
        );
        assert!(matches!(ch.trades.as_slice(), [a] if a.trade == StrategyTrade::CancelAllOwned {}));
    }

    #[tokio::test]
    async fn define_strategy_rejects_duplicate_indicator_keys() {
        let source = r#"
import { defineStrategy, indicators } from "@velo/strategy-sdk";
export default defineStrategy({
  indicators: {
    fast: indicators.ema({ period: 5 }),
    fast: indicators.ema({ period: 10 }),
  },
  on_bar() {},
});
"#;
        let err = match TsStrategyCore::new(Path::new("dup_define.ts"), source, None, None).await {
            Ok(_) => panic!("expected duplicate indicator key error"),
            Err(e) => e,
        };
        assert!(err.contains("Duplicate"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn single_instrument_cancel_all_and_ff_order_lifecycle_events() {
        use nautilus_model::{
            events::{OrderCancelRejected, OrderExpired, OrderModifyRejected, OrderUpdated},
            identifiers::{AccountId, ClientOrderId, StrategyId, TraderId, VenueOrderId},
        };

        let source = r#"
import { defineStrategy } from "@velo/strategy-sdk";
export default defineStrategy({
  on_start(ctx) {
    ctx.trade.cancelAll();
  },
  on_order_event(ctx, ev) {
    if (ev.ts_event !== 0 || "ts_init" in ev || "trader_id" in ev) throw Error("execution payload");
    ctx.log(`ev:${ev.type}:${ev.client_order_id}`);
  },
});
"#;
        struct RecChan(Vec<StrategyTradeAction>);
        impl StrategyHostChannel for RecChan {
            fn query(&mut self, _: StrategyQuery) -> io::Result<StrategyQueryResult> {
                Ok(StrategyQueryResult::Ok {
                    data: serde_json::json!(null),
                })
            }
            fn push_trade(&mut self, action: StrategyTradeAction) -> io::Result<()> {
                self.0.push(action);
                Ok(())
            }
        }
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let chan = Rc::new(RefCell::new(RecChan(Vec::new())));
        let (mut rt, _, _) = TsStrategyCore::new_with_guard(
            Path::new("ff_ev.ts"),
            source,
            Some(chan.clone()),
            None,
            Some(RuntimeGuardConfig {
                buffer_limit_bytes: 0,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        rt.start_session(
            Session::single(btc, StrategyMarketCallbacks::default()),
            None,
            BTreeMap::new(),
            vec![],
            BTreeMap::new(),
        )
        .await
        .unwrap();
        assert!(
            matches!(chan.borrow().0.as_slice(), [a] if matches!(a.trade, StrategyTrade::CancelAll { .. }))
        );

        let (tid, sid, cid, vid, acc) = (
            TraderId::from("TRADER-1"),
            StrategyId::from("STRAT-1"),
            ClientOrderId::from("O-1"),
            VenueOrderId::from("V-1"),
            AccountId::from("HYPERLIQUID-001"),
        );
        let events = vec![
            StrategyExecutionEvent::OrderUpdated(OrderUpdated::new(
                tid,
                sid,
                btc,
                cid,
                Quantity::from("0.01"),
                Default::default(),
                1u64.into(),
                1u64.into(),
                false,
                Some(vid),
                Some(acc),
                Some(Price::from("50100")),
                None,
                None,
                false,
            )),
            StrategyExecutionEvent::OrderModifyRejected(OrderModifyRejected::new(
                tid,
                sid,
                btc,
                cid,
                "post_only".into(),
                Default::default(),
                2u64.into(),
                2u64.into(),
                false,
                Some(vid),
                Some(acc),
            )),
            StrategyExecutionEvent::OrderCancelRejected(OrderCancelRejected::new(
                tid,
                sid,
                btc,
                cid,
                "unknown".into(),
                Default::default(),
                3u64.into(),
                3u64.into(),
                false,
                Some(vid),
                Some(acc),
            )),
            StrategyExecutionEvent::OrderExpired(OrderExpired::new(
                tid,
                sid,
                btc,
                cid,
                Default::default(),
                4u64.into(),
                4u64.into(),
                false,
                Some(vid),
                Some(acc),
            )),
        ];
        let mut logs = Vec::new();
        for ev in &events {
            logs.extend(rt.invoke_execution(ev).await.unwrap());
        }
        assert_eq!(
            logs,
            vec![
                "ev:OrderUpdated:O-1",
                "ev:OrderModifyRejected:O-1",
                "ev:OrderCancelRejected:O-1",
                "ev:OrderExpired:O-1",
            ]
        );
    }

    #[tokio::test]
    async fn threaded_cancel_reads_the_id_once_and_delivers_the_nested_trade_first() {
        use crate::driver::spawn_strategy;
        use velo_strategy_step::{StepReply, StepRequest};

        async fn start(options: &str) -> Vec<StrategyTradeAction> {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("nested.ts");
            let source = r#"
                export default { on_start(ctx) {
                    let reads = 0;
                    function nextId() {
                        ctx.trade.market({ side: "BUY", amount: 1 });
                        return ["first", "second", "third"][reads++];
                    }
                    ctx.trade.cancel(OPTIONS);
                    ctx.log(String(reads));
                } };
            "#
            .replace("OPTIONS", options);
            std::fs::write(&path, source).unwrap();
            let mut driver = spawn_strategy(&path, None, 8).await.unwrap().driver;
            let mut session = Session::all(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"));
            session.session_id = 1;
            let request = StepRequest::Start {
                session,
                market: Default::default(),
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: vec![],
                initial_params: BTreeMap::new(),
            };
            driver.send(request, 1, 1).unwrap();
            let reply = driver.receive().await.unwrap();
            driver.cancel();
            driver.exit.await.unwrap().unwrap();
            let StepReply::StepDone { trades, logs } = reply else {
                panic!("expected StepDone, got {reply:?}");
            };
            assert_eq!(logs, ["1"]);
            trades
        }

        let plain = start("{ order_id: nextId() }").await;
        let getter = start("{ get order_id() { return nextId(); } }").await;
        assert_eq!(getter, plain);
        assert_eq!(getter.len(), 2);
        assert!(matches!(getter[0].trade, StrategyTrade::Market { .. }));
        assert!(
            matches!(&getter[1].trade, StrategyTrade::Cancel { order_id, .. } if order_id == "first")
        );
    }

    #[tokio::test]
    async fn trade_inputs_read_only_the_required_fields_once_including_batch_legs() {
        let source = r#"
            export default { on_start({ trade }) {
                // Include array lengths and indices. Unexpected keys catch eager
                // reads of unrelated fields even when their values are absent.
                const pending = [];
                function once(obj) {
                    const keys = new Set(Reflect.ownKeys(obj));
                    pending.push(keys);
                    return new Proxy(obj, { get(target, key) {
                        if (!keys.delete(key)) throw Error("unexpected read: " + String(key));
                        return target[key];
                    }});
                }
                const instrument = "BTC-USD-PERP.HYPERLIQUID";
                const base = { instrument, side: "BUY", amount: 1, reduce_only: false };
                const trigger = { ...base, trigger: "2", limit_price: "3" };
                const limit = { ...base, price: "4", tif: "gtc" };
                const market = { ...base, slippage_bps: 5 };
                const extra = { sl: "1", tp: 2, ttl_ms: 3 };
                const leg = { order_id: "modify", amount: "5", price: 6 };
                trade.market(once({ ...market, ...extra }));
                trade.limit(once({ ...limit, ...extra }));
                trade.stop(once({ ...trigger, ttl_ms: 7 }));
                trade.take(once({ ...trigger, ttl_ms: 8 }));
                trade.amend(once({ ...leg, instrument, ttl_ms: 9 }));
                trade.batchModify(once({ instrument, ttl_ms: 10, modifies: once([once(leg)]) }));
                trade.batch(once({ instrument, ttl_ms: 11, orders: once([
                    once({ ...market, kind: "market" }), once({ ...limit, kind: "limit" }),
                    once({ ...trigger, kind: "stop" }), once({ ...trigger, kind: "take" }),
                ]) }));
                trade.batchCancel(once({ instrument, order_ids: once(["a", "b"]) }));
                trade.cancelAll(once({ instrument }));
                trade.cancelAll(once({ all_owned: true }));
                trade.close(once({ instrument, amount: 1, ttl_ms: 12 }));
                // A rejected input must not touch later getters or submit a partial frame.
                const unexpected = () => { throw Error("eager read"); };
                try {
                    trade.market({ amount: false, get sl() { unexpected(); } });
                    throw Error("invalid amount accepted");
                } catch (e) { if (!/Invalid strategy trade amount/.test(e.message)) throw e; }
                try {
                    trade.batchModify({ modifies: [leg, { order_id: "", get price() { unexpected(); } }] });
                    throw Error("empty ID accepted");
                } catch (e) { if (!/requires order_id/.test(e.message)) throw e; }
                trade.cancel(once({ instrument, order_id: "after" }));
                for (const keys of pending) {
                    if (keys.size) throw Error("unread fields: " + [...keys].join(","));
                }
            } };
        "#;
        let channel = Rc::new(RefCell::new(TestChannel::default()));
        let (mut rt, _, _) =
            TsStrategyCore::new(Path::new("fields.ts"), source, Some(channel.clone()), None)
                .await
                .unwrap();
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        rt.start(btc, None, BTreeMap::new()).await.unwrap();
        let trades = &channel.borrow().trades;
        assert_eq!(trades.len(), 12);
        assert!(
            matches!(&trades[4].trade, StrategyTrade::Amend { order_id, .. } if order_id == "modify")
        );
        assert!(
            matches!(&trades[5].trade, StrategyTrade::BatchModify { modifies, .. } if modifies[0].order_id == "modify")
        );
        assert!(
            matches!(&trades[6].trade, StrategyTrade::Batch { orders, .. } if orders.len() == 4)
        );
        assert!(
            matches!(&trades[11].trade, StrategyTrade::Cancel { order_id, .. } if order_id == "after")
        );
    }

    #[tokio::test]
    async fn trade_frame_preflight_is_exact_and_host_views_work_at_full_budget() {
        let source = r#"
            globalThis.held = new Uint8Array(4096);
            export default {
                on_start(ctx) {
                    // tag, instrument, length-prefixed S1-1, order_id length = 11.
                    const exact = "x".repeat(65515) + "a\u00e9\u4e2d\ud83d\ude80";
                    const cancel = order_id => ctx.trade.cancel({order_id});
                    const reject = (fn, pattern) => {
                        try { fn(); } catch (e) { if (pattern.test(e.message)) return; throw e; }
                        throw Error("invalid frame accepted");
                    };
                    cancel(exact);
                    reject(() => cancel(exact + "x"), /64 KiB/);
                    reject(() => cancel("x".repeat(65536)), /u16/);
                    reject(() => cancel("\ud83d\ude80".repeat(16384)), /u16/);
                    reject(() => cancel("a\ud800"), /surrogate/);
                    reject(() => cancel("\udfff"), /surrogate/);
                    reject(() => ctx.trade.batchCancel({
                        order_ids: ["x".repeat(32765), "y".repeat(32765)]
                    }), /64 KiB/);
                    reject(() => ctx.trade.batchModify({
                        ttl_ms: 1, modifies: [{ order_id: "x", price: "y".repeat(65520) }]
                    }), /64 KiB/);
                    // No strategy hooks may run during the actual write.
                    const fail = () => { throw Error("unexpected prototype dispatch"); };
                    DataView.prototype.setUint16 = fail;
                    Uint8Array.prototype.subarray = fail;
                    String.prototype.codePointAt = fail;
                    const ids = ["head", "tail"];
                    Object.defineProperty(ids, "1", { get() {
                        cancel("nested");
                        return "tail";
                    }});
                    ctx.trade.batchCancel({ order_ids: ids });
                    ctx.log("full");
                },
                on_stop(ctx) { ctx.trade.cancelAll(); ctx.log("stopped"); },
            };
        "#;
        let chan = Rc::new(RefCell::new(TestChannel::default()));
        let (mut rt, _, _) = TsStrategyCore::new_with_guard(
            Path::new("frame.ts"),
            source,
            Some(chan.clone()),
            None,
            Some(RuntimeGuardConfig {
                buffer_limit_bytes: 4096,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let mut session = Session::all(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"));
        session.session_id = 1;
        let logs = rt
            .start_session(session, None, BTreeMap::new(), vec![], BTreeMap::new())
            .await
            .unwrap();
        assert_eq!(logs, ["full"]);
        assert_eq!(rt.invoke("on_stop", None).await.unwrap(), ["stopped"]);
        let trades = &chan.borrow().trades;
        assert_eq!(trades.len(), 4);
        let StrategyTrade::Cancel { order_id, .. } = &trades[0].trade else {
            panic!()
        };
        assert_eq!(order_id.len(), 65525);
        assert!(order_id.ends_with("a\u{e9}\u{4e2d}\u{1f680}"));
        assert!(
            matches!(&trades[1].trade, StrategyTrade::Cancel {order_id, ..} if order_id == "nested")
        );
        assert!(
            matches!(&trades[2].trade, StrategyTrade::BatchCancel {order_ids, ..} if order_ids == &["head", "tail"])
        );
        assert!(matches!(trades[3].trade, StrategyTrade::CancelAll { .. }));
    }

    #[tokio::test]
    async fn oversized_heap_blocks_submission_before_callback_returns() {
        let chan = Rc::new(RefCell::new(TestChannel::default()));
        let (mut rt, _, _) = TsStrategyCore::new_with_guard(
            Path::new("heap.ts"),
            "let a; export default { on_start(ctx) { a=new Array(10*1024*1024).fill(1); ctx.trade.cancelAll(); } };",
            Some(chan.clone()), None, Some(RuntimeGuardConfig::default()),
        ).await.unwrap();
        let err = rt
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err, GuardFault::OutOfMemory.message());
        assert!(chan.borrow().trades.is_empty());
    }

    #[tokio::test]
    async fn caught_oom_blocks_trades_in_the_same_callback_and_empty_later_steps() {
        let chan = Rc::new(RefCell::new(TestChannel::default()));
        let (mut rt, _, _) = TsStrategyCore::new_with_guard(
            Path::new("reject.ts"),
            r#"export default { on_start(ctx) {
                try { new Uint8Array(1); } catch {}
                try { ctx.trade.cancelAll(); } catch {}
            } };"#,
            Some(chan.clone()),
            None,
            Some(RuntimeGuardConfig {
                buffer_limit_bytes: 0,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        assert!(
            rt.start(btc, None, BTreeMap::new())
                .await
                .unwrap_err()
                .contains("OOM")
        );
        assert!(chan.borrow().trades.is_empty());
        assert!(
            rt.process_step_batch(&StepBatch::default(), false)
                .await
                .unwrap_err()
                .contains("OOM")
        );
    }
}
