use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    rc::Rc,
};

use deno_core::{
    JsRuntime, ModuleLoadOptions, ModuleLoadReferrer, ModuleLoadResponse, ModuleLoader,
    ModuleSource, ModuleSourceCode, ModuleSpecifier, ModuleType, OpState, PollEventLoopOptions,
    ResolutionKind, RuntimeOptions, op2, serde_v8, v8,
};
use deno_error::JsErrorBox;
use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide},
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
use velo_command::{
    indicator_registry::{read_module, valid_name},
    strategy::{
        BookSnapshot, MarkFundingEvent, StrategyExecutionEvent, StrategyIndicatorSubscriptions,
        StrategyMarketCallbacks, StrategyParamSpec, StrategyQuery, StrategyQueryResult,
        validate_param_schema, validate_param_updates,
    },
    strategy_wire::{
        InputGap, Session, StepBatch, build_bar_type_table, decode_trade_action_binary,
    },
};

use crate::{
    channel::SharedChannel,
    guard::{DEFAULT_HEAP_LIMIT_BYTES, GuardFault, RuntimeGuard, RuntimeGuardConfig},
    indicators::{IndicatorRegistry, Input},
};

const STRATEGY_MODULE: &str = "velo:strategy.ts";
const SDK_IMPORT: &str = "@velo/strategy-sdk";
const SDK_MODULE: &str = "velo:strategy-sdk";
const INDICATOR_IMPORT: &str = "@velo/indicators/";
const INDICATOR_MODULE: &str = "velo:indicator/";
const SDK_SOURCE: &str = include_str!("../../../packages/strategy-sdk/index.ts");
const BOOTSTRAP: &str = include_str!("bootstrap.js");
const HEAP_LIMIT_BYTES: usize = DEFAULT_HEAP_LIMIT_BYTES;
const MAX_SOURCE_BYTES: usize = 1024 * 1024;

#[derive(Default)]
struct LocalBookCache {
    by_instrument: HashMap<InstrumentId, BookSnapshot>,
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
        .map_err(|error| JsErrorBox::type_error(format!("Invalid strategy query: {error}")))?;
    let channel = state
        .try_borrow::<SharedChannel>()
        .ok_or_else(|| JsErrorBox::generic("Strategy query connection is unavailable"))?;
    channel
        .borrow_mut()
        .query(query)
        .map_err(|error| JsErrorBox::generic(error.to_string()))
}

#[op2(fast)]
fn op_strategy_trade_bin(state: &OpState, #[buffer] buf: &[u8]) -> Result<(), JsErrorBox> {
    let session = state
        .try_borrow::<Session>()
        .ok_or_else(|| JsErrorBox::type_error("Unbound session"))?;
    let action = decode_trade_action_binary(buf, session)
        .map_err(|error| JsErrorBox::type_error(format!("Invalid binary trade action: {error}")))?;
    let channel = state
        .try_borrow::<SharedChannel>()
        .ok_or_else(|| JsErrorBox::generic("Strategy trade connection is unavailable"))?;
    channel
        .borrow_mut()
        .submit(session, action)
        .map_err(|error| JsErrorBox::generic(error.to_string()))
}

#[op2]
fn op_strategy_book<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    state: &OpState,
    inst_idx: u32,
    depth: u32,
) -> Result<v8::Local<'s, v8::Value>, JsErrorBox> {
    let Some(session) = state.try_borrow::<Session>() else {
        return Ok(v8::null(scope).into());
    };
    let Some(&inst_id) = session.instrument_table.get(inst_idx as usize) else {
        return Ok(v8::null(scope).into());
    };
    let books = state.borrow::<LocalBookCache>();
    let Some(snap) = books.by_instrument.get(&inst_id) else {
        return Ok(v8::null(scope).into());
    };
    let limit = (depth as usize).max(1);
    let build_levels = |scope: &mut v8::PinScope<'s, '_>, levels: &[(f64, f64)]| {
        let count = levels.len().min(limit);
        let mut elems: Vec<v8::Local<'s, v8::Value>> = Vec::with_capacity(count);
        for &(px, sz) in &levels[..count] {
            let pair = [
                v8::Number::new(scope, px).into(),
                v8::Number::new(scope, sz).into(),
            ];
            elems.push(v8::Array::new_with_elements(scope, &pair).into());
        }
        v8::Array::new_with_elements(scope, &elems)
    };
    let bids = build_levels(scope, &snap.bids);
    let asks = build_levels(scope, &snap.asks);
    let inst_v8 = v8::String::new(scope, &inst_id.to_string())
        .ok_or_else(|| JsErrorBox::generic("Could not allocate instrument string"))?;
    let ts_v8 = v8::Number::new(scope, snap.ts_ms as f64);
    let k_inst = v8::String::new(scope, "instrument_id").unwrap();
    let k_bids = v8::String::new(scope, "bids").unwrap();
    let k_asks = v8::String::new(scope, "asks").unwrap();
    let k_ts = v8::String::new(scope, "ts_ms").unwrap();
    let names: [v8::Local<'s, v8::Name>; 4] = [
        k_inst.into(),
        k_bids.into(),
        k_asks.into(),
        k_ts.into(),
    ];
    let values: [v8::Local<'s, v8::Value>; 4] = [
        inst_v8.into(),
        bids.into(),
        asks.into(),
        ts_v8.into(),
    ];
    let null_proto: v8::Local<'s, v8::Value> = v8::null(scope).into();
    Ok(v8::Object::with_prototype_and_properties(scope, null_proto, &names, &values).into())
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

deno_core::extension!(
    strategy_ops,
    ops = [
        op_strategy_query,
        op_strategy_trade_bin,
        op_strategy_book,
        op_strategy_indicator_read
    ]
);

struct GuardedJsRuntime {
    runtime: JsRuntime,
    guard: Option<RuntimeGuard>,
    entered: bool,
}

impl GuardedJsRuntime {
    fn new(mut runtime: JsRuntime, config: Option<&RuntimeGuardConfig>) -> Result<Self, String> {
        let guard = match config {
            Some(cfg) => Some(RuntimeGuard::install(runtime.v8_isolate(), cfg)?),
            None => None,
        };
        Ok(Self {
            runtime,
            guard,
            entered: true,
        })
    }

    fn enter(&mut self) {
        if !self.entered {
            unsafe {
                self.runtime.v8_isolate().enter();
            }
            self.entered = true;
        }
    }

    fn exit(&mut self) {
        if self.entered {
            unsafe {
                self.runtime.v8_isolate().exit();
            }
            self.entered = false;
        }
    }

    fn js(&mut self) -> &mut JsRuntime {
        &mut self.runtime
    }

    fn guard_fault(&self) -> Option<GuardFault> {
        self.guard.as_ref().and_then(RuntimeGuard::fault)
    }

    fn check_preconditions(&mut self) -> Result<(), String> {
        if let Some(guard) = &mut self.guard {
            guard
                .check_preconditions()
                .map_err(|fault| fault.message().to_owned())?;
        }
        Ok(())
    }

    fn enter_start(&mut self) -> Option<u64> {
        self.guard.as_mut().map(|g| {
            let timeout = g.start_timeout();
            g.enter(timeout)
        })
    }

    fn enter_callback(&mut self) -> Option<u64> {
        self.guard.as_mut().map(|g| {
            let timeout = g.callback_timeout();
            g.enter(timeout)
        })
    }

    fn leave(&mut self, token: Option<u64>) -> Option<GuardFault> {
        match (self.guard.as_mut(), token) {
            (Some(guard), Some(gen_token)) => guard.leave(gen_token),
            _ => None,
        }
    }
}

impl Drop for GuardedJsRuntime {
    fn drop(&mut self) {
        self.enter();
        if let Some(guard) = self.guard.take() {
            guard.teardown(self.runtime.v8_isolate());
        }
    }
}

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
fn build_null_record<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    names: &[v8::Local<'s, v8::Name>],
    values: &[v8::Local<'s, v8::Value>],
) -> v8::Local<'s, v8::Object> {
    let null_proto: v8::Local<'s, v8::Value> = v8::null(scope).into();
    v8::Object::with_prototype_and_properties(scope, null_proto, names, values)
}

/// Pre-interned V8 property keys, enum literals, and multi-instrument string caches.
/// Zero `StackFmt` formatting, zero `Object.freeze`, pure `v8::Number` numeric market views.
struct V8MarketCache {
    k_type: v8::Global<v8::String>,
    k_instrument_id: v8::Global<v8::String>,
    k_bid_price: v8::Global<v8::String>,
    k_ask_price: v8::Global<v8::String>,
    k_bid_size: v8::Global<v8::String>,
    k_ask_size: v8::Global<v8::String>,
    k_ts_event: v8::Global<v8::String>,
    k_ts_init: v8::Global<v8::String>,
    k_price: v8::Global<v8::String>,
    k_size: v8::Global<v8::String>,
    k_aggressor_side: v8::Global<v8::String>,
    k_trade_id: v8::Global<v8::String>,
    k_deltas: v8::Global<v8::String>,
    k_flags: v8::Global<v8::String>,
    k_sequence: v8::Global<v8::String>,
    k_action: v8::Global<v8::String>,
    k_order: v8::Global<v8::String>,
    k_side: v8::Global<v8::String>,
    k_order_id: v8::Global<v8::String>,
    k_bar_type: v8::Global<v8::String>,
    k_open: v8::Global<v8::String>,
    k_high: v8::Global<v8::String>,
    k_low: v8::Global<v8::String>,
    k_close: v8::Global<v8::String>,
    k_volume: v8::Global<v8::String>,
    k_mark_price: v8::Global<v8::String>,
    k_index_price: v8::Global<v8::String>,
    k_funding_rate: v8::Global<v8::String>,
    k_next_funding_ts_ms: v8::Global<v8::String>,

    v_quote_tick: v8::Global<v8::String>,
    v_trade_tick: v8::Global<v8::String>,
    v_order_book_delta: v8::Global<v8::String>,
    v_bar: v8::Global<v8::String>,

    v_action_add: v8::Global<v8::String>,
    v_action_update: v8::Global<v8::String>,
    v_action_delete: v8::Global<v8::String>,
    v_action_clear: v8::Global<v8::String>,

    v_side_buy: v8::Global<v8::String>,
    v_side_sell: v8::Global<v8::String>,
    v_side_none: v8::Global<v8::String>,
    v_aggressor_none: v8::Global<v8::String>,

    hook_quote: v8::Global<v8::String>,
    hook_trade: v8::Global<v8::String>,
    hook_book_deltas: v8::Global<v8::String>,
    hook_bar: v8::Global<v8::String>,
    hook_timer: v8::Global<v8::String>,
    hook_mark_funding: v8::Global<v8::String>,
    hook_execution: v8::Global<v8::String>,

    instrument_strs: HashMap<InstrumentId, v8::Global<v8::String>>,
    bar_type_strs: HashMap<BarType, v8::Global<v8::String>>,
}

impl V8MarketCache {
    fn new(scope: &mut v8::PinScope<'_, '_>) -> Result<Self, String> {
        Ok(Self {
            k_type: v8_interned(scope, "type")?,
            k_instrument_id: v8_interned(scope, "instrument_id")?,
            k_bid_price: v8_interned(scope, "bid_price")?,
            k_ask_price: v8_interned(scope, "ask_price")?,
            k_bid_size: v8_interned(scope, "bid_size")?,
            k_ask_size: v8_interned(scope, "ask_size")?,
            k_ts_event: v8_interned(scope, "ts_event")?,
            k_ts_init: v8_interned(scope, "ts_init")?,
            k_price: v8_interned(scope, "price")?,
            k_size: v8_interned(scope, "size")?,
            k_aggressor_side: v8_interned(scope, "aggressor_side")?,
            k_trade_id: v8_interned(scope, "trade_id")?,
            k_deltas: v8_interned(scope, "deltas")?,
            k_flags: v8_interned(scope, "flags")?,
            k_sequence: v8_interned(scope, "sequence")?,
            k_action: v8_interned(scope, "action")?,
            k_order: v8_interned(scope, "order")?,
            k_side: v8_interned(scope, "side")?,
            k_order_id: v8_interned(scope, "order_id")?,
            k_bar_type: v8_interned(scope, "bar_type")?,
            k_open: v8_interned(scope, "open")?,
            k_high: v8_interned(scope, "high")?,
            k_low: v8_interned(scope, "low")?,
            k_close: v8_interned(scope, "close")?,
            k_volume: v8_interned(scope, "volume")?,
            k_mark_price: v8_interned(scope, "mark_price")?,
            k_index_price: v8_interned(scope, "index_price")?,
            k_funding_rate: v8_interned(scope, "funding_rate")?,
            k_next_funding_ts_ms: v8_interned(scope, "next_funding_ts_ms")?,

            v_quote_tick: v8_interned(scope, "QuoteTick")?,
            v_trade_tick: v8_interned(scope, "TradeTick")?,
            v_order_book_delta: v8_interned(scope, "OrderBookDelta")?,
            v_bar: v8_interned(scope, "Bar")?,

            v_action_add: v8_interned(scope, "ADD")?,
            v_action_update: v8_interned(scope, "UPDATE")?,
            v_action_delete: v8_interned(scope, "DELETE")?,
            v_action_clear: v8_interned(scope, "CLEAR")?,

            v_side_buy: v8_interned(scope, "BUY")?,
            v_side_sell: v8_interned(scope, "SELL")?,
            v_side_none: v8_interned(scope, "NO_ORDER_SIDE")?,
            v_aggressor_none: v8_interned(scope, "NO_AGGRESSOR")?,

            hook_quote: v8_interned(scope, "on_quote")?,
            hook_trade: v8_interned(scope, "on_trade")?,
            hook_book_deltas: v8_interned(scope, "on_book_deltas")?,
            hook_bar: v8_interned(scope, "on_bar")?,
            hook_timer: v8_interned(scope, "on_timer")?,
            hook_mark_funding: v8_interned(scope, "on_mark_funding")?,
            hook_execution: v8_interned(scope, "execution")?,

            instrument_strs: HashMap::new(),
            bar_type_strs: HashMap::new(),
        })
    }

    #[inline]
    fn instrument_str<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        id: InstrumentId,
    ) -> Result<v8::Local<'s, v8::String>, String> {
        if let Some(global) = self.instrument_strs.get(&id) {
            return Ok(v8::Local::new(scope, global));
        }
        let local = v8_interned(scope, &id.to_string())?;
        let ret = v8::Local::new(scope, &local);
        self.instrument_strs.insert(id, local);
        Ok(ret)
    }

    #[inline]
    fn bar_type_str<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        bt: BarType,
    ) -> Result<v8::Local<'s, v8::String>, String> {
        if let Some(global) = self.bar_type_strs.get(&bt) {
            return Ok(v8::Local::new(scope, global));
        }
        let local = v8_interned(scope, &bt.to_string())?;
        let ret = v8::Local::new(scope, &local);
        self.bar_type_strs.insert(bt, local);
        Ok(ret)
    }

    #[inline]
    fn build_quote<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        tick: &QuoteTick,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = self.instrument_str(scope, tick.instrument_id)?;
        let ty = v8::Local::new(scope, &self.v_quote_tick);
        let names: [v8::Local<'s, v8::Name>; 8] = [
            v8::Local::new(scope, &self.k_type).into(),
            v8::Local::new(scope, &self.k_instrument_id).into(),
            v8::Local::new(scope, &self.k_bid_price).into(),
            v8::Local::new(scope, &self.k_ask_price).into(),
            v8::Local::new(scope, &self.k_bid_size).into(),
            v8::Local::new(scope, &self.k_ask_size).into(),
            v8::Local::new(scope, &self.k_ts_event).into(),
            v8::Local::new(scope, &self.k_ts_init).into(),
        ];
        let values: [v8::Local<'s, v8::Value>; 8] = [
            ty.into(),
            inst.into(),
            v8::Number::new(scope, tick.bid_price.as_f64()).into(),
            v8::Number::new(scope, tick.ask_price.as_f64()).into(),
            v8::Number::new(scope, tick.bid_size.as_f64()).into(),
            v8::Number::new(scope, tick.ask_size.as_f64()).into(),
            v8::Number::new(scope, (tick.ts_event.as_u64() / 1_000_000) as f64).into(),
            v8::Number::new(scope, (tick.ts_init.as_u64() / 1_000_000) as f64).into(),
        ];
        Ok(build_null_record(scope, &names, &values).into())
    }

    #[inline]
    fn build_trade<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        tick: &TradeTick,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = self.instrument_str(scope, tick.instrument_id)?;
        let side = match tick.aggressor_side {
            AggressorSide::Buy => v8::Local::new(scope, &self.v_side_buy),
            AggressorSide::Sell => v8::Local::new(scope, &self.v_side_sell),
            AggressorSide::NoAggressor => v8::Local::new(scope, &self.v_aggressor_none),
        };
        let trade_id = v8_str_bytes(scope, tick.trade_id.as_str().as_bytes())?;
        let ty = v8::Local::new(scope, &self.v_trade_tick);
        let names: [v8::Local<'s, v8::Name>; 8] = [
            v8::Local::new(scope, &self.k_type).into(),
            v8::Local::new(scope, &self.k_instrument_id).into(),
            v8::Local::new(scope, &self.k_price).into(),
            v8::Local::new(scope, &self.k_size).into(),
            v8::Local::new(scope, &self.k_aggressor_side).into(),
            v8::Local::new(scope, &self.k_trade_id).into(),
            v8::Local::new(scope, &self.k_ts_event).into(),
            v8::Local::new(scope, &self.k_ts_init).into(),
        ];
        let values: [v8::Local<'s, v8::Value>; 8] = [
            ty.into(),
            inst.into(),
            v8::Number::new(scope, tick.price.as_f64()).into(),
            v8::Number::new(scope, tick.size.as_f64()).into(),
            side.into(),
            trade_id.into(),
            v8::Number::new(scope, (tick.ts_event.as_u64() / 1_000_000) as f64).into(),
            v8::Number::new(scope, (tick.ts_init.as_u64() / 1_000_000) as f64).into(),
        ];
        Ok(build_null_record(scope, &names, &values).into())
    }

    fn build_book_deltas<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        batch: &OrderBookDeltas,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let _delta_len = i32::try_from(batch.deltas.len())
            .map_err(|_| "OrderBookDeltas length exceeds V8 array limit".to_owned())?;
        let batch_inst = self.instrument_str(scope, batch.instrument_id)?;
        let delta_ty = v8::Local::new(scope, &self.v_order_book_delta);

        let order_names: [v8::Local<'s, v8::Name>; 4] = [
            v8::Local::new(scope, &self.k_side).into(),
            v8::Local::new(scope, &self.k_price).into(),
            v8::Local::new(scope, &self.k_size).into(),
            v8::Local::new(scope, &self.k_order_id).into(),
        ];
        let delta_names: [v8::Local<'s, v8::Name>; 8] = [
            v8::Local::new(scope, &self.k_type).into(),
            v8::Local::new(scope, &self.k_instrument_id).into(),
            v8::Local::new(scope, &self.k_action).into(),
            v8::Local::new(scope, &self.k_order).into(),
            v8::Local::new(scope, &self.k_flags).into(),
            v8::Local::new(scope, &self.k_sequence).into(),
            v8::Local::new(scope, &self.k_ts_event).into(),
            v8::Local::new(scope, &self.k_ts_init).into(),
        ];

        let mut elements: Vec<v8::Local<'s, v8::Value>> = Vec::with_capacity(batch.deltas.len());
        for delta in &batch.deltas {
            let side = match delta.order.side {
                Some(OrderSide::Buy) => v8::Local::new(scope, &self.v_side_buy),
                Some(OrderSide::Sell) => v8::Local::new(scope, &self.v_side_sell),
                None => v8::Local::new(scope, &self.v_side_none),
            };
            let order_values: [v8::Local<'s, v8::Value>; 4] = [
                side.into(),
                v8::Number::new(scope, delta.order.price.as_f64()).into(),
                v8::Number::new(scope, delta.order.size.as_f64()).into(),
                v8::Number::new(scope, delta.order.order_id as f64).into(),
            ];
            let o_obj = build_null_record(scope, &order_names, &order_values);
            let d_inst = if delta.instrument_id == batch.instrument_id {
                batch_inst
            } else {
                self.instrument_str(scope, delta.instrument_id)?
            };
            let action = match delta.action {
                BookAction::Add => v8::Local::new(scope, &self.v_action_add),
                BookAction::Update => v8::Local::new(scope, &self.v_action_update),
                BookAction::Delete => v8::Local::new(scope, &self.v_action_delete),
                BookAction::Clear => v8::Local::new(scope, &self.v_action_clear),
            };
            let delta_values: [v8::Local<'s, v8::Value>; 8] = [
                delta_ty.into(),
                d_inst.into(),
                action.into(),
                o_obj.into(),
                v8::Integer::new_from_unsigned(scope, u32::from(delta.flags)).into(),
                v8::Number::new(scope, delta.sequence as f64).into(),
                v8::Number::new(scope, (delta.ts_event.as_u64() / 1_000_000) as f64).into(),
                v8::Number::new(scope, (delta.ts_init.as_u64() / 1_000_000) as f64).into(),
            ];
            elements.push(build_null_record(scope, &delta_names, &delta_values).into());
        }

        let arr = v8::Array::new_with_elements(scope, &elements);
        let batch_names: [v8::Local<'s, v8::Name>; 6] = [
            v8::Local::new(scope, &self.k_instrument_id).into(),
            v8::Local::new(scope, &self.k_deltas).into(),
            v8::Local::new(scope, &self.k_flags).into(),
            v8::Local::new(scope, &self.k_sequence).into(),
            v8::Local::new(scope, &self.k_ts_event).into(),
            v8::Local::new(scope, &self.k_ts_init).into(),
        ];
        let batch_values: [v8::Local<'s, v8::Value>; 6] = [
            batch_inst.into(),
            arr.into(),
            v8::Integer::new_from_unsigned(scope, u32::from(batch.flags)).into(),
            v8::Number::new(scope, batch.sequence as f64).into(),
            v8::Number::new(scope, (batch.ts_event.as_u64() / 1_000_000) as f64).into(),
            v8::Number::new(scope, (batch.ts_init.as_u64() / 1_000_000) as f64).into(),
        ];
        Ok(build_null_record(scope, &batch_names, &batch_values).into())
    }

    #[inline]
    fn build_bar<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        bar: &Bar,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let bar_type = self.bar_type_str(scope, bar.bar_type)?;
        let ty = v8::Local::new(scope, &self.v_bar);
        let names: [v8::Local<'s, v8::Name>; 9] = [
            v8::Local::new(scope, &self.k_type).into(),
            v8::Local::new(scope, &self.k_bar_type).into(),
            v8::Local::new(scope, &self.k_open).into(),
            v8::Local::new(scope, &self.k_high).into(),
            v8::Local::new(scope, &self.k_low).into(),
            v8::Local::new(scope, &self.k_close).into(),
            v8::Local::new(scope, &self.k_volume).into(),
            v8::Local::new(scope, &self.k_ts_event).into(),
            v8::Local::new(scope, &self.k_ts_init).into(),
        ];
        let values: [v8::Local<'s, v8::Value>; 9] = [
            ty.into(),
            bar_type.into(),
            v8::Number::new(scope, bar.open.as_f64()).into(),
            v8::Number::new(scope, bar.high.as_f64()).into(),
            v8::Number::new(scope, bar.low.as_f64()).into(),
            v8::Number::new(scope, bar.close.as_f64()).into(),
            v8::Number::new(scope, bar.volume.as_f64()).into(),
            v8::Number::new(scope, (bar.ts_event.as_u64() / 1_000_000) as f64).into(),
            v8::Number::new(scope, (bar.ts_init.as_u64() / 1_000_000) as f64).into(),
        ];
        Ok(build_null_record(scope, &names, &values).into())
    }

    #[inline]
    fn build_mark_funding<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        ev: &MarkFundingEvent,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = self.instrument_str(scope, ev.instrument_id)?;
        let names: [v8::Local<'s, v8::Name>; 6] = [
            v8::Local::new(scope, &self.k_instrument_id).into(),
            v8::Local::new(scope, &self.k_mark_price).into(),
            v8::Local::new(scope, &self.k_index_price).into(),
            v8::Local::new(scope, &self.k_funding_rate).into(),
            v8::Local::new(scope, &self.k_next_funding_ts_ms).into(),
            v8::Local::new(scope, &self.k_ts_event).into(),
        ];
        let values: [v8::Local<'s, v8::Value>; 6] = [
            inst.into(),
            v8::Number::new(scope, ev.mark_price).into(),
            v8::Number::new(scope, ev.index_price).into(),
            v8::Number::new(scope, ev.funding_rate).into(),
            v8::Number::new(scope, ev.next_funding_ts_ms as f64).into(),
            v8::Number::new(scope, (ev.ts_event_ns / 1_000_000) as f64).into(),
        ];
        Ok(build_null_record(scope, &names, &values).into())
    }
}

pub struct StrategyRuntime {
    invoke: Option<v8::Global<v8::Function>>,
    market_cache: Option<V8MarketCache>,
    runtime: GuardedJsRuntime,
    native_declarations: BTreeMap<String, Value>,
    param_schema: BTreeMap<String, StrategyParamSpec>,
    params: BTreeMap<String, Value>,
    param_version: u64,
    started: bool,
    pub execution_callbacks: bool,
}

impl Drop for StrategyRuntime {
    fn drop(&mut self) {
        self.runtime.enter();
        drop(self.market_cache.take());
        drop(self.invoke.take());
    }
}

#[derive(Clone, Copy)]
pub enum MarketEvent<'a> {
    Quote(&'a QuoteTick),
    Trade(&'a TradeTick),
    BookDeltas(&'a OrderBookDeltas),
    Bar(&'a Bar),
}

impl StrategyRuntime {
    pub async fn new(
        path: &Path,
        source: &str,
        channel: Option<SharedChannel>,
        indicators: Option<PathBuf>,
    ) -> Result<
        (
            Self,
            StrategyMarketCallbacks,
            StrategyIndicatorSubscriptions,
        ),
        String,
    > {
        Self::new_with_guard(path, source, channel, indicators, None).await
    }

    pub async fn new_with_guard(
        path: &Path,
        source: &str,
        channel: Option<SharedChannel>,
        indicators: Option<PathBuf>,
        guard_config: Option<RuntimeGuardConfig>,
    ) -> Result<
        (
            Self,
            StrategyMarketCallbacks,
            StrategyIndicatorSubscriptions,
        ),
        String,
    > {
        let source = transpile(path, source, true)?;
        let sdk = transpile(Path::new("strategy-sdk.ts"), SDK_SOURCE, false)?;
        let heap_limit_bytes = guard_config
            .as_ref()
            .map_or(HEAP_LIMIT_BYTES, |cfg| cfg.heap_limit_bytes);
        let raw_runtime = JsRuntime::try_new(RuntimeOptions {
            module_loader: Some(Rc::new(StrategyLoader { sdk, indicators })),
            extensions: vec![strategy_ops::init()],
            create_params: Some(v8::CreateParams::default().heap_limits(0, heap_limit_bytes)),
            ..Default::default()
        })
        .map_err(|error| error.to_string())?;
        let mut runtime = GuardedJsRuntime::new(raw_runtime, guard_config.as_ref())?;
        if let Some(channel) = channel {
            runtime.js().op_state().borrow_mut().put(channel);
        }
        {
            let state = runtime.js().op_state();
            let mut state = state.borrow_mut();
            state.put(NativeIndicators::default());
            state.put(LocalBookCache::default());
        }

        runtime.check_preconditions()?;
        let guard_token = runtime.enter_start();
        let init_result = async {
            if let Some(seed) = guard_config.as_ref().and_then(|g| g.historical_seed) {
                runtime
                    .js()
                    .execute_script(
                        "velo:historical-rng",
                        format!(
                            r#"(() => {{
                    let n = Number(BigInt.asUintN(32, {seed}n ^ ({seed}n >> 32n)));
                    Math.random = () => {{
                        n = (n + 0x6D2B79F5) | 0;
                        let t = Math.imul(n ^ (n >>> 15), n | 1);
                        t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
                        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
                    }};
                }})();"#
                        ),
                    )
                    .map_err(|e| e.to_string())?;
            }
            let bootstrap = runtime
                .js()
                .execute_script("velo:bootstrap", BOOTSTRAP)
                .map_err(|error| error.to_string())?;
            let bootstrap = as_function(runtime.js(), bootstrap)?;

            let specifier =
                ModuleSpecifier::parse(STRATEGY_MODULE).map_err(|error| error.to_string())?;
            let entry = runtime
                .js()
                .load_main_es_module_from_code(&specifier, source)
                .await
                .map_err(|error| error.to_string())?;
            let evaluation = runtime.js().mod_evaluate(entry);
            runtime
                .js()
                .with_event_loop_promise(evaluation, PollEventLoopOptions::default())
                .await
                .map_err(|error| error.to_string())?;
            let namespace = runtime
                .js()
                .get_module_namespace(entry)
                .map_err(|error| error.to_string())?;
            let args = {
                deno_core::scope!(scope, runtime.js());
                let namespace = v8::Local::new(scope, namespace);
                let trade_limit = v8::Integer::new_from_unsigned(scope, 128);
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(namespace)),
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(trade_limit)),
                ]
            };
            let prepared = runtime
                .js()
                .call_with_args(&bootstrap, &args)
                .await
                .map_err(|error| error.to_string())?;
            let (
                invoke,
                callbacks,
                subscriptions,
                native_declarations,
                execution_callbacks,
                param_schema,
                params,
            ) = {
                deno_core::scope!(scope, runtime.js());
                let prepared = v8::Local::new(scope, prepared);
                let prepared = v8::Local::<v8::Array>::try_from(prepared)
                    .map_err(|error| error.to_string())?;
                let invoke = prepared
                    .get_index(scope, 0)
                    .ok_or("Missing strategy dispatcher")?;
                let invoke = v8::Local::<v8::Function>::try_from(invoke)
                    .map_err(|error| error.to_string())?;
                let callbacks = prepared
                    .get_index(scope, 1)
                    .ok_or("Missing strategy market callbacks")?;
                let callbacks =
                    serde_v8::from_v8(scope, callbacks).map_err(|error| error.to_string())?;
                let subscriptions = prepared
                    .get_index(scope, 2)
                    .ok_or("Missing strategy indicator subscriptions")?;
                let subscriptions =
                    serde_v8::from_v8(scope, subscriptions).map_err(|error| error.to_string())?;
                let native = prepared
                    .get_index(scope, 3)
                    .ok_or("Missing native indicator declarations")?;
                let native = v8::Local::<v8::String>::try_from(native)
                    .map_err(|error| error.to_string())?
                    .to_rust_string_lossy(scope);
                let native_declarations =
                    serde_json::from_str(&native).map_err(|error| error.to_string())?;
                let execution_callbacks = prepared
                    .get_index(scope, 4)
                    .is_some_and(|value| value.is_true());
                let raw_params_json = prepared
                    .get_index(scope, 5)
                    .ok_or("Missing strategy param declarations")?;
                let raw_params_json = v8::Local::<v8::String>::try_from(raw_params_json)
                    .map_err(|error| error.to_string())?
                    .to_rust_string_lossy(scope);
                let raw_param_schema: BTreeMap<String, StrategyParamSpec> =
                    serde_json::from_str(&raw_params_json)
                        .map_err(|error| format!("Invalid strategy params schema: {error}"))?;
                let (param_schema, params) = validate_param_schema(raw_param_schema)?;

                (
                    v8::Global::new(scope, invoke),
                    callbacks,
                    subscriptions,
                    native_declarations,
                    execution_callbacks,
                    param_schema,
                    params,
                )
            };
            if !params.is_empty() {
                let init_args = {
                    deno_core::scope!(scope, runtime.js());
                    let hook = v8::String::new(scope, "__init_params")
                        .ok_or("Could not allocate param init hook name")?;
                    let params_v8 =
                        serde_v8::to_v8(scope, &params).map_err(|error| error.to_string())?;
                    let ver_v8 = v8::Integer::new_from_unsigned(scope, 1);
                    [
                        v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                        v8::Global::new(scope, params_v8),
                        v8::Global::new(scope, v8::Local::<v8::Value>::from(ver_v8)),
                    ]
                };
                runtime
                    .js()
                    .call_with_args(&invoke, &init_args)
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok::<_, String>((
                invoke,
                callbacks,
                subscriptions,
                native_declarations,
                execution_callbacks,
                param_schema,
                params,
            ))
        }
        .await;
        if let Some(fault) = runtime.leave(guard_token) {
            return Err(fault.message().to_owned());
        }
        let (
            invoke,
            callbacks,
            subscriptions,
            native_declarations,
            execution_callbacks,
            param_schema,
            params,
        ) = init_result?;
        let market_cache = {
            deno_core::scope!(scope, runtime.js());
            V8MarketCache::new(scope)?
        };
        runtime.exit();
        Ok((
            Self {
                invoke: Some(invoke),
                market_cache: Some(market_cache),
                runtime,
                native_declarations,
                param_schema,
                params,
                param_version: 1,
                started: false,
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

    /// Updates the zero-latency local L2 order book cache read by `ctx.book()`.
    pub fn update_book_snapshot(&mut self, snapshot: BookSnapshot) {
        self.runtime
            .js()
            .op_state()
            .borrow_mut()
            .borrow_mut::<LocalBookCache>()
            .by_instrument
            .insert(snapshot.instrument_id, snapshot);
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
        if self.started {
            return Err("duplicate Start".into());
        }
        velo_command::strategy_wire::validate_bar_bindings(
            &session,
            bar_type,
            &indicator_bars,
            &bars,
        )
        .map_err(|e| e.to_string())?;
        session.validate(&bars).map_err(|e| e.to_string())?;
        let resolved_params = if initial_params.is_empty() {
            self.params.clone()
        } else {
            validate_param_updates(&self.param_schema, &self.params, &initial_params)?
        };
        let mut indicators = NativeIndicators::default();
        for (name, mut declaration) in std::mem::take(&mut self.native_declarations) {
            let target = declaration
                .as_object_mut()
                .ok_or("invalid indicator")?
                .remove("instrument");
            let instrument_id = session.resolve(
                target
                    .as_ref()
                    .map(|v| v.as_str().ok_or("invalid indicator target"))
                    .transpose()?,
            )?;
            let input = declaration["input"].as_str().ok_or("missing input")?;
            session
                .index(instrument_id, |s| match input {
                    "bar" => s.bar,
                    "quote" => s.quote,
                    "book_deltas" => s.book_deltas,
                    "trade" => s.trade,
                    _ => false,
                })
                .map_err(|e| e.to_string())?;
            let indicator_bar = if input == "bar" {
                match declaration.get("timeframe").and_then(Value::as_str) {
                    Some(tf) => indicator_bars
                        .get(&format!("{instrument_id}/{tf}"))
                        .or_else(|| indicator_bars.get(tf))
                        .copied(),
                    None => bar_type,
                }
            } else {
                None
            };
            let id = indicators
                .registry
                .add(declaration, instrument_id, indicator_bar)
                .map_err(|error| format!("Indicator '{name}': {error}"))?;
            if name.is_empty() || indicators.aliases.insert(name, id).is_some() {
                return Err("invalid or duplicate indicator alias".into());
            }
        }
        self.params = resolved_params;
        self.param_version = 1;
        self.runtime.enter();
        let res = async {
            {
                let state = self.runtime.js().op_state();
                let mut state = state.borrow_mut();
                state.put(indicators);
                state.put(session.clone());
                state.put(bars);
            }
            self.runtime.check_preconditions()?;

            let args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook =
                    v8::String::new(scope, if defer_start { "__prepare" } else { "on_start" })
                        .ok_or("Could not allocate startup hook name")?;
                let event = v8::undefined(scope);
                let details = serde_v8::to_v8(
                    scope,
                    serde_json::json!({
                        "bar_type": bar_type,
                        "indicator_bars": indicator_bars,
                        "params": self.params,
                        "param_version": self.param_version,
                        "session": {
                            "session_id": session.session_id,
                            "instrument_table": session.instrument_table,
                            "tradable_indices": session.tradable_indices,
                            "roles": session.roles,
                            "subscriptions": session.subscriptions,
                        },
                    }),
                )
                .map_err(|error| error.to_string())?;
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(event)),
                    v8::Global::new(scope, details),
                ]
            };
            self.call_logs_with_budget(&args, true).await
        }
        .await;
        self.runtime.exit();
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

        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook = v8::String::new(scope, "__update_params")
                    .ok_or("Could not allocate update_params hook name")?;
                let params_v8 =
                    serde_v8::to_v8(scope, &next_params).map_err(|error| error.to_string())?;
                let version_v8 = v8::Number::new(scope, next_version as f64);
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                    v8::Global::new(scope, params_v8),
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(version_v8)),
                ]
            };
            let logs = match self.call_logs_with_budget(&args, false).await {
                Ok(logs) => logs,
                Err(err) => {
                    if !self.is_oom() && self.guard_fault().is_none() {
                        let rollback_args = {
                            deno_core::scope!(scope, self.runtime.js());
                            v8::String::new(scope, "__rollback_params").map(|hook| {
                                [v8::Global::new(scope, v8::Local::<v8::Value>::from(hook))]
                            })
                        };
                        if let Some(rollback_args) = rollback_args {
                            let _ = self.call_logs_with_budget(&rollback_args, false).await;
                        }
                    }
                    return Err(err);
                }
            };

            let commit_args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook = v8::String::new(scope, "__commit_params")
                    .ok_or("Could not allocate commit_params hook name")?;
                [v8::Global::new(scope, v8::Local::<v8::Value>::from(hook))]
            };
            let _ = self.call_logs_with_budget(&commit_args, false).await?;
            Ok::<Vec<String>, String>(logs)
        }
        .await;
        self.runtime.exit();

        let logs = res?;
        self.params = next_params;
        self.param_version = next_version;
        Ok((self.param_version, self.params.clone(), logs))
    }

    pub async fn invoke(
        &mut self,
        hook: &str,
        event: Option<MarketEvent<'_>>,
    ) -> Result<Vec<String>, String> {
        if let Some(market_event) = event {
            return self.invoke_market_fast(hook, market_event).await;
        }
        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook = v8::String::new(scope, hook).ok_or("Could not allocate hook name")?;
                let argument = v8::undefined(scope);
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(argument)),
                ]
            };
            self.call_logs_with_budget(&args, hook == "on_start").await
        }
        .await;
        self.runtime.exit();
        res
    }

    /// Invokes `on_timer(ctx, now_ms)` on the single-scope fast path.
    pub async fn invoke_timer(&mut self, now_ms: u64) -> Result<Vec<String>, String> {
        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let guard_token = self.runtime.enter_callback();
            let scope_res = (|| -> Result<Vec<String>, String> {
                let invoke_global = self
                    .invoke
                    .as_ref()
                    .ok_or_else(|| "Strategy dispatcher has been dropped".to_owned())?;
                let cache = self
                    .market_cache
                    .as_ref()
                    .ok_or_else(|| "V8MarketCache unavailable".to_owned())?;
                deno_core::scope!(scope, self.runtime.js());
                let hook_local: v8::Local<v8::Value> =
                    v8::Local::new(scope, &cache.hook_timer).into();
                let ts_val: v8::Local<v8::Value> = v8::Number::new(scope, now_ms as f64).into();
                let func = v8::Local::new(scope, invoke_global);
                let recv = v8::undefined(scope).into();
                v8::tc_scope!(let tc_scope, scope);
                match func.call(tc_scope, recv, &[hook_local, ts_val]) {
                    Some(val) => extract_logs_fast(tc_scope, val),
                    None => Err(tc_scope.exception().map_or_else(
                        || "Strategy execution terminated".to_owned(),
                        |exc| format_v8_exception(tc_scope, exc),
                    )),
                }
            })();
            let call_res = self.finish_fast_call(scope_res).await;
            if let Some(fault) = self.runtime.leave(guard_token) {
                return Err(fault.message().to_owned());
            }
            call_res
        }
        .await;
        self.runtime.exit();
        res
    }

    /// Invokes `on_mark_funding(ctx, ev)` with pure numeric fields on the single-scope fast path.
    pub async fn invoke_mark_funding(
        &mut self,
        ev: &MarkFundingEvent,
    ) -> Result<Vec<String>, String> {
        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let guard_token = self.runtime.enter_callback();
            let scope_res = (|| -> Result<Vec<String>, String> {
                let invoke_global = self
                    .invoke
                    .as_ref()
                    .ok_or_else(|| "Strategy dispatcher has been dropped".to_owned())?;
                let cache = self
                    .market_cache
                    .as_mut()
                    .ok_or_else(|| "V8MarketCache unavailable".to_owned())?;
                deno_core::scope!(scope, self.runtime.js());
                let hook_local: v8::Local<v8::Value> =
                    v8::Local::new(scope, &cache.hook_mark_funding).into();
                let arg_local = cache.build_mark_funding(scope, ev)?;
                let func = v8::Local::new(scope, invoke_global);
                let recv = v8::undefined(scope).into();
                v8::tc_scope!(let tc_scope, scope);
                match func.call(tc_scope, recv, &[hook_local, arg_local]) {
                    Some(val) => extract_logs_fast(tc_scope, val),
                    None => Err(tc_scope.exception().map_or_else(
                        || "Strategy execution terminated".to_owned(),
                        |exc| format_v8_exception(tc_scope, exc),
                    )),
                }
            })();
            let call_res = self.finish_fast_call(scope_res).await;
            if let Some(fault) = self.runtime.leave(guard_token) {
                return Err(fault.message().to_owned());
            }
            call_res
        }
        .await;
        self.runtime.exit();
        res
    }

    /// Processes an entire coalesced [`StepBatch`] in a single V8 isolate entry + guard window.
    pub async fn process_step_batch(
        &mut self,
        batch: &StepBatch,
        warming_up: bool,
    ) -> Result<Vec<String>, String> {
        for snap in &batch.book_snapshots {
            self.update_book_snapshot(snap.clone());
        }
        // Keep local book fallback current from quotes if no deeper L2 snapshot exists yet.
        if !batch.quotes.is_empty() {
            let state = self.runtime.js().op_state();
            let mut state = state.borrow_mut();
            let books = state.borrow_mut::<LocalBookCache>();
            for q in &batch.quotes {
                books
                    .by_instrument
                    .entry(q.instrument_id)
                    .or_insert_with(|| BookSnapshot {
                        instrument_id: q.instrument_id,
                        bids: vec![(q.bid_price.as_f64(), q.bid_size.as_f64())],
                        asks: vec![(q.ask_price.as_f64(), q.ask_size.as_f64())],
                        ts_ms: q.ts_event.as_u64() / 1_000_000,
                    });
            }
        }

        let mut all_logs = Vec::new();
        for ev in &batch.execution_events {
            all_logs.extend(self.invoke_execution(ev).await?);
        }
        for &(id, source) in &batch.gaps {
            all_logs.extend(self.invalidate(id, source).await?);
        }
        for mf in &batch.mark_funding {
            if !warming_up {
                all_logs.extend(self.invoke_mark_funding(mf).await?);
            }
        }
        for deltas in &batch.book_deltas {
            all_logs.extend(
                self.process_market(MarketEvent::BookDeltas(deltas), warming_up)
                    .await?,
            );
        }
        for trade in &batch.trades {
            all_logs.extend(
                self.process_market(MarketEvent::Trade(trade), warming_up)
                    .await?,
            );
        }
        for quote in &batch.quotes {
            all_logs.extend(
                self.process_market(MarketEvent::Quote(quote), warming_up)
                    .await?,
            );
        }
        for bar in &batch.bars {
            all_logs.extend(
                self.process_market(MarketEvent::Bar(bar), warming_up)
                    .await?,
            );
        }
        if let Some(now_ms) = batch.timer_now_ms
            && !warming_up
        {
            all_logs.extend(self.invoke_timer(now_ms).await?);
        }
        Ok(all_logs)
    }

    async fn finish_fast_call(
        &mut self,
        scope_res: Result<Vec<String>, String>,
    ) -> Result<Vec<String>, String> {
        match scope_res {
            Ok(logs) => {
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let event_loop_res = match self
                    .runtime
                    .js()
                    .poll_event_loop(&mut cx, PollEventLoopOptions::default())
                {
                    std::task::Poll::Ready(Ok(())) => Ok(()),
                    std::task::Poll::Ready(Err(err)) => Err(err.to_string()),
                    std::task::Poll::Pending => self
                        .runtime
                        .js()
                        .run_event_loop(PollEventLoopOptions::default())
                        .await
                        .map_err(|err| err.to_string()),
                };
                event_loop_res.map(|()| logs)
            }
            Err(err) => Err(err),
        }
    }

    async fn invoke_market_fast(
        &mut self,
        hook: &str,
        event: MarketEvent<'_>,
    ) -> Result<Vec<String>, String> {
        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            if self.invoke.is_none() {
                return Err("Strategy dispatcher has been dropped".to_owned());
            }
            if self.market_cache.is_none() {
                deno_core::scope!(scope, self.runtime.js());
                self.market_cache = Some(V8MarketCache::new(scope)?);
            }
            let guard_token = if hook == "on_start" {
                self.runtime.enter_start()
            } else {
                self.runtime.enter_callback()
            };

            let scope_res = (|| -> Result<Vec<String>, String> {
                let invoke_global = self.invoke.as_ref().expect("invoke presence checked above");
                let cache = self
                    .market_cache
                    .as_mut()
                    .expect("market_cache initialized");
                deno_core::scope!(scope, self.runtime.js());
                let hook_local: v8::Local<v8::Value> = match hook {
                    "on_quote" => v8::Local::new(scope, &cache.hook_quote).into(),
                    "on_trade" => v8::Local::new(scope, &cache.hook_trade).into(),
                    "on_book_deltas" => v8::Local::new(scope, &cache.hook_book_deltas).into(),
                    "on_bar" => v8::Local::new(scope, &cache.hook_bar).into(),
                    other => v8_str_bytes(scope, other.as_bytes())?.into(),
                };
                let arg_local = match event {
                    MarketEvent::Quote(tick) => cache.build_quote(scope, tick)?,
                    MarketEvent::Trade(tick) => cache.build_trade(scope, tick)?,
                    MarketEvent::BookDeltas(deltas) => cache.build_book_deltas(scope, deltas)?,
                    MarketEvent::Bar(bar) => cache.build_bar(scope, bar)?,
                };
                let func = v8::Local::new(scope, invoke_global);
                let recv = v8::undefined(scope).into();

                v8::tc_scope!(let tc_scope, scope);
                let ret = func.call(tc_scope, recv, &[hook_local, arg_local]);
                match ret {
                    Some(val) => extract_logs_fast(tc_scope, val),
                    None => {
                        if let Some(exc) = tc_scope.exception() {
                            Err(format_v8_exception(tc_scope, exc))
                        } else {
                            Err("Strategy execution terminated".to_owned())
                        }
                    }
                }
            })();

            let call_res = self.finish_fast_call(scope_res).await;
            if let Some(fault) = self.runtime.leave(guard_token) {
                return Err(fault.message().to_owned());
            }
            call_res
        }
        .await;
        self.runtime.exit();
        res
    }

    pub async fn invalidate(
        &mut self,
        id: InstrumentId,
        source: InputGap,
    ) -> Result<Vec<String>, String> {
        self.runtime
            .js()
            .op_state()
            .borrow_mut()
            .borrow_mut::<NativeIndicators>()
            .registry
            .invalidate(id, source);
        self.runtime.enter();
        let res = async {
            let args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook =
                    v8::String::new(scope, "__input_gap").ok_or("gap hook allocation failed")?;
                let info = serde_v8::to_v8(scope, serde_json::json!([id, source]))
                    .map_err(|e| e.to_string())?;
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                    v8::Global::new(scope, info),
                ]
            };
            self.call_logs_with_budget(&args, false).await
        }
        .await;
        self.runtime.exit();
        res
    }

    pub async fn invoke_market(&mut self, event: MarketEvent<'_>) -> Result<Vec<String>, String> {
        self.process_market(event, false).await
    }

    pub async fn process_market(
        &mut self,
        event: MarketEvent<'_>,
        warming_up: bool,
    ) -> Result<Vec<String>, String> {
        let (hook, input) = match event {
            MarketEvent::Quote(quote) => ("on_quote", Input::Quote(quote)),
            MarketEvent::Trade(trade) => ("on_trade", Input::Trade(trade)),
            MarketEvent::BookDeltas(deltas) => ("on_book_deltas", Input::BookDeltas(deltas)),
            MarketEvent::Bar(bar) => ("on_bar", Input::Bar(bar)),
        };
        {
            let state = self.runtime.js().op_state();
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
        let gap = self
            .runtime
            .js()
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
            .js()
            .op_state()
            .borrow()
            .borrow::<NativeIndicators>()
            .registry
            .waiting_for_snapshot(input)
        {
            return Ok(vec![]);
        }
        self.runtime
            .js()
            .op_state()
            .borrow_mut()
            .borrow_mut::<NativeIndicators>()
            .registry
            .update(input)?;
        if warming_up {
            return self.invoke(&format!("__warmup_{hook}"), Some(event)).await;
        }
        self.invoke(hook, Some(event)).await
    }

    pub async fn invoke_execution(
        &mut self,
        event: &StrategyExecutionEvent,
    ) -> Result<Vec<String>, String> {
        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let guard_token = self.runtime.enter_callback();
            let scope_res = (|| -> Result<Vec<String>, String> {
                let invoke_global = self
                    .invoke
                    .as_ref()
                    .ok_or_else(|| "Strategy dispatcher has been dropped".to_owned())?;
                let cache = self
                    .market_cache
                    .as_ref()
                    .ok_or_else(|| "V8MarketCache unavailable".to_owned())?;
                deno_core::scope!(scope, self.runtime.js());
                let hook_local: v8::Local<v8::Value> =
                    v8::Local::new(scope, &cache.hook_execution).into();
                let arg_local =
                    serde_v8::to_v8(scope, event).map_err(|error| error.to_string())?;
                let func = v8::Local::new(scope, invoke_global);
                let recv = v8::undefined(scope).into();
                v8::tc_scope!(let tc_scope, scope);
                match func.call(tc_scope, recv, &[hook_local, arg_local]) {
                    Some(val) => extract_logs_fast(tc_scope, val),
                    None => Err(tc_scope.exception().map_or_else(
                        || "Strategy execution terminated".to_owned(),
                        |exc| format_v8_exception(tc_scope, exc),
                    )),
                }
            })();
            let call_res = self.finish_fast_call(scope_res).await;
            if let Some(fault) = self.runtime.leave(guard_token) {
                return Err(fault.message().to_owned());
            }
            call_res
        }
        .await;
        self.runtime.exit();
        res
    }

    async fn call_value_with_budget(
        &mut self,
        args: &[v8::Global<v8::Value>],
        is_start: bool,
    ) -> Result<v8::Global<v8::Value>, String> {
        self.runtime.check_preconditions()?;
        let invoke = self
            .invoke
            .as_ref()
            .ok_or_else(|| "Strategy dispatcher has been dropped".to_owned())?;
        let guard_token = if is_start {
            self.runtime.enter_start()
        } else {
            self.runtime.enter_callback()
        };
        let result = self
            .runtime
            .js()
            .call_with_args(invoke, args)
            .await
            .map_err(|error| error.to_string());
        let event_loop_result = if result.is_ok() {
            self.runtime
                .js()
                .run_event_loop(PollEventLoopOptions::default())
                .await
                .map_err(|error| error.to_string())
        } else {
            Ok(())
        };
        if let Some(fault) = self.runtime.leave(guard_token) {
            return Err(fault.message().to_owned());
        }
        let result = result?;
        event_loop_result?;
        Ok(result)
    }

    async fn call_logs_with_budget(
        &mut self,
        args: &[v8::Global<v8::Value>],
        is_start: bool,
    ) -> Result<Vec<String>, String> {
        let result = self.call_value_with_budget(args, is_start).await?;
        deno_core::scope!(scope, self.runtime.js());
        let logs = v8::Local::new(scope, result);
        extract_logs_fast(scope, logs)
    }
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
            let text = v8::Local::<v8::String>::try_from(item)
                .map_err(|error| error.to_string())?
                .to_rust_string_lossy(scope);
            logs.push(text);
        }
        return Ok(logs);
    }
    serde_v8::from_v8(scope, value).map_err(|error| error.to_string())
}

fn format_v8_exception<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    exception: v8::Local<'s, v8::Value>,
) -> String {
    deno_core::error::JsError::from_v8_exception(scope, exception).to_string()
}

fn as_function(
    runtime: &mut JsRuntime,
    value: v8::Global<v8::Value>,
) -> Result<v8::Global<v8::Function>, String> {
    deno_core::scope!(scope, runtime);
    let value = v8::Local::new(scope, value);
    let function = v8::Local::<v8::Function>::try_from(value).map_err(|error| error.to_string())?;
    Ok(v8::Global::new(scope, function))
}

mod aliases;

fn transpile(path: &Path, source: &str, strategy: bool) -> Result<String, String> {
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, source, SourceType::ts()).parse();
    if let Some(error) = parsed.errors.first() {
        return Err(format!("TypeScript parse error: {error}"));
    }
    let mut program = parsed.program;
    let analysis = SemanticBuilder::new()
        .with_check_syntax_error(true)
        .build(&program);
    if let Some(error) = analysis.errors.first() {
        return Err(format!("TypeScript syntax error: {error}"));
    }
    if strategy {
        aliases::validate(&program, &analysis.semantic)?;
    }
    let result = Transformer::new(&allocator, path, &TransformOptions::default())
        .build_with_scoping(analysis.semantic.into_scoping(), &mut program);
    if let Some(error) = result.errors.first() {
        return Err(format!("TypeScript transform error: {error}"));
    }
    Ok(Codegen::new().build(&program).code)
}

pub fn read_source(path: &Path) -> Result<String, String> {
    let file =
        File::open(path).map_err(|error| format!("Could not open strategy source: {error}"))?;
    let mut source = String::new();
    file.take(MAX_SOURCE_BYTES as u64 + 1)
        .read_to_string(&mut source)
        .map_err(|error| format!("Could not read UTF-8 strategy source: {error}"))?;
    if source.len() > MAX_SOURCE_BYTES {
        return Err(format!("Strategy source exceeds {MAX_SOURCE_BYTES} bytes"));
    }
    Ok(source)
}

struct StrategyLoader {
    sdk: String,
    indicators: Option<PathBuf>,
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
            (ResolutionKind::Import, specifier)
                if let Some(name) = specifier.strip_prefix(INDICATOR_IMPORT)
                    && valid_name(name) =>
            {
                return ModuleSpecifier::parse(&format!("{INDICATOR_MODULE}{name}"))
                    .map_err(|error| JsErrorBox::generic(error.to_string()));
            }
            _ => {
                return Err(JsErrorBox::generic(format!(
                    "Strategy import is not allowed: {specifier}"
                )));
            }
        };
        ModuleSpecifier::parse(resolved).map_err(|error| JsErrorBox::generic(error.to_string()))
    }

    fn load(
        &self,
        specifier: &ModuleSpecifier,
        _referrer: Option<&ModuleLoadReferrer>,
        _options: ModuleLoadOptions,
    ) -> ModuleLoadResponse {
        let source = if specifier.as_str() == SDK_MODULE {
            Ok(self.sdk.clone())
        } else if let Some(name) = specifier.as_str().strip_prefix(INDICATOR_MODULE)
            && valid_name(name)
        {
            self.indicators
                .as_ref()
                .ok_or_else(|| format!("Indicator '{name}' is not registered"))
                .and_then(|directory| {
                    let path = directory.join(format!("{name}.ts"));
                    read_module(&path)
                        .map_err(|error| error.to_string())
                        .and_then(|source| transpile(&path, &source, false))
                })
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
    use velo_command::{
        strategy::{BookSnapshot, MarkFundingEvent, StrategyQuery, StrategyQueryResult, StrategyTrade},
        strategy_wire::{Session, StepBatch, WireTradeAction},
    };

    use super::*;
    use crate::channel::StrategyHostChannel;

    #[derive(Default)]
    struct TestChannel {
        trades: Vec<WireTradeAction>,
        queries: Vec<StrategyQuery>,
    }

    impl StrategyHostChannel for TestChannel {
        fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
            self.queries.push(query);
            Ok(StrategyQueryResult::Ok {
                data: serde_json::json!({ "ok": true }),
            })
        }

        fn push_trade(&mut self, action: WireTradeAction) -> io::Result<()> {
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
        let (mut rt, callbacks, _) = StrategyRuntime::new(
            Path::new("hft.ts"),
            source,
            Some(chan.clone()),
            None,
        )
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
        let (mut rt, _, _) =
            StrategyRuntime::new(Path::new("p.ts"), source, Some(chan), None)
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
}
