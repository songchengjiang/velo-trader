use std::{
    collections::BTreeMap,
    fmt::{self, Write as _},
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
use velo_command::strategy_wire::{InputGap, Session, build_bar_type_table};
use velo_command::{
    indicator_registry::{read_module, valid_name},
    strategy::{
        SIMULATED_PENDING_TRADES, StrategyCustomCommandSpec, StrategyExecutionEvent,
        StrategyIndicatorSubscriptions, StrategyMarketCallbacks, StrategyParamSpec, StrategyQuery,
        StrategyQueryResult, StrategyTrade, StrategyTradeResult, validate_command_args,
        validate_command_specs, validate_param_schema, validate_param_updates,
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

#[op2]
#[serde]
fn op_strategy_query(
    state: &OpState,
    #[string] query: String,
) -> Result<StrategyQueryResult, JsErrorBox> {
    // Parsing JSON retains safe JavaScript integers as integers, even when they
    // exceed the range serde_v8 treats as integers for tagged enum inputs.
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
fn op_strategy_trade(
    state: &OpState,
    #[string] trade: String,
    after: u32,
) -> Result<u32, JsErrorBox> {
    let trade = serde_json::from_str::<StrategyTrade>(&trade)
        .map_err(|error| JsErrorBox::type_error(format!("Invalid strategy trade: {error}")))?;

    let channel = state
        .try_borrow::<SharedChannel>()
        .ok_or_else(|| JsErrorBox::generic("Strategy trade connection is unavailable"))?;
    channel
        .borrow_mut()
        .submit(
            state
                .try_borrow::<Session>()
                .ok_or_else(|| JsErrorBox::type_error("Unbound session"))?,
            trade,
            (after != 0).then_some(after),
        )
        .map_err(|error| JsErrorBox::generic(error.to_string()))
}

#[derive(Default)]
struct NativeIndicators {
    registry: IndicatorRegistry,
    aliases: BTreeMap<String, u32>,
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
        op_strategy_trade,
        op_strategy_indicator_read
    ]
);

/// RAII wrapper ensuring `RuntimeGuard` (watchdog thread + V8 near-heap-limit callback)
/// is always torn down BEFORE `JsRuntime` is dropped — including on early init errors or unwinds.
///
/// Also manages V8 per-thread isolate enter/exit balance so multiple `StrategyRuntime` instances
/// (multi-strategy headless backtest) can safely coexist, interleave callbacks, and drop in any
/// order on the same `BacktestEngine` OS thread.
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
        // `JsRuntime::try_new` creates an `OwnedIsolate`, which calls `isolate.enter()` once.
        Ok(Self {
            runtime,
            guard,
            entered: true,
        })
    }

    fn enter(&mut self) {
        if !self.entered {
            // SAFETY: `GuardedJsRuntime` is `!Send` (single-threaded V8 isolate affinity) and
            // balances every `enter()` with a matching `exit()` when idle or during `OwnedIsolate::drop`.
            unsafe {
                self.runtime.v8_isolate().enter();
            }
            self.entered = true;
        }
    }

    fn exit(&mut self) {
        if self.entered {
            // SAFETY: Balances the prior `enter()` for this isolate on the current thread.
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
        // Re-enter this isolate if currently exited so V8 near-heap-limit unregistration and
        // `OwnedIsolate::drop`'s `exit()` assertion succeed regardless of drop order.
        self.enter();
        if let Some(guard) = self.guard.take() {
            guard.teardown(self.runtime.v8_isolate());
        }
        // Leave `entered == true`; `OwnedIsolate::drop` performs the final `isolate.exit()`.
    }
}

/// Stack-allocated UTF-8 formatter for prices, quantities, and 64-bit integers on the V8 hot path.
struct StackFmt {
    buf: [u8; 96],
    len: usize,
}

impl StackFmt {
    #[inline]
    fn new() -> Self {
        Self {
            buf: [0u8; 96],
            len: 0,
        }
    }

    #[inline]
    fn as_bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl fmt::Write for StackFmt {
    #[inline]
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let bytes = s.as_bytes();
        let end = self.len + bytes.len();
        if end > self.buf.len() {
            return Err(fmt::Error);
        }
        self.buf[self.len..end].copy_from_slice(bytes);
        self.len = end;
        Ok(())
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
fn v8_display<'s, T: fmt::Display>(
    scope: &mut v8::PinScope<'s, '_>,
    value: T,
) -> Result<v8::Local<'s, v8::String>, String> {
    let mut stack = StackFmt::new();
    if write!(&mut stack, "{value}").is_ok() {
        v8_str_bytes(scope, stack.as_bytes())
    } else {
        let owned = value.to_string();
        v8_str_bytes(scope, owned.as_bytes())
    }
}

#[inline]
fn v8_u64_str<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: u64,
) -> Result<v8::Local<'s, v8::String>, String> {
    let mut buf = [0u8; 20];
    let mut n = value;
    let mut pos = buf.len();
    if n == 0 {
        pos -= 1;
        buf[pos] = b'0';
    } else {
        while n > 0 {
            pos -= 1;
            buf[pos] = b'0' + (n % 10) as u8;
            n /= 10;
        }
    }
    v8_str_bytes(scope, &buf[pos..])
}

#[inline]
fn freeze_obj<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    obj: v8::Local<'s, v8::Object>,
) -> Result<(), String> {
    if obj
        .set_integrity_level(scope, v8::IntegrityLevel::Frozen)
        .unwrap_or(false)
    {
        Ok(())
    } else {
        Err("Could not freeze V8 market object".to_owned())
    }
}

#[inline]
fn build_frozen_null_record<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    names: &[v8::Local<'s, v8::Name>],
    values: &[v8::Local<'s, v8::Value>],
) -> Result<v8::Local<'s, v8::Object>, String> {
    let null_proto: v8::Local<'s, v8::Value> = v8::null(scope).into();
    let obj = v8::Object::with_prototype_and_properties(scope, null_proto, names, values);
    freeze_obj(scope, obj)?;
    Ok(obj)
}

/// Pre-interned V8 property keys, enum literals, and bound-instrument string cache.
/// Eliminates per-frame `serde_v8` reflection and repeated key/string allocations on hot market callbacks.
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

    cached_instrument: Option<(InstrumentId, v8::Global<v8::String>)>,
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

            cached_instrument: None,
        })
    }

    #[inline]
    fn instrument_str<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        id: InstrumentId,
    ) -> Result<v8::Local<'s, v8::String>, String> {
        if let Some((cached_id, ref global)) = self.cached_instrument
            && cached_id == id
        {
            return Ok(v8::Local::new(scope, global));
        }
        let local = v8_str_bytes(scope, id.to_string().as_bytes())?;
        self.cached_instrument = Some((id, v8::Global::new(scope, local)));
        Ok(local)
    }

    fn build_quote<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        tick: &QuoteTick,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = self.instrument_str(scope, tick.instrument_id)?;
        let bid_px = v8_display(scope, tick.bid_price)?;
        let ask_px = v8_display(scope, tick.ask_price)?;
        let bid_sz = v8_display(scope, tick.bid_size)?;
        let ask_sz = v8_display(scope, tick.ask_size)?;
        let ts_ev = v8_u64_str(scope, tick.ts_event.as_u64())?;
        let ts_in = if tick.ts_init == tick.ts_event {
            ts_ev
        } else {
            v8_u64_str(scope, tick.ts_init.as_u64())?
        };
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
            bid_px.into(),
            ask_px.into(),
            bid_sz.into(),
            ask_sz.into(),
            ts_ev.into(),
            ts_in.into(),
        ];
        let obj = build_frozen_null_record(scope, &names, &values)?;
        Ok(obj.into())
    }

    fn build_trade<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        tick: &TradeTick,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let inst = self.instrument_str(scope, tick.instrument_id)?;
        let px = v8_display(scope, tick.price)?;
        let sz = v8_display(scope, tick.size)?;
        let side = match tick.aggressor_side {
            AggressorSide::Buy => v8::Local::new(scope, &self.v_side_buy),
            AggressorSide::Sell => v8::Local::new(scope, &self.v_side_sell),
            AggressorSide::NoAggressor => v8::Local::new(scope, &self.v_aggressor_none),
        };
        let trade_id = v8_str_bytes(scope, tick.trade_id.as_str().as_bytes())?;
        let ts_ev = v8_u64_str(scope, tick.ts_event.as_u64())?;
        let ts_in = if tick.ts_init == tick.ts_event {
            ts_ev
        } else {
            v8_u64_str(scope, tick.ts_init.as_u64())?
        };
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
            px.into(),
            sz.into(),
            side.into(),
            trade_id.into(),
            ts_ev.into(),
            ts_in.into(),
        ];
        let obj = build_frozen_null_record(scope, &names, &values)?;
        Ok(obj.into())
    }

    fn build_book_deltas<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        batch: &OrderBookDeltas,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let _delta_len = i32::try_from(batch.deltas.len())
            .map_err(|_| "OrderBookDeltas length exceeds V8 array limit".to_owned())?;
        let batch_inst = self.instrument_str(scope, batch.instrument_id)?;
        let batch_ts_ev = v8_u64_str(scope, batch.ts_event.as_u64())?;
        let batch_ts_in = if batch.ts_init == batch.ts_event {
            batch_ts_ev
        } else {
            v8_u64_str(scope, batch.ts_init.as_u64())?
        };
        let batch_seq = v8_u64_str(scope, batch.sequence)?;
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
            let px = v8_display(scope, delta.order.price)?;
            let sz = v8_display(scope, delta.order.size)?;
            let oid = v8_u64_str(scope, delta.order.order_id)?;
            let order_values: [v8::Local<'s, v8::Value>; 4] =
                [side.into(), px.into(), sz.into(), oid.into()];
            let o_obj = build_frozen_null_record(scope, &order_names, &order_values)?;

            let d_inst = if delta.instrument_id == batch.instrument_id {
                batch_inst
            } else {
                v8_str_bytes(scope, delta.instrument_id.to_string().as_bytes())?
            };
            let action = match delta.action {
                BookAction::Add => v8::Local::new(scope, &self.v_action_add),
                BookAction::Update => v8::Local::new(scope, &self.v_action_update),
                BookAction::Delete => v8::Local::new(scope, &self.v_action_delete),
                BookAction::Clear => v8::Local::new(scope, &self.v_action_clear),
            };
            let d_flags = v8::Integer::new_from_unsigned(scope, u32::from(delta.flags));
            let d_seq = if delta.sequence == batch.sequence {
                batch_seq
            } else {
                v8_u64_str(scope, delta.sequence)?
            };
            let d_ts_ev = if delta.ts_event == batch.ts_event {
                batch_ts_ev
            } else {
                v8_u64_str(scope, delta.ts_event.as_u64())?
            };
            let d_ts_in = if delta.ts_init == batch.ts_init {
                batch_ts_in
            } else if delta.ts_init == delta.ts_event {
                d_ts_ev
            } else {
                v8_u64_str(scope, delta.ts_init.as_u64())?
            };

            let delta_values: [v8::Local<'s, v8::Value>; 8] = [
                delta_ty.into(),
                d_inst.into(),
                action.into(),
                o_obj.into(),
                d_flags.into(),
                d_seq.into(),
                d_ts_ev.into(),
                d_ts_in.into(),
            ];
            let d_obj = build_frozen_null_record(scope, &delta_names, &delta_values)?;
            elements.push(d_obj.into());
        }

        // Packed own-element array creation: completely immune to `Array.prototype` numeric accessors.
        let arr = v8::Array::new_with_elements(scope, &elements);
        freeze_obj(scope, arr.into())?;

        let b_flags = v8::Integer::new_from_unsigned(scope, u32::from(batch.flags));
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
            b_flags.into(),
            batch_seq.into(),
            batch_ts_ev.into(),
            batch_ts_in.into(),
        ];
        let obj = build_frozen_null_record(scope, &batch_names, &batch_values)?;
        Ok(obj.into())
    }

    fn build_bar<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        bar: &Bar,
    ) -> Result<v8::Local<'s, v8::Value>, String> {
        let bar_type = v8_display(scope, bar.bar_type)?;
        let open = v8_display(scope, bar.open)?;
        let high = v8_display(scope, bar.high)?;
        let low = v8_display(scope, bar.low)?;
        let close = v8_display(scope, bar.close)?;
        let volume = v8_display(scope, bar.volume)?;
        let ts_ev = v8_u64_str(scope, bar.ts_event.as_u64())?;
        let ts_in = if bar.ts_init == bar.ts_event {
            ts_ev
        } else {
            v8_u64_str(scope, bar.ts_init.as_u64())?
        };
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
            open.into(),
            high.into(),
            low.into(),
            close.into(),
            volume.into(),
            ts_ev.into(),
            ts_in.into(),
        ];
        let obj = build_frozen_null_record(scope, &names, &values)?;
        Ok(obj.into())
    }
}

pub struct StrategyRuntime {
    // Field order matters: `invoke` & `market_cache` (v8::Global) MUST drop before `runtime` (GuardedJsRuntime).
    invoke: Option<v8::Global<v8::Function>>,
    market_cache: Option<V8MarketCache>,
    runtime: GuardedJsRuntime,
    native_declarations: BTreeMap<String, Value>,
    param_schema: BTreeMap<String, StrategyParamSpec>,
    params: BTreeMap<String, Value>,
    param_version: u64,
    commands: Vec<StrategyCustomCommandSpec>,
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
        let source = transpile(path, source)?;
        let sdk = transpile(Path::new("strategy-sdk.ts"), SDK_SOURCE)?;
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
        let pending_trade_limit = channel.as_ref().map_or(SIMULATED_PENDING_TRADES, |ch| {
            ch.borrow().pending_trade_limit()
        });
        let pending_trade_limit = u32::try_from(pending_trade_limit)
            .map_err(|_| format!("Pending trade limit exceeds u32::MAX: {pending_trade_limit}"))?;
        if let Some(channel) = channel {
            runtime.js().op_state().borrow_mut().put(channel);
        }
        runtime
            .js()
            .op_state()
            .borrow_mut()
            .put(NativeIndicators::default());

        runtime.check_preconditions()?;
        let guard_token = runtime.enter_start();
        let init_result = async {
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
                let trade_limit = v8::Integer::new_from_unsigned(scope, pending_trade_limit);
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
                commands,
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

                let raw_commands_json = prepared
                    .get_index(scope, 6)
                    .ok_or("Missing strategy command declarations")?;
                let raw_commands_json = v8::Local::<v8::String>::try_from(raw_commands_json)
                    .map_err(|error| error.to_string())?
                    .to_rust_string_lossy(scope);
                let raw_commands: Vec<StrategyCustomCommandSpec> =
                    serde_json::from_str(&raw_commands_json)
                        .map_err(|error| format!("Invalid strategy commands schema: {error}"))?;
                let commands = validate_command_specs(raw_commands)?;

                (
                    v8::Global::new(scope, invoke),
                    callbacks,
                    subscriptions,
                    native_declarations,
                    execution_callbacks,
                    param_schema,
                    params,
                    commands,
                )
            };
            // Sync canonical default parameters into the JS context at version 1.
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
                commands,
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
            commands,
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
                commands,
                started: false,
                execution_callbacks,
            },
            callbacks,
            subscriptions,
        ))
    }

    /// Returns the execution guard fault if OOM, callback timeout, or external cancellation fired.
    #[must_use]
    pub fn guard_fault(&self) -> Option<GuardFault> {
        self.runtime.guard_fault()
    }

    /// Returns `true` if V8 triggered the near-heap-limit soft OOM interrupt.
    /// When `true`, callers MUST skip `on_stop` and never invoke JS again on this isolate.
    #[must_use]
    pub fn is_oom(&self) -> bool {
        self.guard_fault() == Some(GuardFault::OutOfMemory)
    }

    /// Returns the validated parameter schema declared by this strategy.
    #[must_use]
    pub fn param_schema(&self) -> &BTreeMap<String, StrategyParamSpec> {
        &self.param_schema
    }

    /// Returns the current live parameter values for this strategy.
    #[must_use]
    pub fn params(&self) -> &BTreeMap<String, Value> {
        &self.params
    }

    /// Returns the current monotonic parameter version (starts at `1`).
    #[must_use]
    pub fn param_version(&self) -> u64 {
        self.param_version
    }

    /// Returns the validated custom CLI commands registered by this strategy.
    #[must_use]
    pub fn commands(&self) -> &[StrategyCustomCommandSpec] {
        &self.commands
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
                let hook = v8::String::new(scope, "on_start")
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

    /// Atomically validates and applies a batch of hot parameter updates.
    /// If validation or `on_param_change` fails (throws, returns a Promise, rejects, times out,
    /// or triggers OOM), live `params` and `param_version` remain unchanged.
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

            // Commit the validated parameters in JS only AFTER callback + event-loop checks pass.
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

    /// Synchronously invokes a registered custom strategy command under the execution guard.
    /// Trade execution is permitted only after `start` completes AND `allow_trades == true`.
    pub async fn invoke_command(
        &mut self,
        command: &str,
        raw_args: BTreeMap<String, Value>,
        allow_trades: bool,
    ) -> Result<(Value, Vec<String>), String> {
        let spec = self
            .commands
            .iter()
            .find(|c| c.name == command)
            .ok_or_else(|| format!("Unknown strategy command '{command}'"))?;
        let validated_args = validate_command_args(spec, &raw_args)?;
        let effective_allow_trades = self.started && allow_trades;

        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook = v8::String::new(scope, "__invoke_command")
                    .ok_or("Could not allocate invoke_command hook name")?;
                let cmd_v8 =
                    v8::String::new(scope, command).ok_or("Could not allocate command name")?;
                let details_v8 = serde_v8::to_v8(
                    scope,
                    serde_json::json!({
                        "args": validated_args,
                        "allow_trades": effective_allow_trades,
                    }),
                )
                .map_err(|error| error.to_string())?;
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(cmd_v8)),
                    v8::Global::new(scope, details_v8),
                ]
            };
            let raw = self.call_value_with_budget(&args, false).await?;
            deno_core::scope!(scope, self.runtime.js());
            let local = v8::Local::new(scope, raw);
            let tuple =
                v8::Local::<v8::Array>::try_from(local).map_err(|error| error.to_string())?;
            let data_str = tuple
                .get_index(scope, 0)
                .ok_or("Missing strategy command return payload")?;
            let data_str = v8::Local::<v8::String>::try_from(data_str)
                .map_err(|error| error.to_string())?
                .to_rust_string_lossy(scope);
            let data: Value = serde_json::from_str(&data_str)
                .map_err(|error| format!("Invalid strategy command JSON return value: {error}"))?;
            let logs_v8 = tuple
                .get_index(scope, 1)
                .ok_or("Missing strategy command logs")?;
            let logs = extract_logs_fast(scope, logs_v8)?;
            Ok::<(Value, Vec<String>), String>((data, logs))
        }
        .await;
        self.runtime.exit();
        res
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

    /// Single-scope hot path for market callbacks (`on_quote`, `on_trade`, `on_book_deltas`,
    /// `on_bar`): builds pre-frozen V8 objects directly without `serde_v8` reflection, calls
    /// `invoke` directly without allocating temporary `v8::Global`s, fast-returns empty log
    /// arrays with zero allocation, checks `poll_event_loop` for unhandled Promise rejections
    /// inside the guard window, and unconditionally disarms the execution guard on every exit path.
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

            let call_res = match scope_res {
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
            };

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
        self.invoke(hook, Some(event)).await
    }

    pub async fn invoke_execution(
        &mut self,
        event: &StrategyExecutionEvent,
    ) -> Result<Vec<String>, String> {
        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook =
                    v8::String::new(scope, "execution").ok_or("Could not allocate hook name")?;
                let event = if matches!(event, StrategyExecutionEvent::SmartOrderUpdated(_)) {
                    let mut value =
                        serde_json::to_value(event).map_err(|error| error.to_string())?;
                    normalize_unsafe_integers(&mut value);
                    serde_v8::to_v8(scope, &value).map_err(|error| error.to_string())?
                } else {
                    serde_v8::to_v8(scope, event).map_err(|error| error.to_string())?
                };
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                    v8::Global::new(scope, event),
                ]
            };
            self.call_logs_with_budget(&args, false).await
        }
        .await;
        self.runtime.exit();
        res
    }

    fn active_session_id(&mut self) -> Option<u64> {
        self.runtime
            .js()
            .op_state()
            .borrow()
            .try_borrow::<Session>()
            .map(|s| s.session_id)
    }

    pub async fn complete_trade(
        &mut self,
        session_id: u64,
        id: u32,
        result: &StrategyTradeResult,
    ) -> Result<Vec<String>, String> {
        if self.active_session_id() != Some(session_id) {
            return Err("Trade result outside the active session".into());
        }
        self.runtime.enter();
        let res = async {
            self.runtime.check_preconditions()?;
            let args = {
                deno_core::scope!(scope, self.runtime.js());
                let hook = v8::undefined(scope);
                let id = v8::Integer::new_from_unsigned(scope, id);
                let result = serde_v8::to_v8(scope, result).map_err(|error| error.to_string())?;
                [
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                    v8::Global::new(scope, v8::Local::<v8::Value>::from(id)),
                    v8::Global::new(scope, result),
                ]
            };
            self.call_logs_with_budget(&args, false).await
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

fn transpile(path: &Path, source: &str) -> Result<String, String> {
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

    // Duplicate keys disappear when V8 constructs the object. Inspect literal
    // declarations while the TypeScript tree still contains every occurrence.
    use oxc::ast::{
        AstKind,
        ast::{Expression, ObjectPropertyKind, VariableDeclarationKind},
    };
    for node in analysis.semantic.nodes().iter() {
        let AstKind::ObjectProperty(prop) = node.kind() else {
            continue;
        };
        if prop.key.static_name().as_deref() != Some("indicators") {
            continue;
        }
        // Shorthand and explicit properties both expose the identifier as
        // their value. Follow lexical bindings, never unrelated same-name
        // literals. Stop on cycles, mutable bindings and dynamic expressions.
        let mut value = prop.value.get_inner_expression();
        let mut visited = std::collections::HashSet::new();
        while let Expression::Identifier(reference) = value {
            let Some(symbol) = reference
                .reference_id
                .get()
                .and_then(|id| analysis.semantic.scoping().get_reference(id).symbol_id())
            else {
                break;
            };
            if !visited.insert(symbol) {
                break;
            }
            let AstKind::VariableDeclarator(declaration) =
                analysis.semantic.symbol_declaration(symbol).kind()
            else {
                break;
            };
            if declaration.kind != VariableDeclarationKind::Const
                || declaration.id.get_binding_identifier().is_none()
            {
                break;
            }
            let Some(init) = &declaration.init else { break };
            value = init.get_inner_expression();
        }
        if let Expression::ObjectExpression(obj) = value {
            let mut seen = std::collections::BTreeSet::new();
            for property in &obj.properties {
                if let ObjectPropertyKind::ObjectProperty(p) = property
                    && let Some(key) = p.key.static_name()
                    && (key.is_empty() || !seen.insert(key.clone()))
                {
                    return Err(format!("Duplicate or empty indicator alias '{key}'"));
                }
            }
        }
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
                        .and_then(|source| transpile(&path, &source))
                        .map_err(|error| format!("Indicator '{name}': {error}"))
                })
        } else {
            Err("Unknown strategy module".to_owned())
        };
        let result = source
            .map(|source| {
                ModuleSource::new(
                    ModuleType::JavaScript,
                    ModuleSourceCode::String(source.into()),
                    specifier,
                    None,
                )
            })
            .map_err(JsErrorBox::generic);
        ModuleLoadResponse::Sync(result)
    }
}

/// Stringifies JavaScript-unsafe integers (`|v| > 2^53 - 1`) recursively before `serde_v8::to_v8`,
/// matching `normalize_strategy_data` so `on_smart_order_event` (`event.parent`) produces identical
/// JS types to `ctx.query.algos()` and `ctx.trade.*` and never exposes `BigInt` values.
fn normalize_unsafe_integers(value: &mut Value) {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    match value {
        Value::Array(items) => {
            for item in items {
                normalize_unsafe_integers(item);
            }
        }
        Value::Object(fields) => {
            for val in fields.values_mut() {
                normalize_unsafe_integers(val);
            }
        }
        Value::Number(number)
            if number.as_u64().is_some_and(|v| v > MAX_SAFE_INTEGER)
                || number
                    .as_i64()
                    .is_some_and(|v| v.unsigned_abs() > MAX_SAFE_INTEGER) =>
        {
            *value = Value::String(number.to_string());
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::{BookOrder, OrderBookDelta},
        enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
        identifiers::{InstrumentId, TradeId},
        types::{Price, Quantity},
    };
    use serde_json::json;

    use velo_command::{
        ipc::{read_frame_sync, write_frame_sync},
        protocol::CommandError,
        strategy::StrategyHostRequest,
    };

    use super::*;

    #[tokio::test]
    async fn advertises_only_registered_market_callbacks_from_the_validated_hooks() {
        let source = r#"
            let quoteReads = 0;
            let tradeReads = 0;
            export default {
                get on_quote() {
                    if (++quoteReads !== 1) throw new Error("Quote hook read twice");
                    return () => {};
                },
                get on_trade() {
                    if (++tradeReads !== 1) throw new Error("Trade hook read twice");
                    return undefined;
                },
                on_bar() {},
                on_start(ctx) { ctx.log(`${quoteReads}/${tradeReads}`); },
            };
        "#;
        let (mut runtime, callbacks, _) =
            StrategyRuntime::new(Path::new("hooks.ts"), source, None, None)
                .await
                .unwrap();
        assert_eq!(
            callbacks,
            StrategyMarketCallbacks {
                quote: true,
                bar: true,
                ..StrategyMarketCallbacks::default()
            }
        );
        assert_eq!(
            runtime
                .start(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    None,
                    BTreeMap::new()
                )
                .await
                .unwrap(),
            ["1/1"]
        );
    }

    #[tokio::test]
    async fn indicators_update_before_callbacks_without_invoking_secondary_bar_hooks() {
        let source = r#"
            import { VeloIndicator, Indicators, VeloStrategy } from '@velo/strategy-sdk';
            const custom = VeloIndicator({
                inputs: { primary: { type: 'bar' }, slow: { type: 'bar' } },
                create() {
                    return { update(input, bar) { return input === 'slow' ? bar.close : undefined; } };
                },
            });
            export default VeloStrategy({
                indicators: {
                    native: Indicators.ema({ period: 1, timeframe: '5m' }),
                    custom: custom({ timeframes: { slow: '5m' } }),
                },
                on_start(ctx) {
                    ctx.log(String(ctx.indicators.native.read() === undefined && ctx.indicators.custom.read() === undefined));
                },
                on_bar(ctx, bar) {
                    ctx.log(JSON.stringify([bar.bar_type, ctx.indicators.native.read().value,
                        ctx.indicators.custom.read()]));
                },
            });
        "#;
        let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let primary: BarType = "BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL".into();
        let secondary: BarType = "BTC-USD-PERP.HYPERLIQUID-5-MINUTE-LAST-EXTERNAL".into();
        let (mut runtime, callbacks, subscriptions) =
            StrategyRuntime::new(Path::new("indicators.ts"), source, None, None)
                .await
                .unwrap();
        assert!(callbacks.bar);
        assert!(subscriptions.inputs.bar);
        assert_eq!(subscriptions.timeframes, ["5m"]);
        assert_eq!(
            runtime
                .start(
                    instrument,
                    Some(primary),
                    BTreeMap::from([("5m".to_owned(), secondary)])
                )
                .await
                .unwrap(),
            ["true"]
        );

        let bar = |bar_type, price| {
            let price = Price::from(price);
            Bar::new(
                bar_type,
                price,
                price,
                price,
                price,
                Quantity::from("1"),
                1.into(),
                2.into(),
            )
        };
        assert!(
            runtime
                .invoke_market(MarketEvent::Bar(&bar(secondary, "42.0")))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            runtime
                .invoke_market(MarketEvent::Bar(&bar(primary, "70.0")))
                .await
                .unwrap(),
            [r#"["BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL",42,"42.0"]"#],
        );
    }

    #[tokio::test]
    async fn registered_indicator_modules_are_scoped_and_instantiate_per_runtime() {
        let snapshot = tempfile::tempdir().unwrap();
        std::fs::write(
            snapshot.path().join("counter.ts"),
            r#"
            import { VeloIndicator } from '@velo/strategy-sdk';
            export default VeloIndicator({
                input: 'quote',
                create() {
                    let count = 0;
                    return { update() { return ++count; } };
                },
            });
        "#,
        )
        .unwrap();
        let source = r#"
            import counter from '@velo/indicators/counter';
            export default {
                indicators: { left: counter(), right: counter() },
                on_quote(ctx) {
                    ctx.log(JSON.stringify([ctx.indicators.left.read(), ctx.indicators.right.read()]));
                },
            };
        "#;
        let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let quote = QuoteTick::new(
            instrument,
            Price::from("42"),
            Price::from("43"),
            Quantity::from("1"),
            Quantity::from("1"),
            1.into(),
            2.into(),
        );
        for _ in 0..2 {
            let (mut runtime, _, subscriptions) = StrategyRuntime::new(
                Path::new("counter-probe.ts"),
                source,
                None,
                Some(snapshot.path().to_owned()),
            )
            .await
            .unwrap();
            assert!(subscriptions.inputs.quote);
            assert!(
                runtime
                    .start(instrument, None, BTreeMap::new())
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                runtime
                    .invoke_market(MarketEvent::Quote(&quote))
                    .await
                    .unwrap(),
                ["[1,1]"]
            );
            assert_eq!(
                runtime
                    .invoke_market(MarketEvent::Quote(&quote))
                    .await
                    .unwrap(),
                ["[2,2]"]
            );
        }
        let invalid = "import '@velo/indicators/../counter'; export default {};";
        let Err(message) = StrategyRuntime::new(
            Path::new("escape.ts"),
            invalid,
            None,
            Some(snapshot.path().to_owned()),
        )
        .await
        else {
            panic!("Expected escaped import rejection")
        };
        assert!(
            message.contains("Strategy import is not allowed"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn native_quote_keeps_exact_timestamps_in_typescript() {
        let source = r#"
            export default {
                on_quote(ctx, quote) {
                    ctx.log(JSON.stringify([quote.type, quote.ts_event, quote.ts_init]));
                },
            };
        "#;
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("44000.10"),
            Price::from("44000.20"),
            Quantity::from("0.00300"),
            Quantity::from("0.00400"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let (mut runtime, _, _) = StrategyRuntime::new(Path::new("quote.ts"), source, None, None)
            .await
            .unwrap();
        let logs = runtime
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .unwrap();
        assert_eq!(
            logs,
            [r#"["QuoteTick","1765000000000000001","1765000000000000002"]"#]
        );
    }

    #[tokio::test]
    async fn trade_callback_preserves_the_native_tick() {
        let source = r#"
            export default {
                on_quote() { throw new Error("Expected trade callback"); },
                on_trade(ctx, tick) {
                    ctx.log(JSON.stringify([
                        tick.type, tick.instrument_id, tick.price, tick.size,
                        tick.aggressor_side, tick.trade_id, tick.ts_event, tick.ts_init,
                    ]));
                    ctx.trade.market({ side: "BUY", amount: "0.01" })
                        .catch((error) => ctx.log(error.message));
                },
            };
        "#;
        let tick = TradeTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("44000.20"),
            Quantity::from("0.00400"),
            AggressorSide::Sell,
            TradeId::new("9007199254740993"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let (mut runtime, _, _) = StrategyRuntime::new(Path::new("trade.ts"), source, None, None)
            .await
            .unwrap();
        runtime
            .start(tick.instrument_id, None, BTreeMap::new())
            .await
            .unwrap();
        let logs = runtime
            .invoke_market(MarketEvent::Trade(&tick))
            .await
            .unwrap();
        assert_eq!(
            logs,
            [
                concat!(
                    r#"["TradeTick","BTC-USD-PERP.HYPERLIQUID","44000.20","0.00400","SELL","#,
                    r#""9007199254740993","1765000000000000001","1765000000000000002"]"#,
                ),
                "Strategy trade connection is unavailable",
            ]
        );
    }

    #[tokio::test]
    async fn book_callback_preserves_native_fields_and_freezes_every_delta() {
        let source = r#"
            import { VeloStrategy } from '@velo/strategy-sdk';
            export default VeloStrategy({
                on_book_deltas(ctx, batch) {
                    const [clear, add] = batch.deltas;
                    ctx.log(JSON.stringify([
                        batch.instrument_id, batch.flags, batch.sequence, batch.ts_event, batch.ts_init,
                    ]));
                    ctx.log(JSON.stringify([
                        clear.type, clear.action, clear.order.side, clear.order.order_id, clear.flags,
                        clear.sequence, clear.ts_event, clear.ts_init,
                    ]));
                    ctx.log(JSON.stringify([
                        add.type, add.instrument_id, add.action, add.order.side, add.order.price,
                        add.order.size, add.order.order_id, add.sequence, add.ts_event, add.ts_init,
                    ]));
                    ctx.log(String([
                        batch, batch.deltas, clear, clear.order, add, add.order,
                    ].every(Object.isFrozen)));
                    try {
                        ctx.query.status();
                    } catch (error) {
                        ctx.log(error.message);
                    }
                },
            });
        "#;
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let deltas = OrderBookDeltas::new(
            instrument_id,
            vec![
                OrderBookDelta::clear(
                    instrument_id,
                    2,
                    1_765_000_000_000_000_001_u64.into(),
                    1_765_000_000_000_000_002_u64.into(),
                ),
                OrderBookDelta::new(
                    instrument_id,
                    BookAction::Add,
                    BookOrder::new(
                        OrderSide::Buy,
                        Price::from("44000.200000001"),
                        Quantity::from("0.00400"),
                        u64::MAX,
                    ),
                    RecordFlag::F_LAST as u8,
                    9_007_199_254_740_993,
                    1_765_000_000_000_000_003_u64.into(),
                    1_765_000_000_000_000_004_u64.into(),
                ),
            ],
        );
        let request = StrategyHostRequest::BookDeltas {
            deltas: Box::new(deltas),
        };
        let mut wire = Vec::new();
        write_frame_sync(&mut wire, &request).unwrap();
        let Some(StrategyHostRequest::BookDeltas { deltas }) =
            read_frame_sync(&mut wire.as_slice()).unwrap()
        else {
            panic!("Expected native order book deltas");
        };
        let (mut runtime, callbacks, _) =
            StrategyRuntime::new(Path::new("book.ts"), source, None, None)
                .await
                .unwrap();
        assert_eq!(
            callbacks,
            StrategyMarketCallbacks {
                book_deltas: true,
                ..StrategyMarketCallbacks::default()
            }
        );
        assert_eq!(
            runtime
                .invoke_market(MarketEvent::BookDeltas(&deltas))
                .await
                .unwrap(),
            [
                json!([
                    "BTC-USD-PERP.HYPERLIQUID",
                    128,
                    "9007199254740993",
                    "1765000000000000003",
                    "1765000000000000004"
                ])
                .to_string(),
                json!([
                    "OrderBookDelta",
                    "CLEAR",
                    "NO_ORDER_SIDE",
                    "0",
                    32,
                    "2",
                    "1765000000000000001",
                    "1765000000000000002"
                ])
                .to_string(),
                json!([
                    "OrderBookDelta",
                    "BTC-USD-PERP.HYPERLIQUID",
                    "ADD",
                    "BUY",
                    "44000.200000001",
                    "0.00400",
                    "18446744073709551615",
                    "9007199254740993",
                    "1765000000000000003",
                    "1765000000000000004"
                ])
                .to_string(),
                "true".into(),
                "Strategy query connection is unavailable".into(),
            ]
        );
    }

    #[tokio::test]
    async fn bar_callback_preserves_native_ohlcv_and_accepts_trade_requests() {
        let source = r#"
            import { VeloStrategy } from '@velo/strategy-sdk';
            export default VeloStrategy({
                on_bar(ctx, bar) {
                    ctx.log(JSON.stringify([
                        bar.type, bar.bar_type, bar.open, bar.high, bar.low, bar.close, bar.volume,
                        bar.ts_event, bar.ts_init, Object.isFrozen(bar),
                    ]));
                    ctx.trade.market({ side: 'BUY', amount: '0.01' })
                        .catch((error) => ctx.log(error.message));
                },
            });
        "#;
        let bar = Bar::new(
            "BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"
                .parse()
                .unwrap(),
            Price::from("44000.100000001"),
            Price::from("44001.200000002"),
            Price::from("43999.000000003"),
            Price::from("44000.900000004"),
            Quantity::from("0.40400"),
            1_765_000_000_000_000_001_u64.into(),
            1_765_000_000_000_000_002_u64.into(),
        );
        let mut wire = Vec::new();
        write_frame_sync(&mut wire, &StrategyHostRequest::Bar { bar }).unwrap();
        let Some(StrategyHostRequest::Bar { bar }) = read_frame_sync(&mut wire.as_slice()).unwrap()
        else {
            panic!("Expected a native bar");
        };
        let (mut runtime, _, _) = StrategyRuntime::new(Path::new("bar.ts"), source, None, None)
            .await
            .unwrap();
        runtime
            .start(bar.instrument_id(), Some(bar.bar_type), BTreeMap::new())
            .await
            .unwrap();
        assert_eq!(
            runtime.invoke_market(MarketEvent::Bar(&bar)).await.unwrap(),
            [
                json!([
                    "Bar",
                    "BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL",
                    "44000.100000001",
                    "44001.200000002",
                    "43999.000000003",
                    "44000.900000004",
                    "0.40400",
                    "1765000000000000001",
                    "1765000000000000002",
                    true
                ])
                .to_string(),
                "Strategy trade connection is unavailable".into(),
            ]
        );
    }

    #[tokio::test]
    async fn queries_throw_synchronously_and_reject_retained_callback_contexts() {
        let source = r#"
            let startContext;
            export default {
                on_start(ctx) {
                    startContext = ctx;
                    try {
                        ctx.query.fills({ from_ms: 1_735_689_600_000 });
                    } catch (error) {
                        ctx.log(error.message);
                    }
                    for (const from_ms of [NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
                        try {
                            ctx.query.fills({ from_ms });
                        } catch (error) {
                            ctx.log(error.message);
                        }
                    }
                    try {
                        ctx.query.funding({
                            get to_ms() { throw new Error("Funding options unavailable"); },
                        });
                    } catch (error) {
                        ctx.log(error.message);
                    }
                },
                on_stop(ctx) {
                    try {
                        startContext.query.quote();
                    } catch (error) {
                        ctx.log(error.message);
                    }
                },
            };
        "#;
        let (mut runtime, _, _) = StrategyRuntime::new(Path::new("query.ts"), source, None, None)
            .await
            .unwrap();
        assert_eq!(
            runtime
                .start(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    None,
                    BTreeMap::new()
                )
                .await
                .unwrap(),
            [
                "Strategy query connection is unavailable",
                "Strategy query from_ms must be a non-negative safe integer",
                "Strategy query from_ms must be a non-negative safe integer",
                "Strategy query from_ms must be a non-negative safe integer",
                "Funding options unavailable",
            ]
        );
        assert_eq!(
            runtime.invoke("on_stop", None).await.unwrap(),
            ["Strategy queries require the current callback context"]
        );
    }

    #[tokio::test]
    async fn rejects_async_strategy_hooks() {
        let source = "export default { async on_start() {} };";
        let (mut runtime, _, _) = StrategyRuntime::new(Path::new("async.ts"), source, None, None)
            .await
            .unwrap();
        let error = runtime.invoke("on_start", None).await.unwrap_err();
        assert!(
            error.contains("Strategy on_start must complete synchronously"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn trades_return_before_receipt_and_settle_under_the_receipt_log_scope() {
        let mock = r#"
            let submitted = 0;
            Deno.core.ops.op_strategy_trade = (encoded) => {
                const { kind, side, amount, order_id } = JSON.parse(encoded);
                if (kind === "market" && side === "BUY" && amount === "0.01") return ++submitted;
                if (kind === "cancel" && order_id === "9007199254740993") return ++submitted;
                throw new Error("Unexpected trade payload");
            };
            const prepare =
        "#;
        let strategy = r#"
            prepare({ default: {
                on_start(ctx) {
                    const order = { kind: "close", side: "BUY", amount: "0.01" };
                    ctx.trade.market(order).then((result) => {
                        ctx.log(`received ${result.status}`);
                        return ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID" }).catch((error) => ctx.log(error.message));
                    }).then(() => ctx.log("receipt chain done"));
                    ctx.trade.market(order).catch((error) => ctx.log(error.code));
                    for (let i = 2; i < 8; i++) ctx.trade.market(order);
                    ctx.trade.market(order).catch((error) => ctx.log(error.message));
                    ctx.trade.close({ amount: NaN }).catch((error) => ctx.log(error.message));
                    ctx.log(`submitted ${submitted}`);
                },
                on_stop(ctx) {
                    ctx.trade.cancel({ order_id: "9007199254740993" }).then((result) => {
                        ctx.log(`cancel ${result.status}`);
                        return ctx.trade.cancel({ order_id: "unexpected" })
                              .catch((error) => ctx.log(error.message));
                    });
                    ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID" }).catch((error) => ctx.log(error.message));
                    ctx.trade.close().catch((error) => ctx.log(error.message));
                    ctx.log(`submitted ${submitted}`);
                },
            }}, 8)[0];
        "#;
        let mut runtime = JsRuntime::new(RuntimeOptions::default());
        let invoke = runtime
            .execute_script("velo:test-trades", [mock, BOOTSTRAP, strategy].concat())
            .unwrap();
        let invoke = as_function(&mut runtime, invoke).unwrap();
        let mut runtime = StrategyRuntime {
            execution_callbacks: false,
            invoke: Some(invoke),
            market_cache: None,
            runtime: GuardedJsRuntime::new(runtime, None).unwrap(),
            native_declarations: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            params: BTreeMap::new(),
            param_version: 1,
            commands: Vec::new(),
            started: false,
        };

        assert_eq!(
            runtime
                .start(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    None,
                    BTreeMap::new()
                )
                .await
                .unwrap(),
            [
                "submitted 8",
                "At most 8 strategy trades may be pending",
                "Invalid strategy trade option: amount",
            ]
        );
        let session_id = runtime.active_session_id().unwrap();
        let accepted = StrategyTradeResult::Ok {
            data: serde_json::json!({ "status": "accepted" }),
            dependency_succeeded: true,
        };
        let rejected = StrategyTradeResult::Error {
            error: CommandError::new("test_trade_rejected", "Test rejection"),
        };
        let inactive = "Strategy trades require the current callback context";
        assert_eq!(
            runtime
                .complete_trade(session_id, 1, &accepted)
                .await
                .unwrap(),
            ["received accepted", inactive, "receipt chain done"]
        );
        assert_eq!(
            runtime
                .complete_trade(session_id, 2, &rejected)
                .await
                .unwrap(),
            ["test_trade_rejected"]
        );
        assert!(
            runtime
                .complete_trade(session_id, 3, &rejected)
                .await
                .unwrap()
                .is_empty()
        );
        let stop_restricted = "Strategy on_stop may only cancel a specific order";
        assert_eq!(
            runtime.invoke("on_stop", None).await.unwrap(),
            ["submitted 9", stop_restricted, stop_restricted]
        );
        let canceled = StrategyTradeResult::Ok {
            data: serde_json::json!({ "status": "canceled" }),
            dependency_succeeded: true,
        };
        assert_eq!(
            runtime
                .complete_trade(session_id, 9, &canceled)
                .await
                .unwrap(),
            ["cancel canceled", inactive]
        );
    }

    #[tokio::test]
    async fn trade_dependencies_require_original_promises_and_follow_their_receipts() {
        let mock = r#"
            const submitted = [];
            Deno.core.ops.op_strategy_trade = (encoded, after) => {
                const trade = JSON.parse(encoded);
                if ("after" in trade) throw new Error("Dependency leaked into trade options");
                submitted.push(`${trade.kind}:${after}`);
                return submitted.length;
            };
            const prepare =
        "#;
        let strategy = r#"
            let entry;
            let exit;
            let group;
            prepare({ default: {
                on_start(ctx) {
                    const logError = (error) => ctx.log(error.code ?? error.message);
                    entry = ctx.trade.market({ side: "BUY", amount: "0.01" });
                    exit = ctx.trade.close({ after: entry });
                    ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID", after: exit });
                    group = ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID" });
                    group.then((result) => ctx.log(`group receipt ${result.status}`));
                    ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID", after: entry.then(() => undefined) }).catch(logError);
                    ctx.trade.close({ after: Promise.resolve() }).catch(logError);
                    const invalid = ctx.trade.close({ amount: NaN });
                    ctx.trade.close({ after: invalid }).catch(logError);
                    ctx.log(submitted.join(","));
                },
                on_quote(ctx) {
                    ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID", after: entry });
                    ctx.trade.close({ after: exit }).catch((error) => ctx.log(error.code));
                    ctx.trade.close({ after: group }).catch((error) => ctx.log(error.code));
                    ctx.log(submitted.join(","));
                },
            }}, 8)[0];
        "#;
        let mut runtime = JsRuntime::new(RuntimeOptions::default());
        let invoke = runtime
            .execute_script(
                "velo:test-trade-dependencies",
                [mock, BOOTSTRAP, strategy].concat(),
            )
            .unwrap();
        let invoke = as_function(&mut runtime, invoke).unwrap();
        let mut runtime = StrategyRuntime {
            execution_callbacks: false,
            invoke: Some(invoke),
            market_cache: None,
            runtime: GuardedJsRuntime::new(runtime, None).unwrap(),
            native_declarations: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            params: BTreeMap::new(),
            param_version: 1,
            commands: Vec::new(),
            started: false,
        };

        let invalid = "Strategy trade after must be a Promise returned directly by ctx.trade";
        assert_eq!(
            runtime
                .start(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    None,
                    BTreeMap::new()
                )
                .await
                .unwrap(),
            [
                "market:0,close:1,cancel_all:2,cancel_all:0",
                invalid,
                invalid,
                "strategy_trade_dependency_failed"
            ]
        );
        let session_id = runtime.active_session_id().unwrap();
        let accepted = StrategyTradeResult::Ok {
            data: serde_json::json!({ "status": "accepted" }),
            dependency_succeeded: true,
        };
        let rejected = StrategyTradeResult::Error {
            error: CommandError::new("test_trade_rejected", "Test rejection"),
        };
        let partial = StrategyTradeResult::Ok {
            data: serde_json::json!({ "status": "partial" }),
            dependency_succeeded: false,
        };
        runtime
            .complete_trade(session_id, 1, &accepted)
            .await
            .unwrap();
        runtime
            .complete_trade(session_id, 2, &rejected)
            .await
            .unwrap();
        assert_eq!(
            runtime
                .complete_trade(session_id, 4, &partial)
                .await
                .unwrap(),
            ["group receipt partial"]
        );
        assert_eq!(
            runtime.invoke("on_quote", None).await.unwrap(),
            [
                "market:0,close:1,cancel_all:2,cancel_all:0,cancel_all:0",
                "strategy_trade_dependency_failed",
                "strategy_trade_dependency_failed"
            ]
        );
    }

    #[tokio::test]
    async fn batch_trade_validates_payload_and_supports_dependency_chaining() {
        let mock = r#"
            const submitted = [];
            Deno.core.ops.op_strategy_trade = (trade, after) => {
                const parsed = JSON.parse(trade);
                submitted.push(`${parsed.kind}:${parsed.orders ? parsed.orders.length : 0}:${after}`);
                return submitted.length;
            };
            const prepare =
        "#;
        let strategy = r#"
            let batchPromise;
            prepare({ default: {
                on_start(ctx) {
                    const logError = (e) => ctx.log(e.message);
                    ctx.trade.batch({ orders: [] }).catch(logError);
                    ctx.trade.batch({ orders: [{ kind: "limit", side: "BUY", amount: "0.01", price: "49000", bad: 1 }] }).catch(logError);
                    batchPromise = ctx.trade.batch({
                        orders: [
                            { kind: "limit", side: "BUY", amount: "0.01", price: "49000", tif: "alo" },
                            { kind: "limit", side: "SELL", amount: "0.01", price: "51000", tif: "gtc" },
                        ],
                    });
                    batchPromise.then((res) => ctx.log(`batch:${res.exchange.data.accepted}/${res.exchange.data.rejected}`));
                    ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID", after: batchPromise }).catch(logError);
                    ctx.log(submitted.join(","));
                },
            }}, 8)[0];
        "#;
        let mut runtime = JsRuntime::new(RuntimeOptions::default());
        let invoke = runtime
            .execute_script(
                "velo:test-batch-trade",
                [mock, BOOTSTRAP, strategy].concat(),
            )
            .unwrap();
        let invoke = as_function(&mut runtime, invoke).unwrap();
        let mut runtime = StrategyRuntime {
            execution_callbacks: false,
            invoke: Some(invoke),
            market_cache: None,
            runtime: GuardedJsRuntime::new(runtime, None).unwrap(),
            native_declarations: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            params: BTreeMap::new(),
            param_version: 1,
            commands: Vec::new(),
            started: false,
        };

        assert_eq!(
            runtime
                .start(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    None,
                    BTreeMap::new()
                )
                .await
                .unwrap(),
            [
                "batch:2:0,cancel_all:0:1",
                "Strategy batch trade requires 1 to 50 orders",
                "Unknown strategy batch order option: bad",
            ]
        );
        let session_id = runtime.active_session_id().unwrap();
        let partial = StrategyTradeResult::Ok {
            data: serde_json::json!({
                "simulated": false,
                "exchange": {
                    "kind": "order_batch",
                    "data": { "accepted": 1, "rejected": 1 }
                },
                "limit": null,
                "market_estimate": null,
            }),
            dependency_succeeded: false,
        };
        assert_eq!(
            runtime
                .complete_trade(session_id, 1, &partial)
                .await
                .unwrap(),
            ["batch:1/1"]
        );
    }

    #[tokio::test]
    async fn sdk_transpiles_strategy_calling_ctx_trade_batch() {
        let source = r#"
            import { VeloStrategy } from '@velo/strategy-sdk';
            export default VeloStrategy({
                on_quote(ctx, quote) {
                    const p = ctx.trade.batch({
                        orders: [
                            { kind: "limit", side: "BUY", amount: "0.01", price: quote.bid_price, tif: "alo" },
                            { kind: "limit", side: "SELL", amount: "0.01", price: quote.ask_price, tif: "gtc" },
                        ],
                    });
                    p.catch((e) => ctx.log(e.message));
                },
            });
        "#;
        let (mut runtime, callbacks, _) =
            StrategyRuntime::new(Path::new("batch.ts"), source, None, None)
                .await
                .unwrap();
        assert!(callbacks.quote);
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("49999.0"),
            Price::from("50001.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            1u64.into(),
            2u64.into(),
        );
        runtime
            .start(tick.instrument_id, None, BTreeMap::new())
            .await
            .unwrap();
        assert_eq!(
            runtime
                .invoke_market(MarketEvent::Quote(&tick))
                .await
                .unwrap(),
            ["Strategy trade connection is unavailable"]
        );
    }

    #[tokio::test]
    async fn batch_trade_rejects_out_of_range_slippage_and_stop_without_amount() {
        let mock = r#"
            Deno.core.ops.op_strategy_trade = () => 1;
            const prepare =
        "#;
        let strategy = r#"
            prepare({ default: {
                on_start(ctx) {
                    const logError = (e) => ctx.log(e.message);
                    ctx.trade.batch({
                        orders: [{ kind: "market", side: "BUY", amount: "0.01", slippage_bps: 10001 }],
                    }).catch(logError);
                    ctx.trade.batch({
                        orders: [{ kind: "market", side: "BUY", amount: "0.01", slippage_bps: -1 }],
                    }).catch(logError);
                    ctx.trade.batch({
                        orders: [{ kind: "stop", side: "SELL", trigger: "45000", reduce_only: true }],
                    }).catch(logError);
                },
            }}, 8)[0];
        "#;
        let mut js = JsRuntime::new(RuntimeOptions::default());
        let invoke = js
            .execute_script(
                "velo:test-batch-bounds",
                [mock, BOOTSTRAP, strategy].concat(),
            )
            .unwrap();
        let invoke = as_function(&mut js, invoke).unwrap();
        let mut runtime = StrategyRuntime {
            execution_callbacks: false,
            invoke: Some(invoke),
            market_cache: None,
            runtime: GuardedJsRuntime::new(js, None).unwrap(),
            native_declarations: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            params: BTreeMap::new(),
            param_version: 1,
            commands: Vec::new(),
            started: false,
        };
        let logs = runtime
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            logs,
            [
                "batch trade slippage_bps must be between 0 and 10000",
                "Strategy batch trade slippage_bps must be a non-negative safe integer",
                "Strategy batch stop order requires an explicit amount",
            ]
        );
    }

    #[tokio::test]
    async fn shared_channel_handles_sync_queries_trades_and_pending_limit() {
        use std::{cell::RefCell, io};

        use crate::channel::StrategyHostChannel;

        struct MockChannel {
            limit: usize,
            next_id: u32,
            queries: Vec<StrategyQuery>,
            trades: Vec<(StrategyTrade, Option<u32>)>,
        }

        impl StrategyHostChannel for MockChannel {
            fn pending_trade_limit(&self) -> usize {
                self.limit
            }

            fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
                self.queries.push(query);
                Ok(StrategyQueryResult::Ok {
                    data: json!({ "state": "ready" }),
                })
            }

            fn trade(&mut self, trade: StrategyTrade, after: Option<u32>) -> io::Result<u32> {
                let id = self.next_id;
                self.next_id += 1;
                self.trades.push((trade, after));
                Ok(id)
            }
        }

        let mock = Rc::new(RefCell::new(MockChannel {
            limit: 1,
            next_id: 1,
            queries: Vec::new(),
            trades: Vec::new(),
        }));
        let channel: SharedChannel = mock.clone();
        let source = r#"
            export default {
                on_start(ctx) {
                    const status = ctx.query.status();
                    ctx.log(`status:${status.state}`);
                    ctx.trade.market({ side: "BUY", amount: "0.01" });
                    ctx.trade.cancelAll({ instrument: "BTC-USD-PERP.HYPERLIQUID" }).catch((e) => ctx.log(e.message));
                },
            };
        "#;
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("channel.ts"), source, Some(channel), None)
                .await
                .unwrap();
        let logs = runtime
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            logs,
            ["status:ready", "At most 1 strategy trades may be pending"]
        );
        let state = mock.borrow();
        assert_eq!(state.queries.len(), 1);
        assert_eq!(state.trades.len(), 1);
        assert_eq!(state.trades[0].1, None);
    }

    #[tokio::test]
    async fn direct_v8_market_builders_match_serde_v8_field_for_field() {
        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let quote = QuoteTick::new(
            inst,
            Price::from("50000.5"),
            Price::from("50001.0"),
            Quantity::from("1.25000"),
            Quantity::from("2.50000"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let trade = TradeTick::new(
            inst,
            Price::from("50000.5"),
            Quantity::from("0.50000"),
            AggressorSide::Buy,
            TradeId::new("T-42"),
            1_765_000_000_000_000_003u64.into(),
            1_765_000_000_000_000_004u64.into(),
        );
        let deltas = OrderBookDeltas::new(
            inst,
            vec![
                OrderBookDelta::clear(
                    inst,
                    1,
                    1_765_000_000_000_000_005u64.into(),
                    1_765_000_000_000_000_005u64.into(),
                ),
                OrderBookDelta::new(
                    inst,
                    BookAction::Add,
                    BookOrder::new(
                        OrderSide::Buy,
                        Price::from("50000.0"),
                        Quantity::from("3.00000"),
                        99,
                    ),
                    RecordFlag::F_LAST as u8,
                    2,
                    1_765_000_000_000_000_005u64.into(),
                    1_765_000_000_000_000_006u64.into(),
                ),
            ],
        );
        let bar = Bar::new(
            "BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"
                .parse()
                .unwrap(),
            Price::from("50000.0"),
            Price::from("50100.0"),
            Price::from("49900.0"),
            Price::from("50050.5"),
            Quantity::from("12.34500"),
            1_765_000_000_000_000_007u64.into(),
            1_765_000_000_000_000_008u64.into(),
        );

        let source = r#"
            function assertFrozenNullRecord(obj, label) {
                if (Object.getPrototypeOf(obj) !== null) {
                    throw new Error(`${label} must have null prototype`);
                }
                if ("toString" in obj) {
                    throw new Error(`${label} must not inherit Object.prototype properties`);
                }
                if (!Object.isFrozen(obj)) {
                    throw new Error(`${label} must be frozen`);
                }
                const descs = Object.getOwnPropertyDescriptors(obj);
                for (const key of Object.keys(obj)) {
                    const d = descs[key];
                    if (d.writable !== false || d.configurable !== false || d.enumerable !== true) {
                        throw new Error(`${label}.${key} unexpected descriptor: ${JSON.stringify(d)}`);
                    }
                }
            }
            function logChunked(ctx, e) {
                const s = JSON.stringify(e);
                for (let i = 0; i < s.length; i += 400) {
                    ctx.log(s.slice(i, i + 400));
                }
            }
            export default {
                on_quote(ctx, e) {
                    assertFrozenNullRecord(e, "quote");
                    logChunked(ctx, e);
                },
                on_trade(ctx, e) {
                    assertFrozenNullRecord(e, "trade");
                    logChunked(ctx, e);
                },
                on_book_deltas(ctx, e) {
                    assertFrozenNullRecord(e, "book_deltas");
                    if (!Array.isArray(e.deltas) || !Object.isFrozen(e.deltas)) {
                        throw new Error("book_deltas.deltas must be a frozen array");
                    }
                    for (let i = 0; i < e.deltas.length; i++) {
                        assertFrozenNullRecord(e.deltas[i], `delta[${i}]`);
                        assertFrozenNullRecord(e.deltas[i].order, `delta[${i}].order`);
                    }
                    logChunked(ctx, e);
                },
                on_bar(ctx, e) {
                    assertFrozenNullRecord(e, "bar");
                    logChunked(ctx, e);
                },
            };
        "#;
        let (mut runtime, _, _) = StrategyRuntime::new(Path::new("parity.ts"), source, None, None)
            .await
            .unwrap();

        let normalize = |mut v: Value| -> Value {
            fn fix(val: &mut Value) {
                if let Some(obj) = val.as_object_mut() {
                    for key in ["ts_event", "ts_init", "sequence", "order_id"] {
                        if let Some(n) = obj.get(key).and_then(Value::as_u64) {
                            obj.insert(key.to_owned(), Value::String(n.to_string()));
                        }
                    }
                    for child in obj.values_mut() {
                        fix(child);
                    }
                } else if let Some(arr) = val.as_array_mut() {
                    for child in arr {
                        fix(child);
                    }
                }
            }
            fix(&mut v);
            v
        };

        let q_log: Value = serde_json::from_str(
            &runtime
                .invoke_market(MarketEvent::Quote(&quote))
                .await
                .unwrap()
                .concat(),
        )
        .unwrap();
        assert_eq!(q_log, normalize(serde_json::to_value(quote).unwrap()));

        let t_log: Value = serde_json::from_str(
            &runtime
                .invoke_market(MarketEvent::Trade(&trade))
                .await
                .unwrap()
                .concat(),
        )
        .unwrap();
        assert_eq!(t_log, normalize(serde_json::to_value(trade).unwrap()));

        let b_log: Value = serde_json::from_str(
            &runtime
                .invoke_market(MarketEvent::BookDeltas(&deltas))
                .await
                .unwrap()
                .concat(),
        )
        .unwrap();
        assert_eq!(b_log, normalize(serde_json::to_value(&deltas).unwrap()));

        let bar_log: Value = serde_json::from_str(
            &runtime
                .invoke_market(MarketEvent::Bar(&bar))
                .await
                .unwrap()
                .concat(),
        )
        .unwrap();
        assert_eq!(bar_log, normalize(serde_json::to_value(bar).unwrap()));
    }

    #[tokio::test]
    async fn unhandled_promise_rejections_in_market_callbacks_fault_immediately() {
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("50000.0"),
            Price::from("50000.5"),
            Quantity::from("1.00000"),
            Quantity::from("1.00000"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );

        // Case 1: direct `Promise.reject(new Error("boom"))` inside `on_quote`
        let direct_reject = r#"
            export default {
                on_quote() {
                    Promise.reject(new Error("boom"));
                },
            };
        "#;
        let (mut rt_direct, _, _) =
            StrategyRuntime::new(Path::new("reject_direct.ts"), direct_reject, None, None)
                .await
                .unwrap();
        let err_direct = rt_direct
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .expect_err("Promise.reject inside on_quote must immediately fault");
        assert!(
            err_direct.contains("boom"),
            "expected 'boom' in unhandled rejection error, got: {err_direct}"
        );

        // Case 2: microtask rejection `Promise.resolve().then(() => { throw new Error("microtask boom"); })`
        let microtask_reject = r#"
            export default {
                on_quote() {
                    Promise.resolve().then(() => {
                        throw new Error("microtask boom");
                    });
                },
            };
        "#;
        let (mut rt_micro, _, _) =
            StrategyRuntime::new(Path::new("reject_micro.ts"), microtask_reject, None, None)
                .await
                .unwrap();
        let err_micro = rt_micro
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .expect_err("microtask throw inside on_quote must immediately fault");
        assert!(
            err_micro.contains("microtask boom"),
            "expected 'microtask boom' in unhandled rejection error, got: {err_micro}"
        );
    }

    #[tokio::test]
    async fn async_market_callbacks_are_rejected_synchronously() {
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("50000.0"),
            Price::from("50000.5"),
            Quantity::from("1.00000"),
            Quantity::from("1.00000"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let source = "export default { async on_quote(_ctx, _q) {} };";
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("async_quote.ts"), source, None, None)
                .await
                .unwrap();
        let err = runtime
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .expect_err("async on_quote must be rejected");
        assert!(
            err.contains("Strategy on_quote must complete synchronously"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn market_callback_guard_faults_classify_oom_and_timeout_and_disarm_watchdog() {
        use std::time::Duration;

        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let deltas = OrderBookDeltas::new(
            inst,
            vec![
                OrderBookDelta::clear(inst, 1, 100u64.into(), 100u64.into()),
                OrderBookDelta::new(
                    inst,
                    BookAction::Add,
                    BookOrder::new(
                        OrderSide::Buy,
                        Price::from("50000.0"),
                        Quantity::from("1.00000"),
                        1,
                    ),
                    RecordFlag::F_LAST as u8,
                    2,
                    100u64.into(),
                    100u64.into(),
                ),
            ],
        );

        // Case 1: OOM during `on_book_deltas` classifies as `GuardFault::OutOfMemory` and disarms guard
        let oom_source = r#"
            const sink = [];
            export default {
                on_book_deltas() {
                    while (true) {
                        sink.push(new Array(262144).fill("velo-market-oom"));
                    }
                },
            };
        "#;
        let oom_cfg = RuntimeGuardConfig {
            heap_limit_bytes: 16 * 1024 * 1024,
            oom_headroom_bytes: 8 * 1024 * 1024,
            callback_timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(25),
            ..RuntimeGuardConfig::default()
        };
        let (mut oom_rt, _, _) = StrategyRuntime::new_with_guard(
            Path::new("oom_book.ts"),
            oom_source,
            None,
            None,
            Some(oom_cfg),
        )
        .await
        .unwrap();
        let oom_err = oom_rt
            .invoke_market(MarketEvent::BookDeltas(&deltas))
            .await
            .expect_err("OOM inside on_book_deltas must return Err");
        assert_eq!(oom_rt.guard_fault(), Some(GuardFault::OutOfMemory));
        assert!(oom_rt.is_oom());
        assert_eq!(oom_err, GuardFault::OutOfMemory.message());
        // Wait past multiple poll intervals to verify the watchdog was cleanly disarmed and
        // does not overwrite the OOM fault with a spurious CallbackTimeout.
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(oom_rt.guard_fault(), Some(GuardFault::OutOfMemory));

        // Case 2: infinite loop during `on_quote` triggers `GuardFault::CallbackTimeout` and disarms watchdog
        let tick = QuoteTick::new(
            inst,
            Price::from("50000.0"),
            Price::from("50000.5"),
            Quantity::from("1.00000"),
            Quantity::from("1.00000"),
            200u64.into(),
            200u64.into(),
        );
        let loop_source = "export default { on_quote() { while (true) {} } };";
        let timeout_cfg = RuntimeGuardConfig {
            callback_timeout: Duration::from_millis(120),
            poll_interval: Duration::from_millis(20),
            ..RuntimeGuardConfig::default()
        };
        let (mut loop_rt, _, _) = StrategyRuntime::new_with_guard(
            Path::new("loop_quote.ts"),
            loop_source,
            None,
            None,
            Some(timeout_cfg),
        )
        .await
        .unwrap();
        let loop_err = loop_rt
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .expect_err("infinite loop inside on_quote must time out");
        assert_eq!(loop_rt.guard_fault(), Some(GuardFault::CallbackTimeout));
        assert!(!loop_rt.is_oom());
        assert_eq!(loop_err, GuardFault::CallbackTimeout.message());
        // Subsequent call must immediately fail preconditions with the recorded timeout fault.
        let follow_up = loop_rt
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .expect_err("faulted runtime must reject subsequent market calls");
        assert_eq!(follow_up, GuardFault::CallbackTimeout.message());
    }

    #[tokio::test]
    async fn invoke_with_non_canonical_hook_and_market_event_dispatches_requested_hook() {
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("50000.0"),
            Price::from("50000.5"),
            Quantity::from("1.00000"),
            Quantity::from("1.00000"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let source = r#"
            export default {
                on_quote(ctx) { ctx.log("called_on_quote"); },
                on_stop(ctx, ev) { ctx.log(`called_on_stop:${ev.bid_price}`); },
            };
        "#;
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("custom_hook.ts"), source, None, None)
                .await
                .unwrap();
        let logs = runtime
            .invoke("on_stop", Some(MarketEvent::Quote(&tick)))
            .await
            .unwrap();
        assert_eq!(logs, ["called_on_stop:50000.0"]);
    }

    #[tokio::test]
    async fn book_deltas_array_uses_own_elements_immune_to_array_prototype_accessor() {
        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut raw_deltas = Vec::with_capacity(7);
        raw_deltas.push(OrderBookDelta::clear(inst, 1, 100u64.into(), 100u64.into()));
        for i in 1..7u64 {
            raw_deltas.push(OrderBookDelta::new(
                inst,
                BookAction::Add,
                BookOrder::new(
                    if i % 2 == 1 {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    },
                    Price::from("50000.0"),
                    Quantity::from("1.00000"),
                    1000 + i,
                ),
                if i == 6 { RecordFlag::F_LAST as u8 } else { 0 },
                i + 1,
                100u64.into(),
                100u64.into(),
            ));
        }
        let batch = OrderBookDeltas::new(inst, raw_deltas);

        let source = r#"
            let setterCalls = 0;
            export default {
                on_start() {
                    Object.defineProperty(Array.prototype, 5, {
                        configurable: true,
                        get() { return "poisoned"; },
                        set() { setterCalls += 1; },
                    });
                },
                on_book_deltas(ctx, book) {
                    const hasOwn5 = Object.hasOwn(book.deltas, 5);
                    const d5 = book.deltas[5];
                    const ownAll = book.deltas.every((d, idx) =>
                        Object.hasOwn(book.deltas, idx)
                        && Object.isFrozen(d)
                        && Object.getPrototypeOf(d) === null
                        && Object.isFrozen(d.order)
                        && Object.getPrototypeOf(d.order) === null
                    );
                    ctx.log(JSON.stringify({
                        setterCalls,
                        len: book.deltas.length,
                        frozenArr: Object.isFrozen(book.deltas),
                        hasOwn5,
                        ownAll,
                        orderId5: d5.order.order_id,
                    }));
                },
            };
        "#;
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("proto_accessor.ts"), source, None, None)
                .await
                .unwrap();
        assert!(
            runtime
                .start(inst, None, BTreeMap::new())
                .await
                .unwrap()
                .is_empty()
        );
        let logs = runtime
            .invoke_market(MarketEvent::BookDeltas(&batch))
            .await
            .unwrap();
        assert_eq!(logs.len(), 1);
        let report: Value = serde_json::from_str(&logs[0]).unwrap();
        assert_eq!(
            report,
            json!({
                "setterCalls": 0,
                "len": 7,
                "frozenArr": true,
                "hasOwn5": true,
                "ownAll": true,
                "orderId5": "1005",
            })
        );
    }

    #[tokio::test]
    async fn synchronous_market_throw_preserves_js_error_stack_and_guard_precedence() {
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("50000.0"),
            Price::from("50000.5"),
            Quantity::from("1.00000"),
            Quantity::from("1.00000"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let source = r#"
export default {
  on_quote(_ctx, _q) {
    throw new Error("sync_quote_boom");
  },
};
"#;
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("sync_throw.ts"), source, None, None)
                .await
                .unwrap();
        let err = runtime
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .expect_err("synchronous throw in on_quote must return Err");
        assert!(
            err.contains("Error: sync_quote_boom"),
            "missing exception message: {err}"
        );
        assert!(
            err.contains("on_quote") && err.contains("velo:strategy.ts:"),
            "expected deno_core JsError stack frame with callback name and source line, got: {err}"
        );
    }

    #[tokio::test]
    async fn params_schema_validation_rejects_invalid_declarations_at_load() {
        let invalid_cases = [
            (
                "bad type",
                r#"export default { params: { x: { type: "float", default: 1 } } };"#,
            ),
            (
                "nan min",
                r#"export default { params: { x: { type: "number", default: 1, min: NaN } } };"#,
            ),
            (
                "inf max",
                r#"export default { params: { x: { type: "number", default: 1, max: Infinity } } };"#,
            ),
            (
                "min > max",
                r#"export default { params: { x: { type: "number", default: 5, min: 10, max: 2 } } };"#,
            ),
            (
                "decimal min > max",
                r#"export default { params: { x: { type: "decimal", default: "0.5", min: "1.0", max: "0.1" } } };"#,
            ),
            (
                "default out of bounds",
                r#"export default { params: { x: { type: "integer", default: 10, min: 1, max: 5 } } };"#,
            ),
            (
                "default fractional for integer",
                r#"export default { params: { x: { type: "integer", default: 1.5 } } };"#,
            ),
            (
                "default not in enum",
                r#"export default { params: { m: { type: "string", default: "bad", enum: ["a", "b"] } } };"#,
            ),
            (
                "invalid param name",
                r#"export default { params: { "1bad": { type: "number", default: 1 } } };"#,
            ),
            (
                "decimal float default rejected",
                r#"export default { params: { qty: { type: "decimal", default: 0.1 } } };"#,
            ),
        ];
        for (label, source) in invalid_cases {
            let err = StrategyRuntime::new(Path::new("bad_params.ts"), source, None, None)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected load failure for {label}"));
            assert!(!err.is_empty(), "{label}");
        }
    }

    #[tokio::test]
    async fn params_decimal_precision_and_atomic_on_param_change_rollback() {
        let source = r#"
            import { VeloStrategy } from '@velo/strategy-sdk';
            export default VeloStrategy({
                params: {
                    spread: { type: "number", default: 0.5, min: 0.1, max: 5.0, unit: "bps" },
                    levels: { type: "integer", default: 3, min: 1, max: 10 },
                    qty: {
                        type: "decimal",
                        default: "0.000000001234567890",
                        min: "0.000000000000000001",
                        max: "100.000000000000000000",
                    },
                    enabled: { type: "boolean", default: true },
                    mode: { type: "string", default: "passive", enum: ["passive", "aggressive"] },
                },
                on_start(ctx) {
                    const frozen = Object.isFrozen(ctx.params) && Object.getPrototypeOf(ctx.params) === null;
                    ctx.log(JSON.stringify({ frozen, version: ctx.paramVersion, params: ctx.params }));
                },
                on_param_change(ctx, nextParams, version) {
                    if (nextParams.levels === 9) {
                        return Promise.resolve();
                    }
                    if (nextParams.levels === 8) {
                        Promise.reject(new Error("unhandled_param_rejection"));
                        return;
                    }
                    if (nextParams.mode === "aggressive" && nextParams.levels > 5) {
                        throw new Error("too_many_levels_for_aggressive");
                    }
                    ctx.log(JSON.stringify({
                        prevVersion: ctx.paramVersion,
                        prevQty: ctx.params.qty,
                        nextVersion: version,
                        nextQty: nextParams.qty,
                        frozenNext: Object.isFrozen(nextParams) && Object.getPrototypeOf(nextParams) === null,
                    }));
                },
                on_quote(ctx) {
                    ctx.log(JSON.stringify({ version: ctx.paramVersion, params: ctx.params }));
                },
            });
        "#;

        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let tick = QuoteTick::new(
            inst,
            Price::from("50000.0"),
            Price::from("50000.5"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            1u64.into(),
            2u64.into(),
        );
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("params_atomic.ts"), source, None, None)
                .await
                .unwrap();

        // Start with initial param override (preserving exact 18-decimal precision)
        let start_logs = runtime
            .start_with_params(
                inst,
                None,
                BTreeMap::new(),
                BTreeMap::from([("qty".into(), json!("0.123456789012345678"))]),
            )
            .await
            .unwrap();
        let start_val: Value = serde_json::from_str(&start_logs[0]).unwrap();
        assert_eq!(start_val["frozen"], json!(true));
        assert_eq!(start_val["version"], json!(1));
        assert_eq!(start_val["params"]["qty"], json!("0.123456789012345678"));

        // 1. Valid atomic batch update with expected_version = Some(1)
        let (ver, params, logs) = runtime
            .update_params(
                BTreeMap::from([
                    ("spread".into(), json!(1.25)),
                    ("qty".into(), json!("0.999999999999999999")),
                    ("mode".into(), json!("aggressive")),
                ]),
                Some(1),
            )
            .await
            .unwrap();
        assert_eq!(ver, 2);
        assert_eq!(params["spread"], json!(1.25));
        assert_eq!(params["qty"], json!("0.999999999999999999"));
        assert_eq!(params["mode"], json!("aggressive"));
        let change_log: Value = serde_json::from_str(&logs[0]).unwrap();
        assert_eq!(change_log["prevVersion"], json!(1));
        assert_eq!(change_log["nextVersion"], json!(2));
        assert_eq!(change_log["frozenNext"], json!(true));

        // 2. Stale expected_version rejected cleanly without mutating live params
        let err = runtime
            .update_params(BTreeMap::from([("levels".into(), json!(4))]), Some(1))
            .await
            .unwrap_err();
        assert!(err.contains("version mismatch"), "{err}");
        assert_eq!(runtime.param_version(), 2);

        // 3. Partial invalid batch (valid spread + out-of-bounds decimal) rolls back completely
        let err = runtime
            .update_params(
                BTreeMap::from([
                    ("spread".into(), json!(2.0)),
                    ("qty".into(), json!("100.000000000000000001")),
                ]),
                Some(2),
            )
            .await
            .unwrap_err();
        assert!(err.contains("exceeds max"), "{err}");
        assert_eq!(runtime.param_version(), 2);
        assert_eq!(runtime.params()["spread"], json!(1.25));

        // 4. Synchronous throw in on_param_change rolls back live params and version
        let err = runtime
            .update_params(
                BTreeMap::from([("spread".into(), json!(3.0)), ("levels".into(), json!(6))]),
                Some(2),
            )
            .await
            .unwrap_err();
        assert!(err.contains("too_many_levels_for_aggressive"), "{err}");
        assert_eq!(runtime.param_version(), 2);
        assert_eq!(runtime.params()["spread"], json!(1.25));
        assert_eq!(runtime.params()["levels"], json!(3));

        // 5. Promise-returning on_param_change rejected and rolled back
        let err = runtime
            .update_params(BTreeMap::from([("levels".into(), json!(9))]), Some(2))
            .await
            .unwrap_err();
        assert!(err.contains("must complete synchronously"), "{err}");
        assert_eq!(runtime.param_version(), 2);
        assert_eq!(runtime.params()["levels"], json!(3));

        // 6. Unhandled rejection inside on_param_change rolls back live JS & Rust state
        let err = runtime
            .update_params(BTreeMap::from([("levels".into(), json!(8))]), Some(2))
            .await
            .unwrap_err();
        assert!(err.contains("unhandled_param_rejection"), "{err}");
        assert_eq!(runtime.param_version(), 2);
        assert_eq!(runtime.params()["levels"], json!(3));

        // Verify live JS ctx.params and ctx.paramVersion remain untouched on next quote!
        let qlogs = runtime
            .invoke_market(MarketEvent::Quote(&tick))
            .await
            .unwrap();
        let qval: Value = serde_json::from_str(&qlogs[0]).unwrap();
        assert_eq!(qval["version"], json!(2));
        assert_eq!(qval["params"]["spread"], json!(1.25));
        assert_eq!(qval["params"]["levels"], json!(3));
        assert_eq!(qval["params"]["qty"], json!("0.999999999999999999"));
    }

    #[tokio::test]
    async fn register_command_validation_warmup_readonly_execution_and_guards() {
        // Reserved keyword rejection
        for reserved in [
            "buy", "strat", "handover", "help", "query", "cancel", "halt",
        ] {
            let src = format!(
                r#"
                import {{ registerCommand, VeloStrategy }} from '@velo/strategy-sdk';
                registerCommand({{ name: "{reserved}", execute() {{ return null; }} }});
                export default VeloStrategy({{}});
                "#
            );
            let err = StrategyRuntime::new(Path::new("reserved.ts"), &src, None, None)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected reserved keyword rejection for {reserved}"));
            assert!(
                err.contains("conflicts with a built-in"),
                "{reserved}: {err}"
            );
        }

        // Duplicate command rejection (across registerCommand and declarative commands)
        let dup_src = r#"
            import { registerCommand, VeloStrategy } from '@velo/strategy-sdk';
            registerCommand({ name: "ping", execute() { return "a"; } });
            export default VeloStrategy({
                commands: [{ name: "ping", execute() { return "b"; } }],
            });
        "#;
        let err = StrategyRuntime::new(Path::new("dup.ts"), dup_src, None, None)
            .await
            .err()
            .expect("expected duplicate command failure");
        assert!(err.contains("Duplicate strategy command"), "{err}");

        // Warmup read-only safety: ctx.query works, ctx.trade throws exact sync error before start
        // and when allow_trades == false; works when started && allow_trades == true.
        struct MockCmdChannel {
            trades: usize,
        }
        impl crate::StrategyHostChannel for MockCmdChannel {
            fn pending_trade_limit(&self) -> usize {
                8
            }
            fn query(
                &mut self,
                _query: velo_command::strategy::StrategyQuery,
            ) -> std::io::Result<velo_command::strategy::StrategyQueryResult> {
                Ok(velo_command::strategy::StrategyQueryResult::Ok {
                    data: json!({"paused": false}),
                })
            }
            fn trade(
                &mut self,
                _trade: velo_command::strategy::StrategyTrade,
                _after: Option<u32>,
            ) -> std::io::Result<u32> {
                self.trades += 1;
                Ok(self.trades as u32)
            }
        }
        let ch = std::rc::Rc::new(std::cell::RefCell::new(MockCmdChannel { trades: 0 }));
        let src = r#"
            import { registerCommand, VeloStrategy } from '@velo/strategy-sdk';
            registerCommand({
                name: "inspect",
                description: "Inspect risk state",
                args: {
                    tag: { type: "string", default: "default-tag" },
                    do_trade: { type: "boolean", default: false },
                },
                execute(ctx, args) {
                    const risk = ctx.query.risk();
                    ctx.log(`inspect:${args.tag}`);
                    if (args.do_trade) {
                        ctx.trade.market({ side: "BUY", amount: "0.01" });
                    }
                    return { tag: args.tag, paused: risk.paused, ver: ctx.paramVersion };
                },
            });
            export default VeloStrategy({
                commands: [
                    {
                        name: "spin",
                        execute() { for (;;) {} },
                    },
                    {
                        name: "oom",
                        execute() {
                            const junk = [];
                            for (let i = 0; i < 10_000_000; i++) {
                                junk.push("x".repeat(1024));
                            }
                            return junk.length;
                        },
                    },
                ],
            });
        "#;
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("cmd.ts"), src, Some(ch.clone()), None)
                .await
                .unwrap();
        assert_eq!(runtime.commands().len(), 3);

        // Before start() (warmup): query works, trade throws exact synchronous error even if allow_trades = true!
        let (data, logs) = runtime
            .invoke_command("inspect", BTreeMap::new(), true)
            .await
            .unwrap();
        assert_eq!(
            data,
            json!({"tag": "default-tag", "paused": false, "ver": 1})
        );
        assert_eq!(logs, ["inspect:default-tag"]);

        let err = runtime
            .invoke_command(
                "inspect",
                BTreeMap::from([("do_trade".into(), json!(true))]),
                true,
            )
            .await
            .unwrap_err();
        assert!(
            err.contains("Strategy custom command is read-only until strategy is running with execution enabled"),
            "{err}"
        );
        assert_eq!(ch.borrow().trades, 0);

        // After start(): allow_trades = false still blocks trade synchronously; allow_trades = true submits trade!
        runtime
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap();
        let err = runtime
            .invoke_command(
                "inspect",
                BTreeMap::from([("do_trade".into(), json!(true))]),
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.contains("Strategy custom command is read-only until strategy is running with execution enabled"),
            "{err}"
        );
        assert_eq!(ch.borrow().trades, 0);

        let (data, _) = runtime
            .invoke_command(
                "inspect",
                BTreeMap::from([
                    ("tag".into(), json!("live")),
                    ("do_trade".into(), json!(true)),
                ]),
                true,
            )
            .await
            .unwrap();
        assert_eq!(data["tag"], json!("live"));
        assert_eq!(ch.borrow().trades, 1);

        // Watchdog timeout guard on custom command
        let guard_cfg = RuntimeGuardConfig {
            start_timeout: std::time::Duration::from_secs(2),
            callback_timeout: std::time::Duration::from_millis(80),
            heap_limit_bytes: 32 * 1024 * 1024,
            ..RuntimeGuardConfig::default()
        };
        let (mut guarded_rt, _, _) = StrategyRuntime::new_with_guard(
            Path::new("cmd_spin.ts"),
            src,
            None,
            None,
            Some(guard_cfg),
        )
        .await
        .unwrap();
        let timeout_err = guarded_rt
            .invoke_command("spin", BTreeMap::new(), false)
            .await
            .unwrap_err();
        assert_eq!(guarded_rt.guard_fault(), Some(GuardFault::CallbackTimeout));
        assert!(timeout_err.contains("time limit"), "{timeout_err}");

        // OOM guard on custom command
        let oom_cfg = RuntimeGuardConfig {
            start_timeout: std::time::Duration::from_secs(2),
            callback_timeout: std::time::Duration::from_secs(5),
            heap_limit_bytes: 16 * 1024 * 1024,
            ..RuntimeGuardConfig::default()
        };
        let (mut oom_rt, _, _) = StrategyRuntime::new_with_guard(
            Path::new("cmd_oom.ts"),
            src,
            None,
            None,
            Some(oom_cfg),
        )
        .await
        .unwrap();
        let oom_err = oom_rt
            .invoke_command("oom", BTreeMap::new(), false)
            .await
            .unwrap_err();
        assert!(oom_rt.is_oom(), "expected OOM fault, got {oom_err}");
    }

    #[tokio::test]
    async fn on_param_change_is_readonly_and_clears_pending_state_on_rollback() {
        struct CountingChannel {
            trades: usize,
        }
        impl crate::StrategyHostChannel for CountingChannel {
            fn pending_trade_limit(&self) -> usize {
                8
            }
            fn query(
                &mut self,
                _: velo_command::strategy::StrategyQuery,
            ) -> std::io::Result<velo_command::strategy::StrategyQueryResult> {
                Ok(velo_command::strategy::StrategyQueryResult::Ok {
                    data: json!({"paused": false}),
                })
            }
            fn trade(
                &mut self,
                _: velo_command::strategy::StrategyTrade,
                _: Option<u32>,
            ) -> std::io::Result<u32> {
                self.trades += 1;
                Ok(self.trades as u32)
            }
        }
        let ch = std::rc::Rc::new(std::cell::RefCell::new(CountingChannel { trades: 0 }));
        let src = r#"
            import { VeloStrategy } from '@velo/strategy-sdk';
            export default VeloStrategy({
                params: {
                    levels: { type: "integer", default: 2, min: 1, max: 10 },
                },
                on_param_change(ctx, next) {
                    if (next.levels === 4) {
                        // Even if a JS strategy ignores TypeScript types and calls ctx.trade, it must throw synchronously.
                        (ctx as any).trade.market({ side: "BUY", amount: "0.01" });
                    }
                    ctx.log(`changed:${next.levels}`);
                },
                on_quote(ctx) {
                    ctx.log(`quote:v${ctx.paramVersion}:l${ctx.params.levels}`);
                },
            });
        "#;
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("param_ro.ts"), src, Some(ch.clone()), None)
                .await
                .unwrap();
        runtime
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap();

        let err = runtime
            .update_params(BTreeMap::from([("levels".into(), json!(4))]), Some(1))
            .await
            .unwrap_err();
        assert!(
            err.contains("Strategy on_param_change is read-only and cannot submit trades"),
            "{err}"
        );
        assert_eq!(ch.borrow().trades, 0, "no trade may be emitted");
        assert_eq!(runtime.param_version(), 1);
        assert_eq!(runtime.params()["levels"], json!(2));

        // Strategy stays healthy and subsequent valid param updates + quotes work cleanly.
        let (ver, params, logs) = runtime
            .update_params(BTreeMap::from([("levels".into(), json!(5))]), Some(1))
            .await
            .unwrap();
        assert_eq!(ver, 2);
        assert_eq!(params["levels"], json!(5));
        assert_eq!(logs, ["changed:5"]);
    }

    #[tokio::test]
    async fn on_smart_order_event_normalizes_large_u64_fields_for_json_stringify_and_algos_parity()
    {
        use nautilus_model::identifiers::StrategyId;

        use velo_command::{
            protocol::SmartOrderSummary,
            strategy::{SmartOrderEvent, StrategyExecutionEvent},
        };

        let large_seed: u64 = (1u64 << 53) + 987_654_321_012;
        let large_deadline: u64 = (1u64 << 53) + 555_555;
        let summary: SmartOrderSummary = serde_json::from_value(json!({
            "parent_id": "so-default-chase-1",
            "kind": "chase",
            "account_id": "HYPERLIQUID-001",
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "side": "BUY",
            "reduce_only": false,
            "status": "active",
            "total_qty": "0.02",
            "filled_qty": "0",
            "remaining_qty": "0.02",
            "slice_index": 0,
            "price_bound": "50000",
            "deadline_ms": large_deadline,
            "active_child_id": "VELO-ALGO-so-default-chase-1-0-0",
            "seed": large_seed,
            "owner_epoch": 1,
            "run_epoch": 1,
            "owner_strategy_id": "VELO-STRAT-bigint-test",
            "created_at_ms": 1_700_000_000_000u64,
            "updated_at_ms": 1_700_000_000_500u64
        }))
        .unwrap();

        struct AlgosChannel {
            summary: SmartOrderSummary,
        }
        impl crate::StrategyHostChannel for AlgosChannel {
            fn pending_trade_limit(&self) -> usize {
                8
            }
            fn query(
                &mut self,
                query: velo_command::strategy::StrategyQuery,
            ) -> std::io::Result<velo_command::strategy::StrategyQueryResult> {
                match query {
                    velo_command::strategy::StrategyQuery::Algos { .. } => {
                        let mut val = serde_json::to_value(vec![self.summary.clone()]).unwrap();
                        normalize_unsafe_integers(&mut val);
                        Ok(velo_command::strategy::StrategyQueryResult::Ok { data: val })
                    }
                    _ => Ok(velo_command::strategy::StrategyQueryResult::Ok { data: json!({}) }),
                }
            }
            fn trade(
                &mut self,
                _: velo_command::strategy::StrategyTrade,
                _: Option<u32>,
            ) -> std::io::Result<u32> {
                Ok(1)
            }
        }

        let ch = std::rc::Rc::new(std::cell::RefCell::new(AlgosChannel {
            summary: summary.clone(),
        }));
        let src = r#"
            import { VeloStrategy } from '@velo/strategy-sdk';
            export default VeloStrategy({
                on_smart_order_event(ctx, event) {
                    if (typeof event.parent.seed === "bigint") {
                        throw new Error("event.parent.seed must not be a BigInt");
                    }
                    if (typeof event.parent.deadline_ms === "bigint") {
                        throw new Error("event.parent.deadline_ms must not be a BigInt");
                    }
                    const fullJson = JSON.stringify(event);
                    const parentJson = JSON.stringify(event.parent);
                    const algos = ctx.query.algos();
                    if (algos.length !== 1) {
                        throw new Error(`expected 1 algo, got ${algos.length}`);
                    }
                    if (event.parent.seed !== algos[0].seed) {
                        throw new Error(`seed mismatch: event=${typeof event.parent.seed}:${event.parent.seed} vs algo=${typeof algos[0].seed}:${algos[0].seed}`);
                    }
                    if (event.parent.deadline_ms !== algos[0].deadline_ms) {
                        throw new Error(`deadline mismatch: ${event.parent.deadline_ms} vs ${algos[0].deadline_ms}`);
                    }
                    if (event.parent.created_at_ms !== algos[0].created_at_ms) {
                        throw new Error(`created_at_ms mismatch`);
                    }
                    ctx.log(`ok:seed_type=${typeof event.parent.seed}:full_len=${fullJson.length}:parent_len=${parentJson.length}`);
                },
            });
        "#;
        let (mut runtime, _, _) =
            StrategyRuntime::new(Path::new("so_bigint.ts"), src, Some(ch), None)
                .await
                .unwrap();
        runtime
            .start_with_params(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
                BTreeMap::new(),
            )
            .await
            .unwrap();

        let event = StrategyExecutionEvent::SmartOrderUpdated(Box::new(SmartOrderEvent {
            strategy_id: StrategyId::from("VELO-STRAT-bigint-test"),
            instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            parent: summary,
        }));
        let logs = runtime.invoke_execution(&event).await.unwrap();
        assert_eq!(logs.len(), 1, "logs={logs:?}");
        assert!(
            logs[0].starts_with("ok:seed_type=string:"),
            "unexpected log: {logs:?}"
        );
    }

    #[tokio::test]
    async fn omitted_query_target_does_not_resolve_a_role_named_undefined() {
        let mut session = Session::all("BTC-USD-PERP.HYPERLIQUID".into());
        session.roles = vec![("undefined".into(), 0)];
        let (mut runtime, _, _) = StrategyRuntime::new(
            Path::new("query.ts"),
            r#"export default { on_start(ctx) {
                try {ctx.query.quote()} catch (e) {ctx.log(e.code)}
            }}"#,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            runtime
                .start_session(session, None, BTreeMap::new(), vec![], BTreeMap::new())
                .await
                .unwrap(),
            ["unknown_instrument"]
        );
    }

    #[tokio::test]
    async fn role_trades_and_same_timeframe_indicators_are_instrument_scoped() {
        use crate::channel::StrategyHostChannel;
        use std::{cell::RefCell, io};
        #[derive(Default)]
        struct Trades(Vec<StrategyTrade>);
        impl StrategyHostChannel for Trades {
            fn pending_trade_limit(&self) -> usize {
                32
            }
            fn query(&mut self, _: StrategyQuery) -> io::Result<StrategyQueryResult> {
                panic!()
            }
            fn trade(&mut self, t: StrategyTrade, _: Option<u32>) -> io::Result<u32> {
                self.0.push(t);
                Ok(self.0.len() as u32)
            }
        }
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut session = Session::all(btc);
        session.instrument_table.push(eth);
        session.roles = vec![("leader".into(), 0), ("target".into(), 1)];
        session.tradable_indices = vec![1];
        session.subscriptions.push(session.subscriptions[0]);
        let trades = Rc::new(RefCell::new(Trades::default()));
        let source = r#"
 import {Indicators} from "@velo/strategy-sdk";
 export default {
 indicators:{
 left:Indicators.ema({period:2,input:"bar",instrument:"leader",timeframe:"1m"}),
 right:Indicators.ema({period:2,input:"bar",instrument:"target",timeframe:"1m"}),
 },
 on_start(ctx){
 let denied=0;const rejected=()=>{if(++denied===18)ctx.log("18 denied");};
 for(const opt of [undefined,null,{}, {instrument:null},{instrument:undefined},{instrument:""},{instrument:"leader"},{instrument:"unknown"},{instrument:"target",instrument_id:"x"}])
 ctx.trade.close(opt).catch(rejected);
 for(const opt of [undefined,null,{}, {instrument:"*"},{instrument:null},{all_owned:null},{all_owned:false},{instrument:"target",all_owned:true}])
 ctx.trade.cancelAll(opt).catch(rejected);
 ctx.trade.batch({instrument:"target",orders:[{kind:"market",instrument:"leader",side:"BUY",amount:"1"}]}).catch(rejected);
 ctx.trade.close({instrument:"target"});
 ctx.trade.cancelAll({all_owned:true});
 },
 on_bar(ctx){ctx.log(JSON.stringify([ctx.indicators.left.read()?.value,ctx.indicators.right.read()?.value]));}
 }"#;
        let (mut rt, _, _) =
            StrategyRuntime::new(Path::new("pair.ts"), source, Some(trades.clone()), None)
                .await
                .unwrap();
        let bt: BarType = "BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL".into();
        let et: BarType = "ETH-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL".into();
        let map = BTreeMap::from([(format!("{btc}/1m"), bt), (format!("{eth}/1m"), et)]);
        let logs = rt
            .start_session(session, None, map, vec![bt, et], BTreeMap::new())
            .await
            .unwrap();
        assert_eq!(logs, ["18 denied"]);
        assert_eq!(
            trades.borrow().0,
            [
                StrategyTrade::Close {
                    instrument_id: eth,
                    amount: None
                },
                StrategyTrade::CancelAllOwned {}
            ]
        );
        for (ty, minute, expected) in [
            (bt, 1, "[null,null]"),
            (et, 1, "[null,null]"),
            (bt, 2, "[100,null]"),
            (et, 2, "[100,200]"),
            (bt, 4, "[null,200]"),
            (bt, 5, "[100,200]"),
        ] {
            let ts = (minute as u64 * 60_000_000_000).into();
            let p = Price::from(if ty == bt { "100" } else { "200" });
            let bar = Bar::new(ty, p, p, p, p, Quantity::from("1"), ts, ts);
            assert_eq!(
                rt.invoke_market(MarketEvent::Bar(&bar)).await.unwrap(),
                [expected]
            );
        }
    }

    #[tokio::test]
    async fn cancel_all_has_no_implicit_single_instrument_scope() {
        let (mut rt,_,_)=StrategyRuntime::new(Path::new("single.ts"),r#"
 export default{on_start(ctx){
 for(const o of [undefined,null,{},{instrument:"*"},{instrument:null},{all_owned:false},{instrument:"BTC-USD-PERP.HYPERLIQUID",all_owned:true}]){
 ctx.trade.cancelAll(o).catch(e=>ctx.log(e.message.includes("unavailable")?"sent":"denied"));
 }
 }}"#,None,None).await.unwrap();
        assert_eq!(
            rt.start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new()
            )
            .await
            .unwrap(),
            vec!["denied"; 7]
        );
    }

    #[tokio::test]
    async fn indicator_aliases_must_be_unique_and_unambiguous() {
        let duplicate = r#"export default { indicators: {x:{kind:"ema",input:"quote",period:2}, "x":{kind:"ema",input:"quote",period:3}} }"#;
        assert!(
            StrategyRuntime::new(Path::new("dup.ts"), duplicate, None, None)
                .await
                .is_err()
        );
        let (mut rt, _, _) = StrategyRuntime::new(
            Path::new("ambiguous.ts"),
            r#"export default{indicators:{x:{kind:"ema",input:"quote",period:2}}}"#,
            None,
            None,
        )
        .await
        .unwrap();
        let mut s = Session::all(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"));
        s.roles = vec![("target".into(), 0)];
        assert!(
            rt.start_session(s, None, BTreeMap::new(), vec![], BTreeMap::new())
                .await
                .is_err()
        );
    }
}
