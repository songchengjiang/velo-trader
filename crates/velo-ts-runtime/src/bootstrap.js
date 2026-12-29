(() => {
  "use strict";

  const { runMicrotasks, ops } = globalThis.Deno.core;
  delete globalThis.Deno;
  delete globalThis.__bootstrap;
  delete globalThis.console;
  delete globalThis.__infra;
  delete globalThis.queueMicrotask;

  // Page-backed buffers bypass ArrayBuffer::Allocator. No shared/Wasm
  // objects enter this realm via the loader or ops. Remove the constructors
  // and replace BOTH references to the native ArrayBuffer constructor.
  delete globalThis.WebAssembly?.Memory.prototype.grow;
  delete globalThis.WebAssembly?.Memory;
  delete globalThis.WebAssembly;
  delete globalThis.SharedArrayBuffer;
  delete globalThis.Atomics;
  delete globalThis.ShadowRealm;
  const NativeBuffer = globalThis.ArrayBuffer;
  const construct = Reflect.construct;
  const FixedArrayBuffer = function ArrayBuffer(length, options = undefined) {
    if (!new.target || options?.maxByteLength !== undefined) {
      throw new ErrorType("Only fixed ArrayBuffer(length) is available");
    }
    // Never pass options to V8 or read a potentially stateful getter twice.
    return construct(NativeBuffer, [length], new.target);
  };
  FixedArrayBuffer.prototype = NativeBuffer.prototype;
  NativeBuffer.prototype.constructor = FixedArrayBuffer;
  delete NativeBuffer.prototype.resize;
  for (const key of ["isView", Symbol.species]) {
    Object.defineProperty(FixedArrayBuffer, key, Object.getOwnPropertyDescriptor(NativeBuffer, key));
  }
  globalThis.ArrayBuffer = FixedArrayBuffer;

  const { create, freeze, keys, setPrototypeOf, hasOwn } = Object;
  const { apply } = Reflect;
  const isArray = Array.isArray;
  const arrayIncludes = Array.prototype.includes;
  const arrayPush = Array.prototype.push;
  const { defineProperty } = Object;
  const descriptor = Object.getOwnPropertyDescriptor;
  const charCode = String.prototype.charCodeAt;
  const emptyLogs = freeze(setPrototypeOf([], null));
  const stringTrim = String.prototype.trim;
  const stringSlice = String.prototype.slice;
  const stringify = JSON.stringify;
  const isFiniteNumber = Number.isFinite;
  const isSafeInteger = Number.isSafeInteger;
  const integerString = String;
  const ErrorType = TypeError;
  const StrategyError = Error;

  if (globalThis.__veloHistorical) {
    delete globalThis.__veloHistorical;
    const NativeDate = Date;
    class DeterminismError extends StrategyError {
      constructor() {
        super("Wall clock unavailable in backtests. Use event.ts_event or now_ms");
        this.name = "DeterminismError";
      }
    }
    function HistoricalDate(...args) {
      if (!new.target || args.length === 0) throw new DeterminismError();
      return construct(NativeDate, args, new.target);
    }
    HistoricalDate.prototype = NativeDate.prototype;
    NativeDate.prototype.constructor = HistoricalDate;
    HistoricalDate.now = () => { throw new DeterminismError(); };
    HistoricalDate.UTC = NativeDate.UTC;
    HistoricalDate.parse = NativeDate.parse;
    globalThis.Date = HistoricalDate;
  }

  // Each test harness needs independent routing, parameter and frame state.
  // Production builds create exactly one dispatcher factory per isolate.
  return ops.op_test_init ? createDispatcher : createDispatcher(ops);
  function createDispatcher(ops) {
  const {
    op_strategy_query: queryOp,
    op_strategy_trade_bin: tradeBinOp,
    op_strategy_book: bookOp,
    op_strategy_indicator_read: indicatorReadOp,
  } = ops;
  // Allocate once, before the strategy. Capture intrinsics so writing the
  // checked frame cannot call strategy code or expose the shared scratch buffer.
  const frameCapacity = 64 * 1024;
  const Bytes = Uint8Array;
  const tradeBuf = new Bytes(frameCapacity);
  const backing = tradeBuf.buffer;
  const tradeView = new DataView(backing);
  const put16 = tradeView.setUint16.bind(tradeView);
  const put32 = tradeView.setUint32.bind(tradeView);
  const floor = Math.floor;
  const codePointAt = Function.prototype.call.bind(String.prototype.codePointAt);

  function utf8Length(str) {
    let bytes = 0;
    for (let i = 0; i < str.length; i++) {
      const cp = codePointAt(str, i);
      if (cp >= 0xd800 && cp <= 0xdfff) throw new ErrorType("Unpaired UTF-16 surrogate");
      bytes += cp < 0x80 ? 1 : cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4;
      if (bytes > 0xffff) throw new ErrorType("Trade string exceeds u16 UTF-8 length");
      if (cp >= 0x10000) i++;
    }
    return bytes;
  }

  function writeUtf8(str, offset) {
    for (let i = 0; i < str.length; i++) {
      const cp = codePointAt(str, i);
      if (cp < 0x80) {
        tradeBuf[offset++] = cp;
        continue;
      }
      if (cp < 0x800) {
        tradeBuf[offset++] = 0xc0 | (cp >> 6);
      } else {
        if (cp < 0x10000) {
          tradeBuf[offset++] = 0xe0 | (cp >> 12);
        } else {
          i++;
          tradeBuf[offset++] = 0xf0 | (cp >> 18);
          tradeBuf[offset++] = 0x80 | ((cp >> 12) & 63);
        }
        tradeBuf[offset++] = 0x80 | ((cp >> 6) & 63);
      }
      tradeBuf[offset++] = 0x80 | (cp & 63);
    }
  }

  // Build a per-call list of primitive fields. Getters (even nested trades)
  // can run during preflight, never between checking and writing a field.
  class TradeFrame {
    fields = setPrototypeOf([], null);
    size = 0;
    cloid;

    constructor(tag, idx, cloid) {
      this.cloid = cloid;
      this.u8(tag);
      this.u16(idx);
      this.str(cloid);
    }

    add(width, value) {
      this.size += width;
      if (this.size > frameCapacity) throw new ErrorType("Trade frame exceeds 64 KiB");
      this.fields[this.fields.length] = width;
      this.fields[this.fields.length] = value;
    }

    u8(v) { this.add(1, v); }
    u16(v) {
      if (!isSafeInteger(v) || v < 0 || v > 0xffff) throw new ErrorType("Invalid trade u16");
      this.add(2, v);
    }
    u32(v) {
      if (!isSafeInteger(v) || v < 0 || v > 0xffffffff) throw new ErrorType("Invalid trade u32");
      this.add(4, v);
    }
    u64(v) {
      if (!isSafeInteger(v) || v < 0) throw new ErrorType("Invalid trade u64");
      this.add(8, v);
    }
    str(v) {
      const str = isFiniteNumber(v) ? integerString(v) : v;
      if (typeof str !== "string") throw new ErrorType("Expected string or finite number");
      const bytes = utf8Length(str);
      this.u16(bytes);
      this.add(bytes, str);
    }
    optStr(v) {
      if (v === undefined || v === null) {
        this.u8(0);
      } else {
        this.u8(1);
        this.str(v);
      }
    }

    submit() {
      let offset = 0;
      for (let i = 0; i < this.fields.length; i += 2) {
        const width = this.fields[i];
        const value = this.fields[i + 1];
        if (typeof value === "string") writeUtf8(value, offset);
        else if (width === 1) tradeBuf[offset] = value;
        else if (width === 2) put16(offset, value, true);
        else {
          put32(offset, value, true);
          if (width === 8) put32(offset + 4, floor(value / 4294967296), true);
        }
        offset += width;
      }
      // Use a view, never subarray (which can invoke Symbol.species).
      tradeBinOp(new Bytes(backing, 0, this.size));
      return this.cloid;
    }
  }

  function encSide(side) {
    if (side === "BUY" || side === "buy") return 1;
    if (side === "SELL" || side === "sell") return 2;
    throw new ErrorType(`Invalid order side: ${String(side)}`);
  }
  function encTif(tif) {
    if (tif === undefined || tif === null) return 0;
    if (tif === "gtc" || tif === "GTC") return 1;
    if (tif === "ioc" || tif === "IOC") return 2;
    if (tif === "alo" || tif === "ALO") return 3;
    throw new ErrorType(`Invalid tif: ${String(tif)}`);
  }

  // Mirror velo_command::binding::is_canonical_instrument_id, including absent markets.
  const canonicalIdRe = /^[A-Za-z0-9_:]+-USD-PERP\.HYPERLIQUID$/;
  const regexpExec = RegExp.prototype.exec;
  function checkRoleName(name) {
    if (typeof name !== "string" || name.length === 0 || apply(regexpExec, canonicalIdRe, [name]) !== null) {
      throw new ErrorType("Invalid or reserved strategy role name");
    }
  }

  let routing;
  let runTag = "1";
  let tradeSeq = 0;

  function configureRouting(session) {
    const table = freeze(session.instrument_table);
    const idToIdx = create(null);
    const roles = create(null);
    const roleIdx = create(null);
    for (let i = 0; i < table.length; i++) {
      idToIdx[table[i]] = i;
    }
    for (let i = 0; i < session.roles.length; i++) {
      const name = session.roles[i][0];
      checkRoleName(name);
      const index = session.roles[i][1];
      roles[name] = table[index];
      roleIdx[name] = index;
    }
    const trade = create(null);
    for (let i = 0; i < session.tradable_indices.length; i++) {
      trade[table[session.tradable_indices[i]]] = true;
    }
    const subscriptions = create(null);
    for (let i = 0; i < table.length; i++) {
      subscriptions[table[i]] = freeze(session.subscriptions[i]);
    }
    const sid = typeof session.session_id === "bigint"
      ? Number(session.session_id & 0xffffffffn)
      : (session.session_id >>> 0);
    runTag = (sid >>> 0).toString(36);
    tradeSeq = 0;
    routing = freeze({
      table,
      idToIdx: freeze(idToIdx),
      roles: freeze(roles),
      roleIdx: freeze(roleIdx),
      trade: freeze(trade),
      subscriptions: freeze(subscriptions),
      single: session.roles.length === 0 && table.length === 1,
    });
  }

  function resolveInstrumentIdx(name, trading, required = false) {
    if (!routing) throw new ErrorType("Unbound session");
    if (name === undefined) {
      if (required || !routing.single) {
        throw new ErrorType("An explicit instrument is required");
      }
      if (trading && !routing.trade[routing.table[0]]) {
        throw commandError({ code: "unauthorized_instrument", message: "Unknown or read-only instrument" });
      }
      return 0;
    }
    if (typeof name !== "string" || name === "*") {
      throw commandError({ code: "unknown_instrument", message: "Unknown or read-only instrument" });
    }
    let idx = routing.roleIdx[name];
    if (idx === undefined) idx = routing.idToIdx[name];
    if (idx === undefined) {
      throw commandError({ code: "unknown_instrument", message: "Unknown or read-only instrument" });
    }
    if (trading && !routing.trade[routing.table[idx]]) {
      throw commandError({ code: "unauthorized_instrument", message: "Unknown or read-only instrument" });
    }
    return idx;
  }

  function resolveTargetIdx(options, trading, required = false) {
    if (options === undefined) return resolveInstrumentIdx(undefined, trading, required);
    const explicit = hasOwn(options, "instrument");
    if (!explicit && "instrument" in options) {
      throw new ErrorType("Inherited instrument is invalid");
    }
    return resolveInstrumentIdx(explicit ? options.instrument : undefined, trading, required);
  }

  const executionHooks = freeze({
    __proto__: null,
    OrderAccepted: "on_order_event",
    OrderCanceled: "on_order_event",
    OrderCancelDenied: "on_order_event",
    OrderCancelRejected: "on_order_event",
    OrderDenied: "on_order_event",
    OrderExpired: "on_order_event",
    OrderFilled: "on_order_event",
    OrderModifyDenied: "on_order_event",
    OrderModifyRejected: "on_order_event",
    OrderRejected: "on_order_event",
    OrderTriggered: "on_order_event",
    OrderUpdated: "on_order_event",
    PositionOpened: "on_position_event",
    PositionChanged: "on_position_event",
    PositionClosed: "on_position_event",
  });
  const names = [
    "on_start",
    "on_param_change",
    "on_quote",
    "on_trade",
    "on_book_deltas",
    "on_bar",
    "on_timer",
    "on_mark_funding",
    "on_order_event",
    "on_position_event",
    "on_stop",
  ];
  const paramSpecFields = ["type", "default", "min", "max", "unit", "enum", "description"];
  const paramChangeReadOnlyTradeMessage =
    "Strategy on_param_change is read-only and cannot submit trades";
  function makeReadOnlyTrade(message) {
    const deny = () => {
      throw new StrategyError(message);
    };
    return freeze({
      market: deny,
      limit: deny,
      stop: deny,
      take: deny,
      batch: deny,
      amend: deny,
      batchModify: deny,
      cancel: deny,
      batchCancel: deny,
      cancelAll: deny,
      close: deny,
    });
  }
  const paramChangeReadOnlyTrade = makeReadOnlyTrade(paramChangeReadOnlyTradeMessage);
  const maxLogLines = 16;
  const maxLogLength = 512;

  // Trade fields can be getters that submit nested trades. Return the checked
  // primitive so flags, sizing and encoding never need a second property read.
  function validateInteger(value, label) {
    if (value !== undefined && value !== null && (!isSafeInteger(value) || value < 0)) {
      throw new ErrorType(`Strategy ${label} must be a non-negative safe integer`);
    }
    return value;
  }

  function validateDecimalInput(value, label, required = false) {
    if (value === undefined || value === null) {
      if (required) throw new ErrorType(`Strategy trade ${label} is required`);
    } else if (typeof value !== "string" && !isFiniteNumber(value)) {
      throw new ErrorType(`Invalid strategy trade ${label}`);
    }
    return value;
  }

  function commandError(error) {
    const failure = new StrategyError(error.message);
    failure.code = error.code;
    return failure;
  }

  function synchronous(result, label) {
    if (result !== undefined && result !== null && typeof result.then === "function") {
      throw new ErrorType(`${label} must complete synchronously`);
    }
    return result;
  }

  function requireObject(value, label) {
    if (value === null || typeof value !== "object" || isArray(value)) {
      throw new ErrorType(`${label} must be an object`);
    }
  }

  function freezeNullRecord(source) {
    const out = create(null);
    if (source !== undefined && source !== null) {
      const ks = keys(source);
      for (let i = 0; i < ks.length; i++) {
        const k = ks[i];
        out[k] = source[k];
      }
    }
    return freeze(out);
  }

  function validateParamPrimitive(value, label) {
    if (typeof value === "number") {
      if (!isFiniteNumber(value)) throw new ErrorType(`${label} must be a finite number`);
      return value;
    }
    if (typeof value === "string" || typeof value === "boolean") return value;
    throw new ErrorType(`${label} must be a finite number, boolean, or string`);
  }

  function prepareParams(declarations) {
    const out = create(null);
    if (declarations === undefined) return out;
    requireObject(declarations, "Strategy params");
    const paramNames = keys(declarations);
    for (let i = 0; i < paramNames.length; i++) {
      const paramName = paramNames[i];
      const spec = declarations[paramName];
      const label = `Strategy param '${paramName}'`;
      requireObject(spec, label);
      const specKeys = keys(spec);
      for (let j = 0; j < specKeys.length; j++) {
        const field = specKeys[j];
        if (!apply(arrayIncludes, paramSpecFields, [field])) {
          throw new ErrorType(`Unknown field '${field}' in ${label}`);
        }
      }
      if (typeof spec.type !== "string") throw new ErrorType(`${label} type must be a string`);
      if (spec.default === undefined) throw new ErrorType(`${label} requires a default value`);
      const clean = create(null);
      clean.type = spec.type;
      clean.default = validateParamPrimitive(spec.default, `${label} default`);
      if (spec.min !== undefined) clean.min = validateParamPrimitive(spec.min, `${label} min`);
      if (spec.max !== undefined) clean.max = validateParamPrimitive(spec.max, `${label} max`);
      if (spec.unit !== undefined) {
        if (typeof spec.unit !== "string") throw new ErrorType(`${label} unit must be a string`);
        clean.unit = spec.unit;
      }
      if (spec.description !== undefined) {
        if (typeof spec.description !== "string") {
          throw new ErrorType(`${label} description must be a string`);
        }
        clean.description = spec.description;
      }
      if (spec.enum !== undefined) {
        if (!isArray(spec.enum) || spec.enum.length === 0) {
          throw new ErrorType(`${label} enum must be a non-empty array`);
        }
        const allowed = setPrototypeOf([], null);
        for (let j = 0; j < spec.enum.length; j++) {
          apply(arrayPush, allowed, [validateParamPrimitive(spec.enum[j], `${label} enum[${j}]`)]);
        }
        clean.enum = allowed;
      }
      out[paramName] = clean;
    }
    return out;
  }

  function prepareIndicators(declarations, strategyRoles) {
    const subscriptions = {
      roles: strategyRoles === undefined ? setPrototypeOf([], null) : strategyRoles,
      indicator_inputs: create(null),
      inputs: { quote: false, trade: false, book_deltas: false, bar: false, mark_funding: false, timer_ms: null },
      timeframes: setPrototypeOf([], null),
    };
    const native = create(null);
    const custom = setPrototypeOf([], null);
    const reads = create(null);
    const updates = create(null);
    const customWarmed = create(null);
    const inputTypes = ["quote", "trade", "book_deltas", "bar"];

    function registerInput(type, timeframe, label) {
      if (!apply(arrayIncludes, inputTypes, [type])) {
        throw new ErrorType(`${label} has an invalid market input`);
      }
      if (timeframe === undefined) {
        subscriptions.inputs[type] = true;
      } else {
        if (type !== "bar" || typeof timeframe !== "string" || timeframe.length < 2 || timeframe.length > 3) {
          throw new ErrorType(`${label} requires a valid bar timeframe`);
        }
        if (!apply(arrayIncludes, subscriptions.timeframes, [timeframe])) {
          if (subscriptions.timeframes.length === 14) {
            throw new ErrorType("Strategy indicators may use at most 14 explicit timeframes");
          }
          apply(arrayPush, subscriptions.timeframes, [timeframe]);
        }
      }
    }

    if (declarations !== undefined) {
      requireObject(declarations, "Strategy indicators");
      const aliases = keys(declarations);
      for (let i = 0; i < aliases.length; i++) {
        const alias = aliases[i];
        if (!alias) throw new ErrorType("Empty indicator alias");
        const declaration = declarations[alias];
        const label = `Indicator '${alias}'`;
        requireObject(declaration, label);
        const sources = (subscriptions.indicator_inputs[alias] = setPrototypeOf([], null));
        const recordSource = (inputObj, type, timeframe) => {
          if (inputObj.instrument !== undefined) {
            apply(arrayPush, sources, [
              { role: inputObj.instrument, input: timeframe === undefined ? type : "bar:" + timeframe },
            ]);
          } else if (strategyRoles !== undefined) {
            throw new ErrorType("Role indicators require an explicit instrument");
          }
        };
        const kind = declaration.kind;
        if (kind === "custom") {
          const { inputs, create: factory } = declaration;
          requireObject(inputs, `${label} inputs`);
          if (typeof factory !== "function") throw new ErrorType(`${label} create must be a function`);
          const inputNames = keys(inputs);
          if (inputNames.length === 0) throw new ErrorType(`${label} requires a market input`);
          const bindings = setPrototypeOf([], null);
          for (let j = 0; j < inputNames.length; j++) {
            const name = inputNames[j];
            const input = inputs[name];
            requireObject(input, `${label} input '${name}'`);
            const { type, timeframe } = input;
            recordSource(input, type, timeframe);
            registerInput(type, timeframe, `${label} input '${name}'`);
            apply(arrayPush, bindings, [{ name, type, timeframe, input }]);
          }
          apply(arrayPush, custom, [{ alias, label, factory, bindings }]);
        } else {
          const config = create(null);
          config.kind = kind;
          const fields = keys(declaration);
          for (let j = 0; j < fields.length; j++) {
            const field = fields[j];
            if (field !== "kind") config[field] = declaration[field];
          }
          if (typeof kind !== "string") throw new ErrorType(`${label} kind must be a string`);
          recordSource(config, config.input, config.timeframe);
          registerInput(config.input, config.timeframe, label);
          native[alias] = config;
          reads[alias] = freeze({
            read: () => {
              const result = indicatorReadOp(alias);
              return result === null ? undefined : result;
            },
          });
        }
      }
    }

    function bind(startup) {
      for (let i = 0; i < custom.length; i++) {
        const { alias, label, factory, bindings } = custom[i];
        let instance = synchronous(apply(factory, undefined, []), `${label} create`);
        requireObject(instance, `${label} instance`);
        let updateFn = instance.update;
        if (typeof updateFn !== "function") throw new ErrorType(`${label} update must be a function`);
        let latest;
        const reset = () => {
          latest = undefined;
          delete customWarmed[alias];
          instance = synchronous(apply(factory, undefined, []), label);
          updateFn = instance.update;
        };
        reads[alias] = freeze({ read: () => latest });
        const applyInput = (name, event) => {
          const result = synchronous(apply(updateFn, instance, [name, event]), `${label} update`);
          if (result !== undefined) {
            latest = result;
            customWarmed[alias] = true;
          }
        };
        for (let j = 0; j < bindings.length; j++) {
          const { name, type, timeframe, input } = bindings[j];
          const idx = resolveTargetIdx(input, false);
          const id = routing.table[idx];
          if (!routing.subscriptions[id][type]) throw new ErrorType("Unsubscribed indicator source");
          const hook = `on_${type}`;
          let barType;
          if (type === "bar") {
            barType =
              timeframe === undefined
                ? startup.bar_type
                : startup.indicator_bars[id + "/" + timeframe] ?? startup.indicator_bars[timeframe];
            if (typeof barType === "string" && !barType.startsWith(id + "-")) {
              throw new ErrorType("Wrong bar instrument");
            }
            if (typeof barType !== "string") {
              throw new ErrorType(`${label} input '${name}' has no candle subscription`);
            }
          }
          if (updates[hook] === undefined) updates[hook] = setPrototypeOf([], null);
          apply(arrayPush, updates[hook], [{ id, barType, name, applyInput, reset }]);
        }
      }
      freeze(reads);
    }

    function update(hook, event) {
      const matching = updates[hook];
      if (matching === undefined) return;
      for (let i = 0; i < matching.length; i++) {
        const { id, barType, name, applyInput } = matching[i];
        if (barType === undefined ? id === event.instrument_id : barType === event.bar_type) {
          applyInput(name, event);
        }
      }
    }

    function invalidate(id, source) {
      const bar = typeof source === "object" ? source.bar : undefined;
      const matching = updates["on_" + (bar === undefined ? source : "bar")];
      if (!matching) return;
      for (let i = 0; i < matching.length; i++) {
        const slot = matching[i];
        if (slot.id === id && slot.barType === bar) slot.reset();
      }
    }
    function warmedCustom() {
      return keys(customWarmed);
    }
    return { subscriptions, native, reads, bind, update, invalidate, warmedCustom, hasCustom: custom.length > 0 };
  }

  return function prepare(namespace, _maxPendingTrades, minLogLevel = 1, sendLogs = false) {
    const strategy = namespace.default;
    if (strategy === null || typeof strategy !== "object") {
      throw new ErrorType("Strategy must default-export an object");
    }

    if (strategy.bindings !== undefined) {
      throw new ErrorType("Use roles to declare instruments");
    }
    const strategyRoles = strategy.roles;
    if (strategyRoles !== undefined) {
      if (!isArray(strategyRoles) || strategyRoles.length === 0) {
        throw new ErrorType("Strategy roles must be a nonempty array");
      }
      for (let i = 0; i < strategyRoles.length; i++) {
        requireObject(strategyRoles[i], `Strategy roles[${i}]`);
        checkRoleName(strategyRoles[i].name);
      }
    }

    const hooks = create(null);
    for (let i = 0; i < names.length; i++) {
      const name = names[i];
      const hook = strategy[name];
      if (hook !== undefined && typeof hook !== "function") {
        throw new ErrorType(`Strategy ${name} must be a function`);
      }
      hooks[name] = hook;
    }

    let timerMs = null;
    if (strategy.timer_ms !== undefined) {
      if (!isSafeInteger(strategy.timer_ms) || strategy.timer_ms < 1) {
        throw new ErrorType("Strategy timer_ms must be a positive safe integer");
      }
      timerMs = strategy.timer_ms;
    }

    const indicators = prepareIndicators(strategy.indicators, strategyRoles);
    if (strategy.conflate_quotes !== undefined && typeof strategy.conflate_quotes !== "boolean") {
      throw new ErrorType("Strategy conflate_quotes must be a boolean");
    }
    indicators.subscriptions.conflate_quotes = strategy.conflate_quotes === true;
    const paramSpecs = prepareParams(strategy.params);
    let mainBarType;

    let liveParams = freeze(create(null));
    let liveParamVersion = 1;
    let pendingParams;
    let pendingParamVersion;
    let logs;

    // Bound both scanning and UTF-8 JSON size. Never stringify user objects,
    // invoke getters, or inherit a user-defined toJSON.
    function clean(s, limit, budget) {
      let out = "";
      for (let i = 0; i < limit && i < s.length; i++) {
        const c = apply(charCode, s, [i]);
        if (c < 32 || (c >= 127 && c < 160)) continue;
        if (c >= 0xd800 && c <= 0xdfff) {
          const next = apply(charCode, s, [i+1]);
          if (c >= 0xdc00 || !(next >= 0xdc00 && next <= 0xdfff) || i+1 >= limit) continue;
          if ((budget -= 4) < 0) break;
          out += s[i] + s[++i];
        } else {
          if ((budget -= c === 34 || c === 92 ? 2 : c < 128 ? 1 : c < 2048 ? 2 : 3) < 0) break;
          out += s[i];
        }
      }
      return out;
    }
    function bytes(s) {
      let size = 0;
      for (let i = 0; i < s.length; i++) {
        const c = apply(charCode, s, [i]);
        if (c >= 0xd800 && c <= 0xdbff) { size += 4; i++; }
        else size += c < 128 ? 1 : c < 2048 ? 2 : 3;
      }
      return size;
    }
    const levels = ["debug","info","warn","error"];
    let writing = false;
    let logCount = 0;
    const writer = level => (message, fields) => {
      if (level < minLogLevel) return;
      emitLog(level, message, fields);
    };
    function emitLog(level, message, fields) {
      if (!active || writing || logCount >= maxLogLines) return;
      if (typeof message !== "string") throw new ErrorType("ctx.log requires a string");
      logCount++;
      writing = true;
      try {
        const msg = clean(message, maxLogLength, 880);
        if (sendLogs) {
          const row = create(null);
          row.level = levels[level];
          row.hook = currentHookName === "__update_params" ? "on_param_change" : currentHookName;
          row.msg = msg;
          if (fields !== null && typeof fields === "object") {
            const data = create(null);
            let scanned = 0;
            let remaining = 1024 - bytes(stringify(row)) - 12;
            try {
              if (!isArray(fields)) for (const key in fields) {
                if (++scanned > 8) break;
                if (key.length > 32 || clean(key,32,128) !== key) continue;
                const d = descriptor(fields, key);
                if (!d || !hasOwn(d, "value")) continue;
                const v = d.value;
                if (typeof v === "string") data[key] = clean(v,128,512);
                else if (v === null || typeof v === "boolean" || isFiniteNumber(v)) data[key] = v;
                else continue;
                remaining -= bytes(stringify(key)) + bytes(stringify(data[key])) + 2;
                if (remaining < 0) { delete data[key]; break; }
                row.fields = data;
              }
            } catch { /* ignore inaccessible descriptors */ }
          }
          if (!ops.op_strategy_log(stringify(row))) return;
        }
        logs ??= setPrototypeOf([], null);
        apply(arrayPush, logs, [msg]);
      } finally {
        writing = false;
      }
    }
    const log = writer(1);
    defineProperty(log,"debug",{value:freeze(writer(0))});
    defineProperty(log,"info",{value:log});
    defineProperty(log,"warn",{value:freeze(writer(2))});
    defineProperty(log,"error",{value:freeze(writer(3))});
    freeze(log);

    function nextCloid() {
      tradeSeq++;
      return "S" + runTag + "-" + tradeSeq;
    }

    function checkUnknownKeys(obj, allowed, label) {
      const supplied = keys(obj);
      for (let i = 0; i < supplied.length; i++) {
        const f = supplied[i];
        if (!apply(arrayIncludes, allowed, [f])) {
          throw new ErrorType(`Unknown ${label}: ${f}`);
        }
      }
    }

    const emptyRoles = freeze(create(null));
    let active = false;
    let currentHookName = "";

    function ensureActive(action) {
      if (!active) {
        throw new StrategyError(`Strategy ${action} require the current callback context`);
      }
    }

    function resolveQueryId(selector, required) {
      if (!routing) throw commandError({ code: "unknown_instrument", message: "Unbound session" });
      if (selector === undefined || selector === null) {
        if (!required) return undefined;
        if (!routing.single) throw commandError({ code: "unknown_instrument", message: "An explicit instrument is required" });
        return routing.table[0];
      }
      if (typeof selector !== "string" || selector.length === 0 || selector === "*") {
        throw commandError({ code: "unknown_instrument", message: "Unknown instrument" });
      }
      if (routing.roles[selector] !== undefined) return routing.roles[selector];
      if (routing.idToIdx[selector] !== undefined) return selector;
      const resolved = queryOp(stringify({ kind: "resolve_market", instrument: selector }));
      if (resolved.status === "ok" && typeof resolved.data === "string" && routing.idToIdx[resolved.data] !== undefined) {
        return resolved.data;
      }
      throw commandError({ code: "unknown_instrument", message: `Unknown or unbound instrument '${selector}'` });
    }

    function request(query, options) {
      ensureActive("queries");
      setPrototypeOf(query, null);
      if (typeof options === "string") {
        query.instrument = options;
      } else if (options !== undefined && options !== null) {
        query.instrument = options.instrument;
        query.from_ms = options.from_ms;
        query.to_ms = options.to_ms;
      }
      validateInteger(query.page, "query page");
      validateInteger(query.from_ms, "query from_ms");
      validateInteger(query.to_ms, "query to_ms");
      if (apply(arrayIncludes, ["instrument", "quote", "book", "leverage", "funding"], [query.kind])) {
        const resolvedId = resolveQueryId(query.instrument, true);
        delete query.instrument;
        query.instrument_id = resolvedId;
      } else if (apply(arrayIncludes, ["balance", "positions", "orders", "order", "fills"], [query.kind])) {
        if (query.instrument !== undefined && query.instrument !== null) {
          query.instrument = resolveQueryId(query.instrument, false);
        }
      }
      const result = queryOp(stringify(query));
      if (result.status === "error") throw commandError(result.error);
      return result.data;
    }

    function readBook(instrument, depth) {
      ensureActive("book reads");
      const id = resolveQueryId(instrument, true);
      const idx = routing.idToIdx[id];
      const d = depth === undefined ? 20 : depth;
      if (!isSafeInteger(d) || d < 1 || d > 100) {
        throw new ErrorType("ctx.book depth must be an integer in 1..=100");
      }
      const local = bookOp(idx, d);
      if (local !== null) return local;
      return null;
    }

    function checkTradeAllowed(isCancel) {
      ensureActive("trades");
      if (currentHookName === "on_stop" && !isCancel) {
        throw new StrategyError("Strategy on_stop may only cancel orders");
      }
    }

    function encodeMarket(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy market trade options");
      checkUnknownKeys(
        options,
        ["instrument", "side", "amount", "slippage_bps", "sl", "tp", "reduce_only", "ttl_ms"],
        "strategy trade option",
      );
      const idx = resolveTargetIdx(options, true);
      const amount = validateDecimalInput(options.amount, "amount", true);
      const sl = validateDecimalInput(options.sl, "sl");
      const tp = validateDecimalInput(options.tp, "tp");
      const slippage = validateInteger(options.slippage_bps, "trade slippage_bps");
      const ttl = validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      const frame = new TradeFrame(1, idx, cloid); // TRADE_TAG_MARKET
      frame.u8(encSide(options.side));
      const hasSlip = slippage !== undefined;
      const hasTtl = ttl !== undefined;
      frame.u8((options.reduce_only ? 1 : 0) | (hasSlip ? 2 : 0) | (hasTtl ? 4 : 0));
      if (hasSlip) frame.u32(slippage);
      if (hasTtl) frame.u64(ttl);
      frame.str(amount);
      frame.optStr(sl);
      frame.optStr(tp);
      return frame.submit();
    }

    function encodeLimit(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy limit trade options");
      checkUnknownKeys(
        options,
        ["instrument", "side", "amount", "price", "tif", "sl", "tp", "reduce_only", "ttl_ms"],
        "strategy trade option",
      );
      const idx = resolveTargetIdx(options, true);
      const amount = validateDecimalInput(options.amount, "amount", true);
      const price = validateDecimalInput(options.price, "price", true);
      const sl = validateDecimalInput(options.sl, "sl");
      const tp = validateDecimalInput(options.tp, "tp");
      const ttl = validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      const frame = new TradeFrame(2, idx, cloid); // TRADE_TAG_LIMIT
      frame.u8(encSide(options.side));
      frame.u8(encTif(options.tif));
      const hasTtl = ttl !== undefined;
      frame.u8((options.reduce_only ? 1 : 0) | (hasTtl ? 2 : 0));
      if (hasTtl) frame.u64(ttl);
      frame.str(amount);
      frame.str(price);
      frame.optStr(sl);
      frame.optStr(tp);
      return frame.submit();
    }

    function encodeTrigger(tag, requireAmount, options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy trigger trade options");
      checkUnknownKeys(
        options,
        ["instrument", "side", "amount", "trigger", "limit_price", "reduce_only", "ttl_ms"],
        "strategy trade option",
      );
      const idx = resolveTargetIdx(options, true);
      const amount = validateDecimalInput(options.amount, "amount", requireAmount);
      const trigger = validateDecimalInput(options.trigger, "trigger", true);
      const limitPrice = validateDecimalInput(options.limit_price, "limit_price");
      const ttl = validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      const frame = new TradeFrame(tag, idx, cloid);
      frame.u8(encSide(options.side));
      const hasTtl = ttl !== undefined;
      frame.u8((options.reduce_only ? 1 : 0) | (hasTtl ? 2 : 0));
      if (hasTtl) frame.u64(ttl);
      if (requireAmount) {
        frame.str(amount);
      } else {
        frame.optStr(amount);
      }
      frame.str(trigger);
      frame.optStr(limitPrice);
      return frame.submit();
    }

    function encodeCancel(options) {
      checkTradeAllowed(true);
      requireObject(options, "Strategy cancel options");
      checkUnknownKeys(options, ["instrument", "order_id"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      const orderId = options.order_id;
      if (typeof orderId !== "string" || orderId.length === 0) {
        throw new ErrorType("Strategy cancel requires order_id");
      }
      const cloid = nextCloid();
      const frame = new TradeFrame(5, idx, cloid); // TRADE_TAG_CANCEL
      frame.str(orderId);
      return frame.submit();
    }

    function encodeBatchCancel(options) {
      checkTradeAllowed(true);
      requireObject(options, "Strategy batchCancel options");
      checkUnknownKeys(options, ["instrument", "order_ids"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      const oids = options.order_ids;
      const count = isArray(oids) ? oids.length : 0;
      if (!isSafeInteger(count) || count < 1 || count > 50) {
        throw new ErrorType("Strategy batchCancel requires 1 to 50 order_ids");
      }
      const cloid = nextCloid();
      const frame = new TradeFrame(6, idx, cloid); // TRADE_TAG_BATCH_CANCEL
      frame.u16(count);
      for (let i = 0; i < count; i++) {
        const orderId = oids[i];
        if (typeof orderId !== "string" || orderId.length === 0) {
          throw new ErrorType(`Invalid order_ids[${i}]`);
        }
        frame.str(orderId);
      }
      return frame.submit();
    }

    function encodeAmend(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy amend options");
      checkUnknownKeys(options, ["instrument", "order_id", "price", "amount", "ttl_ms"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      const orderId = options.order_id;
      if (typeof orderId !== "string" || orderId.length === 0) {
        throw new ErrorType("Strategy amend requires order_id");
      }
      const price = validateDecimalInput(options.price, "price");
      const amount = validateDecimalInput(options.amount, "amount");
      const ttl = validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      const frame = new TradeFrame(7, idx, cloid); // TRADE_TAG_AMEND
      const hasTtl = ttl !== undefined;
      frame.u8(hasTtl ? 1 : 0);
      if (hasTtl) frame.u64(ttl);
      frame.str(orderId);
      frame.optStr(price);
      frame.optStr(amount);
      return frame.submit();
    }

    function encodeBatchModify(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy batchModify options");
      checkUnknownKeys(options, ["instrument", "modifies", "ttl_ms"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      const modifies = options.modifies;
      const count = isArray(modifies) ? modifies.length : 0;
      if (!isSafeInteger(count) || count < 1 || count > 50) {
        throw new ErrorType("Strategy batchModify requires 1 to 50 legs");
      }
      const ttl = validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      const frame = new TradeFrame(8, idx, cloid); // TRADE_TAG_BATCH_MODIFY
      const hasTtl = ttl !== undefined;
      frame.u8(hasTtl ? 1 : 0);
      if (hasTtl) frame.u64(ttl);
      frame.u16(count);
      for (let i = 0; i < count; i++) {
        const leg = modifies[i];
        requireObject(leg, `batchModify[${i}]`);
        checkUnknownKeys(leg, ["order_id", "price", "amount"], "batchModify leg option");
        const orderId = leg.order_id;
        if (typeof orderId !== "string" || orderId.length === 0) {
          throw new ErrorType(`batchModify[${i}] requires order_id`);
        }
        const price = validateDecimalInput(leg.price, "price");
        const amount = validateDecimalInput(leg.amount, "amount");
        frame.str(orderId);
        frame.optStr(price);
        frame.optStr(amount);
      }
      return frame.submit();
    }

    function encodeCancelAll(options) {
      checkTradeAllowed(true);
      if (options === undefined) options = create(null);
      requireObject(options, "Strategy cancelAll options");
      const owned = hasOwn(options, "all_owned");
      if ("all_owned" in options && !owned) throw new ErrorType("Inherited scope is invalid");
      const cloid = nextCloid();
      if (owned) {
        if ("instrument" in options || options.all_owned !== true) {
          throw new ErrorType("cancelAll requires exactly one scope");
        }
        return new TradeFrame(10, 0, cloid).submit(); // TRADE_TAG_CANCEL_ALL_OWNED
      }
      const idx = resolveTargetIdx(options, true);
      return new TradeFrame(9, idx, cloid).submit(); // TRADE_TAG_CANCEL_ALL
    }

    function encodeClose(options) {
      checkTradeAllowed(false);
      if (options === undefined) options = create(null);
      requireObject(options, "Strategy close options");
      checkUnknownKeys(options, ["instrument", "amount", "ttl_ms"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      const amount = validateDecimalInput(options.amount, "amount");
      const ttl = validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      const frame = new TradeFrame(11, idx, cloid); // TRADE_TAG_CLOSE
      const hasTtl = ttl !== undefined;
      frame.u8(hasTtl ? 1 : 0);
      if (hasTtl) frame.u64(ttl);
      frame.optStr(amount);
      return frame.submit();
    }

    function encodeBatch(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy batch trade options");
      checkUnknownKeys(options, ["instrument", "orders", "ttl_ms"], "strategy trade option");
      const rawOrders = options.orders;
      const count = isArray(rawOrders) ? rawOrders.length : 0;
      if (!isSafeInteger(count) || count < 1 || count > 50) {
        throw new ErrorType("Strategy batch trade requires 1 to 50 orders");
      }
      const idx = resolveTargetIdx(options, true);
      const ttl = validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      const frame = new TradeFrame(12, idx, cloid); // TRADE_TAG_BATCH
      const hasTtl = ttl !== undefined;
      frame.u8(hasTtl ? 1 : 0);
      if (hasTtl) frame.u64(ttl);
      frame.u16(count);
      for (let i = 0; i < count; i++) {
        const item = rawOrders[i];
        requireObject(item, `Strategy batch order[${i}]`);
        if ("instrument" in item && resolveTargetIdx(item, true) !== idx) {
          throw new ErrorType("Mixed instrument batch");
        }
        const kind = item.kind;
        if (kind === "market") {
          checkUnknownKeys(item, ["kind", "instrument", "side", "amount", "slippage_bps", "reduce_only"], "strategy batch order option");
          const slippage = validateInteger(item.slippage_bps, "batch trade slippage_bps");
          const hasSlip = slippage !== undefined;
          if (hasSlip && slippage > 10000) {
            throw new ErrorType("batch trade slippage_bps must be between 0 and 10000");
          }
          const amount = validateDecimalInput(item.amount, "amount", true);
          frame.u8(1);
          frame.u8(encSide(item.side));
          frame.u8((item.reduce_only ? 1 : 0) | (hasSlip ? 2 : 0));
          if (hasSlip) frame.u32(slippage);
          frame.str(amount);
        } else if (kind === "limit") {
          checkUnknownKeys(item, ["kind", "instrument", "side", "amount", "price", "tif", "reduce_only"], "strategy batch order option");
          const amount = validateDecimalInput(item.amount, "amount", true);
          const price = validateDecimalInput(item.price, "price", true);
          frame.u8(2);
          frame.u8(encSide(item.side));
          frame.u8(encTif(item.tif));
          frame.u8(item.reduce_only ? 1 : 0);
          frame.str(amount);
          frame.str(price);
        } else if (kind === "stop" || kind === "take") {
          checkUnknownKeys(item, ["kind", "instrument", "side", "amount", "trigger", "limit_price", "reduce_only"], "strategy batch order option");
          const amount = item.amount;
          if (amount === undefined || (typeof amount === "string" && apply(stringTrim, amount, []) === "")) {
            throw new ErrorType(`Strategy batch ${kind} order requires an explicit amount`);
          }
          validateDecimalInput(amount, "amount", true);
          const trigger = validateDecimalInput(item.trigger, "trigger", true);
          const limitPrice = validateDecimalInput(item.limit_price, "limit_price");
          frame.u8(kind === "stop" ? 3 : 4);
          frame.u8(encSide(item.side));
          frame.u8(item.reduce_only ? 1 : 0);
          frame.str(amount);
          frame.str(trigger);
          frame.optStr(limitPrice);
        } else {
          throw new ErrorType(`Invalid strategy batch order kind: ${String(kind)}`);
        }
      }
      return frame.submit();
    }

    const sharedQuery = freeze({
      quote: (instrument) => request({ kind: "quote", instrument }),
      book: (instrument, depth) => request({ kind: "book", instrument, depth }),
      instrument: (instrument) => request({ kind: "instrument", instrument }),
      instruments: (page) => request({ kind: "instruments", page }),
      balance: (instrument) => request({ kind: "balance", instrument }),
      positions: (instrument) => request({ kind: "positions", instrument }),
      orders: (instrument) => request({ kind: "orders", instrument }),
      order: (id, instrument) => request({ kind: "order", id, instrument }),
      fills: (options) => request({ kind: "fills" }, options),
      funding: (options) => request({ kind: "funding" }, options),
      leverage: (instrument) => request({ kind: "leverage", instrument }),
      status: () => request({ kind: "status" }),
      risk: () => request({ kind: "risk" }),
    });
    const sharedTrade = freeze({
      market: encodeMarket,
      limit: encodeLimit,
      stop: (opts) => encodeTrigger(3, false, opts),
      take: (opts) => encodeTrigger(4, true, opts),
      batch: encodeBatch,
      amend: encodeAmend,
      batchModify: encodeBatchModify,
      cancel: encodeCancel,
      batchCancel: encodeBatchCancel,
      cancelAll: encodeCancelAll,
      close: encodeClose,
    });
    const ctx = create(null);
    ctx.roles = emptyRoles;
    defineProperty(ctx, "log", {value: log, enumerable: true});
    ctx.book = readBook;
    ctx.indicators = indicators.reads;
    ctx.params = liveParams;
    ctx.paramVersion = liveParamVersion;
    ctx.query = sharedQuery;
    ctx.trade = sharedTrade;

    function invoke(name, event, details) {
      if (name === "__warmed") {
        return indicators.warmedCustom();
      }
      if (name === "__input_gap") {
        indicators.invalidate(event[0], event[1]);
        return emptyLogs;
      }
      if (name === "__init_params") {
        liveParams = freezeNullRecord(event);
        liveParamVersion = details;
        return emptyLogs;
      }
      if (name === "__commit_params") {
        if (pendingParams !== undefined) {
          liveParams = pendingParams;
          liveParamVersion = pendingParamVersion;
          pendingParams = undefined;
          pendingParamVersion = undefined;
        }
        return emptyLogs;
      }
      if (name === "__rollback_params") {
        pendingParams = undefined;
        pendingParamVersion = undefined;
        return emptyLogs;
      }
      if (name === "execution") {
        const { type, data } = event;
        name = executionHooks[type];
        if (name === undefined) throw new StrategyError(`Unknown execution event: ${type}`);
        event = data;
        event.type = type;
        if (event.ts_event !== undefined) event.ts_event = integerString(event.ts_event);
        if (event.ts_init !== undefined) event.ts_init = integerString(event.ts_init);
        if (event.ts_opened !== undefined) event.ts_opened = integerString(event.ts_opened);
        if (event.ts_closed != null) event.ts_closed = integerString(event.ts_closed);
        if (event.duration !== undefined) event.duration = integerString(event.duration);
      }
      if ((name === "on_start" || name === "__prepare") && details !== undefined) {
        mainBarType = details.bar_type ?? undefined;
        configureRouting(details.session);
        if (details.params !== undefined) {
          liveParams = freezeNullRecord(details.params);
          liveParamVersion = details.param_version ?? 1;
        }
        indicators.bind(details);
        if (name === "__prepare") return emptyLogs;
      }
      if (apply(stringSlice, name, [0, 9]) === "__warmup_") {
        indicators.update(apply(stringSlice, name, [9]), event);
        return emptyLogs;
      }

      active = true;
      currentHookName = name;
      ctx.roles = routing ? routing.roles : emptyRoles;
      ctx.params = liveParams;
      ctx.paramVersion = liveParamVersion;
      ctx.trade = name === "__update_params" ? paramChangeReadOnlyTrade : sharedTrade;

      try {
        if (name === "__update_params") {
          const nextParamsObj = freezeNullRecord(event);
          pendingParams = nextParamsObj;
          pendingParamVersion = details;
          try {
            const hook = hooks.on_param_change;
            if (hook !== undefined) {
              const result = apply(hook, strategy, [ctx, nextParamsObj, details]);
              active = false;
              synchronous(result, "Strategy on_param_change");
            }
            active = false;
            runMicrotasks();
            return logs ?? emptyLogs;
          } catch (err) {
            pendingParams = undefined;
            pendingParamVersion = undefined;
            throw err;
          }
        }
        if (event !== undefined) {
          indicators.update(name, event);
        }
        const mainBar =
          name !== "on_bar" || mainBarType === undefined || event.bar_type === mainBarType;
        const hook = hooks[name];
        if (hook !== undefined && mainBar) {
          const result = apply(hook, strategy, event === undefined ? [ctx] : [ctx, event]);
          active = false;
          synchronous(result, `Strategy ${name}`);
        }
        active = false;
        runMicrotasks();
        return logs ?? emptyLogs;
      } finally {
        active = false;
        currentHookName = "";
        logCount = 0;
        logs = undefined;
      }
    }

    const hasExecutionCallbacks =
      hooks.on_order_event !== undefined || hooks.on_position_event !== undefined;
    return [
      invoke,
      {
        quote: hooks.on_quote !== undefined,
        trade: hooks.on_trade !== undefined,
        book_deltas: hooks.on_book_deltas !== undefined,
        bar: hooks.on_bar !== undefined,
        mark_funding: hooks.on_mark_funding !== undefined,
        timer_ms: hooks.on_timer !== undefined ? timerMs : null,
      },
      indicators.subscriptions,
      stringify(indicators.native),
      hasExecutionCallbacks,
      stringify(paramSpecs),
      indicators.hasCustom,
    ];
  };
  }
})();
