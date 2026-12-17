(() => {
  "use strict";

  const { runMicrotasks, ops } = globalThis.Deno.core;
  const {
    op_strategy_query: queryOp,
    op_strategy_trade_bin: tradeBinOp,
    op_strategy_book: bookOp,
    op_strategy_indicator_read: indicatorReadOp,
  } = ops;
  delete globalThis.Deno;
  delete globalThis.__bootstrap;
  delete globalThis.console;

  const { create, freeze, keys, setPrototypeOf, hasOwn } = Object;
  const { apply } = Reflect;
  const isArray = Array.isArray;
  const arrayIncludes = Array.prototype.includes;
  const arrayPush = Array.prototype.push;
  const stringSlice = String.prototype.slice;
  const stringify = JSON.stringify;
  const isFiniteNumber = Number.isFinite;
  const isSafeInteger = Number.isSafeInteger;
  const integerString = String;
  const ErrorType = TypeError;
  const StrategyError = Error;

  // Pre-allocated binary trade buffer (zero JSON.stringify on hot path)
  const tradeBuf = new Uint8Array(64 * 1024);
  const tradeView = new DataView(tradeBuf.buffer);
  let encOff = 0;

  function encReset() {
    encOff = 0;
  }
  function encU8(v) {
    tradeBuf[encOff++] = v & 0xff;
  }
  function encU16(v) {
    tradeView.setUint16(encOff, v, true);
    encOff += 2;
  }
  function encU32(v) {
    tradeView.setUint32(encOff, v >>> 0, true);
    encOff += 4;
  }
  function encU64(v) {
    const lo = v >>> 0;
    const hi = Math.floor(v / 4294967296) >>> 0;
    tradeView.setUint32(encOff, lo, true);
    tradeView.setUint32(encOff + 4, hi, true);
    encOff += 8;
  }
  function encAsciiStr(s) {
    const str = typeof s === "number" ? String(s) : s;
    if (typeof str !== "string") {
      throw new ErrorType("Expected string or finite number");
    }
    const lenPos = encOff;
    encOff += 2;
    let bytes = 0;
    for (let i = 0; i < str.length; i++) {
      const code = str.charCodeAt(i);
      if (code < 0x80) {
        tradeBuf[encOff++] = code;
        bytes++;
      } else if (code < 0x800) {
        tradeBuf[encOff++] = 0xc0 | (code >> 6);
        tradeBuf[encOff++] = 0x80 | (code & 0x3f);
        bytes += 2;
      } else {
        tradeBuf[encOff++] = 0xe0 | (code >> 12);
        tradeBuf[encOff++] = 0x80 | ((code >> 6) & 0x3f);
        tradeBuf[encOff++] = 0x80 | (code & 0x3f);
        bytes += 3;
      }
    }
    tradeView.setUint16(lenPos, bytes, true);
  }
  function encOptStr(v) {
    if (v === undefined || v === null) {
      encU8(0);
    } else {
      encU8(1);
      encAsciiStr(v);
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
    if ("instrument" in options && !explicit) {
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

  function validateInteger(value, label) {
    if (value !== undefined && value !== null && (!isSafeInteger(value) || value < 0)) {
      throw new ErrorType(`Strategy ${label} must be a non-negative safe integer`);
    }
  }

  function validateDecimalInput(value, label, required = false) {
    if (value === undefined || value === null) {
      if (required) throw new ErrorType(`Strategy trade ${label} is required`);
      return;
    }
    if (typeof value === "number") {
      if (!isFiniteNumber(value)) throw new ErrorType(`Invalid strategy trade ${label}`);
      return;
    }
    if (typeof value !== "string") {
      throw new ErrorType(`Invalid strategy trade ${label}`);
    }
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

  return function prepare(namespace, _maxPendingTrades) {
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

    const log = (message) => {
      if (typeof message !== "string") throw new ErrorType("ctx.log requires a string");
      if (logs !== undefined && logs.length < maxLogLines) {
        apply(arrayPush, logs, [apply(stringSlice, message, [0, maxLogLength])]);
      }
    };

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

    function flushTradeBin(cloid) {
      tradeBinOp(tradeBuf.subarray(0, encOff));
      return cloid;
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
      validateDecimalInput(options.amount, "amount", true);
      validateDecimalInput(options.sl, "sl");
      validateDecimalInput(options.tp, "tp");
      validateInteger(options.slippage_bps, "trade slippage_bps");
      validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      encReset();
      encU8(1); // TRADE_TAG_MARKET
      encU16(idx);
      encAsciiStr(cloid);
      encU8(encSide(options.side));
      const hasSlip = options.slippage_bps !== undefined;
      const hasTtl = options.ttl_ms !== undefined;
      encU8((options.reduce_only ? 1 : 0) | (hasSlip ? 2 : 0) | (hasTtl ? 4 : 0));
      if (hasSlip) encU32(options.slippage_bps);
      if (hasTtl) encU64(options.ttl_ms);
      encAsciiStr(options.amount);
      encOptStr(options.sl);
      encOptStr(options.tp);
      return flushTradeBin(cloid);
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
      validateDecimalInput(options.amount, "amount", true);
      validateDecimalInput(options.price, "price", true);
      validateDecimalInput(options.sl, "sl");
      validateDecimalInput(options.tp, "tp");
      validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      encReset();
      encU8(2); // TRADE_TAG_LIMIT
      encU16(idx);
      encAsciiStr(cloid);
      encU8(encSide(options.side));
      encU8(encTif(options.tif));
      const hasTtl = options.ttl_ms !== undefined;
      encU8((options.reduce_only ? 1 : 0) | (hasTtl ? 2 : 0));
      if (hasTtl) encU64(options.ttl_ms);
      encAsciiStr(options.amount);
      encAsciiStr(options.price);
      encOptStr(options.sl);
      encOptStr(options.tp);
      return flushTradeBin(cloid);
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
      validateDecimalInput(options.amount, "amount", requireAmount);
      validateDecimalInput(options.trigger, "trigger", true);
      validateDecimalInput(options.limit_price, "limit_price");
      validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      encReset();
      encU8(tag);
      encU16(idx);
      encAsciiStr(cloid);
      encU8(encSide(options.side));
      const hasTtl = options.ttl_ms !== undefined;
      encU8((options.reduce_only ? 1 : 0) | (hasTtl ? 2 : 0));
      if (hasTtl) encU64(options.ttl_ms);
      if (requireAmount) {
        encAsciiStr(options.amount);
      } else {
        encOptStr(options.amount);
      }
      encAsciiStr(options.trigger);
      encOptStr(options.limit_price);
      return flushTradeBin(cloid);
    }

    function encodeCancel(options) {
      checkTradeAllowed(true);
      requireObject(options, "Strategy cancel options");
      checkUnknownKeys(options, ["instrument", "order_id"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      if (typeof options.order_id !== "string" || options.order_id.length === 0) {
        throw new ErrorType("Strategy cancel requires order_id");
      }
      const cloid = nextCloid();
      encReset();
      encU8(5); // TRADE_TAG_CANCEL
      encU16(idx);
      encAsciiStr(cloid);
      encAsciiStr(options.order_id);
      return flushTradeBin(cloid);
    }

    function encodeBatchCancel(options) {
      checkTradeAllowed(true);
      requireObject(options, "Strategy batchCancel options");
      checkUnknownKeys(options, ["instrument", "order_ids"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      const oids = options.order_ids;
      if (!isArray(oids) || oids.length === 0 || oids.length > 50) {
        throw new ErrorType("Strategy batchCancel requires 1 to 50 order_ids");
      }
      const cloid = nextCloid();
      encReset();
      encU8(6); // TRADE_TAG_BATCH_CANCEL
      encU16(idx);
      encAsciiStr(cloid);
      encU16(oids.length);
      for (let i = 0; i < oids.length; i++) {
        if (typeof oids[i] !== "string" || oids[i].length === 0) {
          throw new ErrorType(`Invalid order_ids[${i}]`);
        }
        encAsciiStr(oids[i]);
      }
      return flushTradeBin(cloid);
    }

    function encodeAmend(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy amend options");
      checkUnknownKeys(options, ["instrument", "order_id", "price", "amount", "ttl_ms"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      if (typeof options.order_id !== "string" || options.order_id.length === 0) {
        throw new ErrorType("Strategy amend requires order_id");
      }
      validateDecimalInput(options.price, "price");
      validateDecimalInput(options.amount, "amount");
      validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      encReset();
      encU8(7); // TRADE_TAG_AMEND
      encU16(idx);
      encAsciiStr(cloid);
      const hasTtl = options.ttl_ms !== undefined;
      encU8(hasTtl ? 1 : 0);
      if (hasTtl) encU64(options.ttl_ms);
      encAsciiStr(options.order_id);
      encOptStr(options.price);
      encOptStr(options.amount);
      return flushTradeBin(cloid);
    }

    function encodeBatchModify(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy batchModify options");
      checkUnknownKeys(options, ["instrument", "modifies", "ttl_ms"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      const modifies = options.modifies;
      if (!isArray(modifies) || modifies.length === 0 || modifies.length > 50) {
        throw new ErrorType("Strategy batchModify requires 1 to 50 legs");
      }
      validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      encReset();
      encU8(8); // TRADE_TAG_BATCH_MODIFY
      encU16(idx);
      encAsciiStr(cloid);
      const hasTtl = options.ttl_ms !== undefined;
      encU8(hasTtl ? 1 : 0);
      if (hasTtl) encU64(options.ttl_ms);
      encU16(modifies.length);
      for (let i = 0; i < modifies.length; i++) {
        const leg = modifies[i];
        requireObject(leg, `batchModify[${i}]`);
        checkUnknownKeys(leg, ["order_id", "price", "amount"], "batchModify leg option");
        if (typeof leg.order_id !== "string" || leg.order_id.length === 0) {
          throw new ErrorType(`batchModify[${i}] requires order_id`);
        }
        validateDecimalInput(leg.price, "price");
        validateDecimalInput(leg.amount, "amount");
        encAsciiStr(leg.order_id);
        encOptStr(leg.price);
        encOptStr(leg.amount);
      }
      return flushTradeBin(cloid);
    }

    function encodeCancelAll(options) {
      checkTradeAllowed(true);
      if (options === undefined) options = create(null);
      requireObject(options, "Strategy cancelAll options");
      const owned = hasOwn(options, "all_owned");
      if ("all_owned" in options && !owned) throw new ErrorType("Inherited scope is invalid");
      const cloid = nextCloid();
      encReset();
      if (owned) {
        if ("instrument" in options || options.all_owned !== true) {
          throw new ErrorType("cancelAll requires exactly one scope");
        }
        encU8(10); // TRADE_TAG_CANCEL_ALL_OWNED
        encU16(0);
        encAsciiStr(cloid);
      } else {
        const idx = resolveTargetIdx(options, true);
        encU8(9); // TRADE_TAG_CANCEL_ALL
        encU16(idx);
        encAsciiStr(cloid);
      }
      return flushTradeBin(cloid);
    }

    function encodeClose(options) {
      checkTradeAllowed(false);
      if (options === undefined) options = create(null);
      requireObject(options, "Strategy close options");
      checkUnknownKeys(options, ["instrument", "amount", "ttl_ms"], "strategy trade option");
      const idx = resolveTargetIdx(options, true);
      validateDecimalInput(options.amount, "amount");
      validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      encReset();
      encU8(11); // TRADE_TAG_CLOSE
      encU16(idx);
      encAsciiStr(cloid);
      const hasTtl = options.ttl_ms !== undefined;
      encU8(hasTtl ? 1 : 0);
      if (hasTtl) encU64(options.ttl_ms);
      encOptStr(options.amount);
      return flushTradeBin(cloid);
    }

    function encodeBatch(options) {
      checkTradeAllowed(false);
      requireObject(options, "Strategy batch trade options");
      checkUnknownKeys(options, ["instrument", "orders", "ttl_ms"], "strategy trade option");
      const rawOrders = options.orders;
      if (!isArray(rawOrders) || rawOrders.length === 0 || rawOrders.length > 50) {
        throw new ErrorType("Strategy batch trade requires 1 to 50 orders");
      }
      const idx = resolveTargetIdx(options, true);
      validateInteger(options.ttl_ms, "trade ttl_ms");
      const cloid = nextCloid();
      encReset();
      encU8(12); // TRADE_TAG_BATCH
      encU16(idx);
      encAsciiStr(cloid);
      const hasTtl = options.ttl_ms !== undefined;
      encU8(hasTtl ? 1 : 0);
      if (hasTtl) encU64(options.ttl_ms);
      encU16(rawOrders.length);
      for (let i = 0; i < rawOrders.length; i++) {
        const item = rawOrders[i];
        requireObject(item, `Strategy batch order[${i}]`);
        if ("instrument" in item && resolveTargetIdx(item, true) !== idx) {
          throw new ErrorType("Mixed instrument batch");
        }
        const kind = item.kind;
        if (kind === "market") {
          checkUnknownKeys(item, ["kind", "instrument", "side", "amount", "slippage_bps", "reduce_only"], "strategy batch order option");
          validateInteger(item.slippage_bps, "batch trade slippage_bps");
          if (item.slippage_bps !== undefined && item.slippage_bps > 10000) {
            throw new ErrorType("batch trade slippage_bps must be between 0 and 10000");
          }
          validateDecimalInput(item.amount, "amount", true);
          encU8(1);
          encU8(encSide(item.side));
          const hasSlip = item.slippage_bps !== undefined;
          encU8((item.reduce_only ? 1 : 0) | (hasSlip ? 2 : 0));
          if (hasSlip) encU32(item.slippage_bps);
          encAsciiStr(item.amount);
        } else if (kind === "limit") {
          checkUnknownKeys(item, ["kind", "instrument", "side", "amount", "price", "tif", "reduce_only"], "strategy batch order option");
          validateDecimalInput(item.amount, "amount", true);
          validateDecimalInput(item.price, "price", true);
          encU8(2);
          encU8(encSide(item.side));
          encU8(encTif(item.tif));
          encU8(item.reduce_only ? 1 : 0);
          encAsciiStr(item.amount);
          encAsciiStr(item.price);
        } else if (kind === "stop" || kind === "take") {
          checkUnknownKeys(item, ["kind", "instrument", "side", "amount", "trigger", "limit_price", "reduce_only"], "strategy batch order option");
          if (item.amount === undefined || String(item.amount).trim() === "") {
            throw new ErrorType(`Strategy batch ${kind} order requires an explicit amount`);
          }
          validateDecimalInput(item.amount, "amount", true);
          validateDecimalInput(item.trigger, "trigger", true);
          validateDecimalInput(item.limit_price, "limit_price");
          encU8(kind === "stop" ? 3 : 4);
          encU8(encSide(item.side));
          encU8(item.reduce_only ? 1 : 0);
          encAsciiStr(item.amount);
          encAsciiStr(item.trigger);
          encOptStr(item.limit_price);
        } else {
          throw new ErrorType(`Invalid strategy batch order kind: ${String(kind)}`);
        }
      }
      return flushTradeBin(cloid);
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
    ctx.log = log;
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
        return setPrototypeOf([], null);
      }
      if (name === "__init_params") {
        liveParams = freezeNullRecord(event);
        liveParamVersion = details;
        return setPrototypeOf([], null);
      }
      if (name === "__commit_params") {
        if (pendingParams !== undefined) {
          liveParams = pendingParams;
          liveParamVersion = pendingParamVersion;
          pendingParams = undefined;
          pendingParamVersion = undefined;
        }
        return setPrototypeOf([], null);
      }
      if (name === "__rollback_params") {
        pendingParams = undefined;
        pendingParamVersion = undefined;
        return setPrototypeOf([], null);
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
        if (name === "__prepare") return setPrototypeOf([], null);
      }
      if (apply(stringSlice, name, [0, 9]) === "__warmup_") {
        indicators.update(apply(stringSlice, name, [9]), event);
        return setPrototypeOf([], null);
      }

      logs = setPrototypeOf([], null);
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
            return logs;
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
        return logs;
      } finally {
        active = false;
        currentHookName = "";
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
})();
