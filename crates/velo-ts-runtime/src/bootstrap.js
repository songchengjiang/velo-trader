(() => {
  "use strict";

  const { runMicrotasks, ops } = globalThis.Deno.core;
  const {
    op_strategy_query: queryOp,
    op_strategy_trade: tradeOp,
    op_strategy_indicator_read: indicatorReadOp,
  } = ops;
  // deno_core's defaults include host printing, which would corrupt stdout frames.
  delete globalThis.Deno;
  delete globalThis.__bootstrap;
  delete globalThis.console;

  const { create, defineProperty, freeze, isFrozen, keys, setPrototypeOf, hasOwn } = Object;
  let routing;
  function configureRouting(session) {
    const table = freeze(session.instrument_table);
    const roles = create(null);
    for (let i = 0; i < session.roles.length; i++) {
      const name = session.roles[i][0];
      const index = session.roles[i][1];
      roles[name] = table[index];
    }
    const trade = create(null);
    for (let i = 0; i < session.tradable_indices.length; i++) {
      trade[table[session.tradable_indices[i]]] = true;
    }
    const subscriptions = create(null);
    for (let i = 0; i < table.length; i++) {
      subscriptions[table[i]] = freeze(session.subscriptions[i]);
    }
    routing = freeze({
      table, roles: freeze(roles), trade: freeze(trade), subscriptions: freeze(subscriptions),
      single: session.roles.length === 0 && table.length === 1,
    });
  }
  function resolveTarget(options, trading, required = false) {
    const explicit = options !== undefined && hasOwn(options, "instrument");
    if (options !== undefined && "instrument" in options && !explicit) throw new ErrorType("Inherited instrument is invalid");
    const name = explicit ? options.instrument : undefined;
    if (!routing || (!explicit && (required || !routing.single))) {
      throw new ErrorType("An explicit instrument is required");
    }
    const id = explicit ? (typeof name === "string" && (routing.roles[name] ?? name)) : routing.table[0];
    if (!id || id === "*" || !apply(arrayIncludes, routing.table, [id]) || (trading && !routing.trade[id])) {
      throw new ErrorType("Unknown or read-only instrument");
    }
    return id;
  }
  const { apply } = Reflect;
  const isArray = Array.isArray;
  const arrayIncludes = Array.prototype.includes;
  const arrayPush = Array.prototype.push;
  const PromiseType = Promise;
  const promiseThen = Promise.prototype.then;
  const WeakMapType = WeakMap;
  const weakMapGet = WeakMap.prototype.get;
  const weakMapSet = WeakMap.prototype.set;
  const stringSlice = String.prototype.slice;
  const stringify = JSON.stringify;
  const isFiniteNumber = Number.isFinite;
  const isSafeInteger = Number.isSafeInteger;
  const integerString = String;
  const ErrorType = TypeError;
  const StrategyError = Error;
  const ignore = () => {};
  const registerCommandSymbol = Symbol.for("velo.strategy.registerCommand");
  const registeredTopLevelCommands = setPrototypeOf([], null);
  let registrationLocked = false;
  defineProperty(globalThis, registerCommandSymbol, {
    value(spec) {
      if (registrationLocked) {
        throw new ErrorType("registerCommand must be called during strategy module load");
      }
      apply(arrayPush, registeredTopLevelCommands, [spec]);
    },
    writable: false,
    enumerable: false,
    configurable: true,
  });
  const executionHooks = freeze({
    __proto__: null,
    OrderAccepted: "on_order_event",
    OrderCanceled: "on_order_event",
    OrderDenied: "on_order_event",
    OrderFilled: "on_order_event",
    OrderRejected: "on_order_event",
    OrderTriggered: "on_order_event",
    PositionOpened: "on_position_event",
    PositionChanged: "on_position_event",
    PositionClosed: "on_position_event",
    SmartOrderUpdated: "on_smart_order_event",
  });
  const names = [
    "on_start", "on_param_change", "on_quote", "on_trade", "on_book_deltas", "on_bar",
    "on_order_event", "on_position_event", "on_smart_order_event", "on_stop",
  ];
  const paramSpecFields = ["type", "default", "min", "max", "unit", "enum", "description"];
  const commandArgSpecFields = ["type", "required", "default", "description"];
  const readOnlyTradeMessage = "Strategy custom command is read-only until strategy is running with execution enabled";
  const paramChangeReadOnlyTradeMessage = "Strategy on_param_change is read-only and cannot submit trades";
  function makeReadOnlyTrade(message) {
    const deny = () => {
      throw new StrategyError(message);
    };
    return freeze({
      market: deny,
      limit: deny,
      stop: deny,
      take: deny,
      scale: deny,
      batch: deny,
      twap: deny,
      trailing: deny,
      cancel: deny,
      amend: deny,
      cancelAll: deny,
      cancelTwap: deny,
      chase: deny,
      swarm: deny,
      localTwap: deny,
      cancelAlgo: deny,
      close: deny,
      protect: deny,
    });
  }
  const readOnlyTrade = makeReadOnlyTrade(readOnlyTradeMessage);
  const paramChangeReadOnlyTrade = makeReadOnlyTrade(paramChangeReadOnlyTradeMessage);
  const maxLogLines = 16;
  const maxLogLength = 512;

  function validateInteger(value, label) {
    if (value !== undefined && value !== null && (!isSafeInteger(value) || value < 0)) {
      throw new ErrorType(`Strategy ${label} must be a non-negative safe integer`);
    }
  }

  function commandError(error) {
    const failure = new StrategyError(error.message);
    failure.code = error.code;
    return failure;
  }

  function freezeTimedEvent(event) {
    // serde_v8 preserves large integers as BigInt. Use strings at the strategy boundary.
    event.ts_event = integerString(event.ts_event);
    event.ts_init = integerString(event.ts_init);
    freeze(event);
  }

  function normalizeBigInts(value) {
    if (typeof value === "bigint") {
      return integerString(value);
    }
    if (value === null || typeof value !== "object") {
      return value;
    }
    if (isArray(value)) {
      for (let i = 0; i < value.length; i++) {
        value[i] = normalizeBigInts(value[i]);
      }
      return value;
    }
    const ks = keys(value);
    for (let i = 0; i < ks.length; i++) {
      const k = ks[i];
      value[k] = normalizeBigInts(value[k]);
    }
    return value;
  }

  function freezeBookDeltas(event) {
    event.sequence = integerString(event.sequence);
    for (let i = 0; i < event.deltas.length; i++) {
      const delta = event.deltas[i];
      delta.sequence = integerString(delta.sequence);
      delta.order.order_id = integerString(delta.order.order_id);
      freeze(delta.order);
      freezeTimedEvent(delta);
    }
    freeze(event.deltas);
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
      if (!isFiniteNumber(value)) {
        throw new ErrorType(`${label} must be a finite number`);
      }
      return value;
    }
    if (typeof value === "string" || typeof value === "boolean") {
      return value;
    }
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
      if (typeof spec.type !== "string") {
        throw new ErrorType(`${label} type must be a string`);
      }
      if (spec.default === undefined) {
        throw new ErrorType(`${label} requires a default value`);
      }
      const clean = create(null);
      clean.type = spec.type;
      clean.default = validateParamPrimitive(spec.default, `${label} default`);
      if (spec.min !== undefined) {
        clean.min = validateParamPrimitive(spec.min, `${label} min`);
      }
      if (spec.max !== undefined) {
        clean.max = validateParamPrimitive(spec.max, `${label} max`);
      }
      if (spec.unit !== undefined) {
        if (typeof spec.unit !== "string") {
          throw new ErrorType(`${label} unit must be a string`);
        }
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

  function prepareCommands(declarative) {
    registrationLocked = true;
    const all = setPrototypeOf([], null);
    for (let i = 0; i < registeredTopLevelCommands.length; i++) {
      apply(arrayPush, all, [registeredTopLevelCommands[i]]);
    }
    if (declarative !== undefined) {
      if (!isArray(declarative)) {
        throw new ErrorType("Strategy commands must be an array");
      }
      for (let i = 0; i < declarative.length; i++) {
        apply(arrayPush, all, [declarative[i]]);
      }
    }
    const handlers = create(null);
    const specs = setPrototypeOf([], null);
    for (let i = 0; i < all.length; i++) {
      const cmd = all[i];
      requireObject(cmd, `Strategy command[${i}]`);
      if (typeof cmd.name !== "string" || cmd.name.length === 0) {
        throw new ErrorType(`Strategy command[${i}] name must be a non-empty string`);
      }
      if (typeof cmd.execute !== "function") {
        throw new ErrorType(`Strategy command '${cmd.name}' execute must be a function`);
      }
      if (handlers[cmd.name] !== undefined) {
        throw new ErrorType(`Duplicate strategy command name '${cmd.name}'`);
      }
      const spec = create(null);
      spec.name = cmd.name;
      if (cmd.description !== undefined) {
        if (typeof cmd.description !== "string") {
          throw new ErrorType(`Strategy command '${cmd.name}' description must be a string`);
        }
        spec.description = cmd.description;
      }
      if (cmd.args !== undefined) {
        requireObject(cmd.args, `Strategy command '${cmd.name}' args`);
        const argsOut = create(null);
        const argNames = keys(cmd.args);
        for (let j = 0; j < argNames.length; j++) {
          const argName = argNames[j];
          const argSpec = cmd.args[argName];
          const argLabel = `Strategy command '${cmd.name}' arg '${argName}'`;
          requireObject(argSpec, argLabel);
          const argFields = keys(argSpec);
          for (let k = 0; k < argFields.length; k++) {
            if (!apply(arrayIncludes, commandArgSpecFields, [argFields[k]])) {
              throw new ErrorType(`Unknown field '${argFields[k]}' in ${argLabel}`);
            }
          }
          if (typeof argSpec.type !== "string") {
            throw new ErrorType(`${argLabel} type must be a string`);
          }
          const cleanArg = create(null);
          cleanArg.type = argSpec.type;
          if (argSpec.required !== undefined) {
            if (typeof argSpec.required !== "boolean") {
              throw new ErrorType(`${argLabel} required must be a boolean`);
            }
            cleanArg.required = argSpec.required;
          }
          if (argSpec.default !== undefined) {
            cleanArg.default = validateParamPrimitive(argSpec.default, `${argLabel} default`);
          }
          if (argSpec.description !== undefined) {
            if (typeof argSpec.description !== "string") {
              throw new ErrorType(`${argLabel} description must be a string`);
            }
            cleanArg.description = argSpec.description;
          }
          argsOut[argName] = cleanArg;
        }
        spec.args = argsOut;
      }
      handlers[cmd.name] = cmd.execute;
      apply(arrayPush, specs, [spec]);
    }
    return { handlers, specs };
  }

  function prepareIndicators(declarations) {
    const subscriptions = {
      inputs: { quote: false, trade: false, book_deltas: false, bar: false },
      timeframes: setPrototypeOf([], null),
    };
    const native = create(null);
    const custom = setPrototypeOf([], null);
    const reads = create(null);
    const updates = create(null);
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
        const kind = declaration.kind;
        if (kind === "custom") {
          const { inputs, create: factory } = declaration;
          requireObject(inputs, `${label} inputs`);
          if (typeof factory !== "function") throw new ErrorType(`${label} create must be a function`);
          const names = keys(inputs);
          if (names.length === 0) throw new ErrorType(`${label} requires a market input`);
          const bindings = setPrototypeOf([], null);
          for (let j = 0; j < names.length; j++) {
            const name = names[j];
            const input = inputs[name];
            requireObject(input, `${label} input '${name}'`);
            const { type, timeframe } = input;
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
          registerInput(config.input, config.timeframe, label);
          native[alias] = config;
          reads[alias] = freeze({ read: () => {
            const result = indicatorReadOp(alias);
            return result === null ? undefined : freeze(result);
          } });
        }
      }
    }

    function bind(startup) {
      for (let i = 0; i < custom.length; i++) {
        const { alias, label, factory, bindings } = custom[i];
        let instance = synchronous(apply(factory, undefined, []), `${label} create`);
        requireObject(instance, `${label} instance`);
        let update = instance.update;
        if (typeof update !== "function") throw new ErrorType(`${label} update must be a function`);
        let latest;
        const reset = () => {
          latest = undefined;
          instance = synchronous(apply(factory, undefined, []), label);
          update = instance.update;
        };
        reads[alias] = freeze({ read: () => latest });
        const applyInput = (name, event) => {
          const result = synchronous(apply(update, instance, [name, event]), `${label} update`);
          if (result !== undefined) latest = result;
        };
        for (let j = 0; j < bindings.length; j++) {
          const { name, type, timeframe, input } = bindings[j];
          const id = resolveTarget(input, false);
          if (!routing.subscriptions[id][type]) throw new ErrorType("Unsubscribed indicator source");
          const hook = `on_${type}`;
          let barType;
          if (type === "bar") {
            barType = timeframe === undefined ? startup.bar_type :
              startup.indicator_bars[id + "/" + timeframe] ?? startup.indicator_bars[timeframe];
            if (typeof barType === "string" && !barType.startsWith(id + "-")) throw new ErrorType("Wrong bar instrument");
            if (typeof barType !== "string") throw new ErrorType(`${label} input '${name}' has no candle subscription`);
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
    return { subscriptions, native, reads, bind, update, invalidate };
  }

  function tradePayload(kind, fields, options) {
    const trade = create(null);
    trade.kind = kind;
    if (options === undefined) options = create(null);
    if (options === null || typeof options !== "object" || isArray(options)) {
      throw new ErrorType("Strategy trade options must be an object");
    }
    const owned = hasOwn(options, "all_owned");
    if ("all_owned" in options && !owned) throw new ErrorType("Inherited scope is invalid");
    if (owned) {
      if (kind !== "cancel_all" || "instrument" in options || options.all_owned !== true) {
        throw new ErrorType("cancelAll requires exactly one scope");
      }
      trade.kind = "cancel_all_owned";
    } else {
      trade.instrument_id = resolveTarget(options, true, kind === "cancel_all");
    }
    const supplied = keys(options);
    for (let i = 0; i < supplied.length; i++) {
      const field = supplied[i];
      if (field !== "kind" && field !== "after" && field !== "instrument" && field !== "all_owned" && !apply(arrayIncludes, fields, [field])) {
        throw new ErrorType(`Unknown strategy trade option: ${field}`);
      }
    }
    for (let i = 0; i < fields.length; i++) {
      const field = fields[i];
      const value = options[field];
      if (value === undefined) continue;
      if (typeof value !== "boolean" && typeof value !== "string" && !isFiniteNumber(value)) {
        throw new ErrorType(`Invalid strategy trade option: ${field}`);
      }
      trade[field] = value;
    }
    validateInteger(trade.slippage_bps, "trade slippage_bps");
    validateInteger(trade.slices, "trade slices");
    validateInteger(trade.minutes, "trade minutes");
    validateInteger(trade.duration_ms, "trade duration_ms");
    validateInteger(trade.repeg_threshold_ticks, "trade repeg_threshold_ticks");
    validateInteger(trade.seed, "trade seed");
    return trade;
  }

  const batchOrderFields = freeze({
    __proto__: null,
    market: ["side", "amount", "slippage_bps", "reduce_only"],
    limit: ["side", "amount", "price", "tif", "reduce_only"],
    stop: ["side", "amount", "trigger", "limit_price", "reduce_only"],
    take: ["side", "amount", "trigger", "limit_price", "reduce_only"],
  });

  function batchTradePayload(options) {
    requireObject(options, "Strategy batch trade options");
    const supplied = keys(options);
    for (let i = 0; i < supplied.length; i++) {
      const field = supplied[i];
      if (field !== "orders" && field !== "after" && field !== "instrument") {
        throw new ErrorType(`Unknown strategy trade option: ${field}`);
      }
    }
    const rawOrders = options.orders;
    if (!isArray(rawOrders) || rawOrders.length === 0 || rawOrders.length > 50) {
      throw new ErrorType("Strategy batch trade requires 1 to 50 orders");
    }
    const id = resolveTarget(options, true);
    const orders = setPrototypeOf([], null);
    for (let i = 0; i < rawOrders.length; i++) {
      const item = rawOrders[i];
      requireObject(item, `Strategy batch order[${i}]`);
      if ("instrument" in item && resolveTarget(item, true) !== id) {
        throw new ErrorType("Mixed instrument batch");
      }
      const kind = item.kind;
      const fields = typeof kind === "string" ? batchOrderFields[kind] : undefined;
      if (fields === undefined) {
        throw new ErrorType(`Invalid strategy batch order kind: ${String(kind)}`);
      }
      const orderKeys = keys(item);
      for (let j = 0; j < orderKeys.length; j++) {
        const field = orderKeys[j];
        if (field !== "kind" && field !== "instrument" && !apply(arrayIncludes, fields, [field])) {
          throw new ErrorType(`Unknown strategy batch order option: ${field}`);
        }
      }
      const leg = create(null);
      leg.kind = kind;
      for (let j = 0; j < fields.length; j++) {
        const field = fields[j];
        const value = item[field];
        if (value === undefined) continue;
        if (typeof value !== "boolean" && typeof value !== "string" && !isFiniteNumber(value)) {
          throw new ErrorType(`Invalid strategy batch order option: ${field}`);
        }
        leg[field] = value;
      }
      validateInteger(leg.slippage_bps, "batch trade slippage_bps");
      if (leg.slippage_bps !== undefined && (leg.slippage_bps < 0 || leg.slippage_bps > 10000)) {
        throw new ErrorType("batch trade slippage_bps must be between 0 and 10000");
      }
      if (kind === "stop" && (leg.amount === undefined || String(leg.amount).trim() === "")) {
        throw new ErrorType("Strategy batch stop order requires an explicit amount");
      }
      apply(arrayPush, orders, [leg]);
    }
    const trade = create(null);
    trade.kind = "batch";
    trade.instrument_id = id;
    trade.orders = orders;
    return trade;
  }

  return function prepare(namespace, maxPendingTrades) {
    const strategy = namespace.default;
    if (strategy === null || typeof strategy !== "object") {
      throw new ErrorType("Strategy must default-export an object");
    }

    if (strategy.roles !== undefined || strategy.bindings !== undefined) {
      throw new ErrorType("Multi-role strategy declarations require P0-3b and an explicit full binding");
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
    const indicators = prepareIndicators(strategy.indicators);
    const paramSpecs = prepareParams(strategy.params);
    const commands = prepareCommands(strategy.commands);
    let mainBarType;

    let liveParams = freeze(create(null));
    let liveParamVersion = 1;
    let pendingParams;
    let pendingParamVersion;

    const tradePromises = new WeakMapType();
    const pendingTrades = create(null);
    let pendingTradeCount = 0;
    let logs;
    const log = (message) => {
      if (typeof message !== "string") {
        throw new ErrorType("ctx.log requires a string");
      }
      if (logs !== undefined && logs.length < maxLogLines) {
        apply(arrayPush, logs, [apply(stringSlice, message, [0, maxLogLength])]);
      }
    };
    function completeTrade(id, result) {
      const pending = pendingTrades[id];
      if (pending === undefined) throw new StrategyError("Unexpected strategy trade result");
      delete pendingTrades[id];
      pendingTradeCount--;

      logs = setPrototypeOf([], null);
      try {
        if (result.status === "error") {
          const error = commandError(result.error);
          error.request_id = id;
          pending.record.state = "failed";
          pending.reject(error);
        } else {
          pending.record.state = result.dependency_succeeded === true ? "succeeded" : "failed";
          pending.resolve(result.data);
        }
        runMicrotasks();
        return logs;
      } finally {
        logs = undefined;
      }
    }

    function tradeDependency(after) {
      if (after === undefined) return 0;
      const predecessor = apply(weakMapGet, tradePromises, [after]);
      if (predecessor === undefined) {
        throw new ErrorType("Strategy trade after must be a Promise returned directly by ctx.trade");
      }
      if (predecessor.state === "failed") {
        throw commandError({
          code: "strategy_trade_dependency_failed",
          message: "The preceding strategy trade failed",
        });
      }
      return predecessor.state === "pending" ? predecessor.id : 0;
    }

    function invoke(name, event, details) {
      if (name === undefined) return completeTrade(event, details);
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
        if (event.ts_opened !== undefined) event.ts_opened = integerString(event.ts_opened);
        if (event.ts_closed != null) event.ts_closed = integerString(event.ts_closed);
        if (event.duration !== undefined) event.duration = integerString(event.duration);
        if (event.info != null) freeze(event.info);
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
      let active = true;
      function request(query, options) {
        if (!active) {
          throw new StrategyError("Strategy queries require the current callback context");
        }

        setPrototypeOf(query, null);
        if (options !== undefined && options !== null) {
          query.instrument = options.instrument;
          query.from_ms = options.from_ms;
          query.to_ms = options.to_ms;
        }
        validateInteger(query.page, "query page");
        validateInteger(query.from_ms, "query from_ms");
        validateInteger(query.to_ms, "query to_ms");
        if (apply(arrayIncludes, ["instrument", "quote", "leverage", "twap", "funding"], [query.kind])) {
          const name = query.instrument;
          const id = name === undefined && routing.single
            ? routing.table[0]
            : typeof name === "string" && (routing.roles[name] ?? name);
          let canonical;
          for (let i = 0; i < routing.table.length; i++) {
            const candidate = routing.table[i];
            if (candidate === id || (typeof id === "string" && candidate === id.toUpperCase() + "-USD-PERP.HYPERLIQUID")) {
              canonical = candidate;
            }
          }
          if (!canonical) throw commandError({code:"unknown_instrument",message:"Unknown instrument"});
          delete query.instrument;
          query.instrument_id = canonical;
        }
        const result = queryOp(stringify(query));
        if (result.status === "error") {
          throw commandError(result.error);
        }
        return result.data;
      }
      function submitTrade(kind, fields, options) {
        const record = { id: 0, state: "failed" };
        const promise = new PromiseType((resolve, reject) => {
          if (!active) {
            throw new StrategyError("Strategy trades require the current callback context");
          }
          if (name === "on_stop" && kind !== "cancel" && kind !== "cancel_algo") {
            throw new StrategyError("Strategy on_stop may only cancel a specific order");
          }

          const trade = stringify(tradePayload(kind, fields, options));
          const after = tradeDependency(options?.after);
          if (pendingTradeCount >= maxPendingTrades) {
            throw new StrategyError(`At most ${maxPendingTrades} strategy trades may be pending`);
          }
          const id = tradeOp(trade, after);
          record.id = id;
          record.state = "pending";
          pendingTrades[id] = { resolve, reject, record };
          pendingTradeCount++;
        });
        apply(weakMapSet, tradePromises, [promise, record]);
        // Keep fire-and-forget rejections handled and let callers observe the original Promise.
        apply(promiseThen, promise, [undefined, ignore]);
        return promise;
      }
      function submitBatchTrade(options) {
        const record = { id: 0, state: "failed" };
        const promise = new PromiseType((resolve, reject) => {
          if (!active) {
            throw new StrategyError("Strategy trades require the current callback context");
          }
          if (name === "on_stop") {
            throw new StrategyError("Strategy on_stop may only cancel a specific order");
          }
          const trade = stringify(batchTradePayload(options));
          const after = tradeDependency(options?.after);
          if (pendingTradeCount >= maxPendingTrades) {
            throw new StrategyError(`At most ${maxPendingTrades} strategy trades may be pending`);
          }
          const id = tradeOp(trade, after);
          record.id = id;
          record.state = "pending";
          pendingTrades[id] = { resolve, reject, record };
          pendingTradeCount++;
        });
        apply(weakMapSet, tradePromises, [promise, record]);
        apply(promiseThen, promise, [undefined, ignore]);
        return promise;
      }
      const ctx = create(null);
      ctx.log = log;
      ctx.indicators = indicators.reads;
      ctx.params = liveParams;
      ctx.paramVersion = liveParamVersion;
      ctx.query = freeze({
        quote: (instrument) => request({ kind: "quote", instrument }),
        instrument: (instrument) => request({ kind: "instrument", instrument }),
        instruments: (page) => request({ kind: "instruments", page }),
        balance: (instrument) => request({ kind: "balance", instrument }),
        positions: (instrument) => request({ kind: "positions", instrument }),
        orders: (instrument) => request({ kind: "orders", instrument }),
        order: (id, instrument) => request({ kind: "order", id, instrument }),
        history: (instrument) => request({ kind: "history", instrument }),
        fills: (options) => request({ kind: "fills" }, options),
        funding: (options) => request({ kind: "funding" }, options),
        leverage: (instrument) => request({ kind: "leverage", instrument }),
        twap: (instrument) => request({ kind: "twap", instrument }),
        algos: (instrument) => request({ kind: "algos", instrument }),
        status: () => request({ kind: "status" }),
        pending: () => request({ kind: "pending" }),
        risk: () => request({ kind: "risk" }),
      });
      const isReadOnlyCommand = name === "__invoke_command" && details?.allow_trades !== true;
      ctx.trade = name === "__update_params"
        ? paramChangeReadOnlyTrade
        : isReadOnlyCommand
          ? readOnlyTrade
          : freeze({
        market: (options) => submitTrade("market", ["side", "amount", "slippage_bps", "sl", "tp", "reduce_only"], options),
        limit: (options) => submitTrade("limit", ["side", "amount", "price", "tif", "sl", "tp", "reduce_only"], options),
        stop: (options) => submitTrade("stop", ["side", "amount", "trigger", "limit_price", "reduce_only"], options),
        take: (options) => submitTrade("take", ["side", "amount", "trigger", "limit_price", "reduce_only"], options),
        scale: (options) => submitTrade("scale", ["side", "amount", "slices", "from", "to", "cubic", "reduce_only"], options),
        batch: (options) => submitBatchTrade(options),
        twap: (options) => submitTrade("twap", ["side", "amount", "minutes", "randomize", "reduce_only"], options),
        trailing: (options) => submitTrade("trailing", ["side", "amount", "distance", "activation_price", "reduce_only"], options),
        cancel: (options) => submitTrade("cancel", ["order_id"], options),
        amend: (options) => submitTrade("amend", ["order_id", "price", "amount"], options),
        cancelAll: (options) => submitTrade("cancel_all", [], options),
        cancelTwap: (options) => submitTrade("cancel_twap", ["twap_id"], options),
        chase: (options) => submitTrade("chase", ["side", "amount", "target", "duration_ms", "repeg_threshold_ticks", "reduce_only"], options),
        swarm: (options) => submitTrade("swarm", ["side", "amount", "slices", "irregular", "seed", "duration_ms", "limit_price", "reduce_only"], options),
        localTwap: (options) => submitTrade("local_twap", ["side", "amount", "slices", "duration_ms", "limit_price", "reduce_only"], options),
        cancelAlgo: (options) => submitTrade("cancel_algo", ["parent_id"], options),
        close: (options) => submitTrade("close", ["amount"], options),
        protect: (options) => submitTrade("protect", ["amount", "sl", "tp"], options),
      });
      freeze(ctx);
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
        if (name === "__invoke_command") {
          const handler = commands.handlers[event];
          if (handler === undefined) {
            throw new StrategyError(`Unknown strategy command '${event}'`);
          }
          const argsObj = freezeNullRecord(details?.args);
          const rawResult = apply(handler, strategy, [ctx, argsObj]);
          active = false;
          synchronous(rawResult, `Strategy command '${event}'`);
          runMicrotasks();
          let serializedData;
          if (rawResult === undefined) {
            serializedData = "null";
          } else {
            serializedData = stringify(rawResult);
            if (serializedData === undefined) {
              throw new ErrorType(`Strategy command '${event}' must return a JSON-serializable value`);
            }
          }
          return [serializedData, logs];
        }
        if (event !== undefined) {
          if (!isFrozen(event)) {
            if (name === "on_smart_order_event") {
              if (event.parent != null && typeof event.parent === "object") {
                normalizeBigInts(event.parent);
                freeze(event.parent);
              }
              freeze(event);
            } else {
              if (name === "on_book_deltas") freezeBookDeltas(event);
              freezeTimedEvent(event);
            }
          }
          indicators.update(name, event);
        }
        const mainBar = name !== "on_bar" || mainBarType === undefined || event.bar_type === mainBarType;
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
        logs = undefined;
      }
    }

    const hasExecutionCallbacks =
      hooks.on_order_event !== undefined ||
      hooks.on_position_event !== undefined ||
      hooks.on_smart_order_event !== undefined;
    return [invoke, {
      quote: hooks.on_quote !== undefined,
      trade: hooks.on_trade !== undefined,
      book_deltas: hooks.on_book_deltas !== undefined,
      bar: hooks.on_bar !== undefined,
    }, indicators.subscriptions, stringify(indicators.native), hasExecutionCallbacks, stringify(paramSpecs), stringify(commands.specs)];
  };
})();
