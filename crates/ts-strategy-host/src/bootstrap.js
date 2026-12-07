(() => {
  "use strict";

  const { runMicrotasks, ops } = globalThis.Deno.core;
  const { op_strategy_query: queryOp, op_strategy_trade: tradeOp } = ops;
  // deno_core's defaults include host printing, which would corrupt stdout frames.
  delete globalThis.Deno;
  delete globalThis.__bootstrap;
  delete globalThis.console;

  const { create, freeze, keys, setPrototypeOf } = Object;
  const { apply } = Reflect;
  const isArray = Array.isArray;
  const arrayIncludes = Array.prototype.includes;
  const arrayPush = Array.prototype.push;
  const PromiseType = Promise;
  const promiseThen = Promise.prototype.then;
  const stringSlice = String.prototype.slice;
  const stringify = JSON.stringify;
  const isFiniteNumber = Number.isFinite;
  const isSafeInteger = Number.isSafeInteger;
  const integerString = String;
  const ErrorType = TypeError;
  const StrategyError = Error;
  const ignore = () => {};
  const names = ["on_start", "on_quote", "on_trade", "on_book_deltas", "on_bar", "on_stop"];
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

  function tradePayload(kind, fields, options) {
    const trade = create(null);
    trade.kind = kind;
    if (options === undefined) return trade;
    if (options === null || typeof options !== "object" || isArray(options)) {
      throw new ErrorType("Strategy trade options must be an object");
    }
    const supplied = keys(options);
    for (let i = 0; i < supplied.length; i++) {
      const field = supplied[i];
      if (field !== "kind" && !apply(arrayIncludes, fields, [field])) {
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
    return trade;
  }

  return function prepare(namespace, maxPendingTrades) {
    const strategy = namespace.default;
    if (strategy === null || typeof strategy !== "object") {
      throw new ErrorType("Strategy must default-export an object");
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
          pending.reject(commandError(result.error));
        } else {
          pending.resolve(result.data);
        }
        runMicrotasks();
        return logs;
      } finally {
        logs = undefined;
      }
    }

    function invoke(name, event, tradeResult) {
      if (name === undefined) return completeTrade(event, tradeResult);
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
        const result = queryOp(stringify(query));
        if (result.status === "error") {
          throw commandError(result.error);
        }
        return result.data;
      }
      function submitTrade(kind, fields, options) {
        const promise = new PromiseType((resolve, reject) => {
          if (!active) {
            throw new StrategyError("Strategy trades require the current callback context");
          }
          if (name === "on_stop" && kind !== "cancel") {
            throw new StrategyError("Strategy on_stop may only cancel a specific order");
          }
          const trade = stringify(tradePayload(kind, fields, options));
          if (pendingTradeCount >= maxPendingTrades) {
            throw new StrategyError(`At most ${maxPendingTrades} strategy trades may be pending`);
          }
          const id = tradeOp(trade);
          pendingTrades[id] = { resolve, reject };
          pendingTradeCount++;
        });
        // Keep fire-and-forget rejections handled and let callers observe the original Promise.
        apply(promiseThen, promise, [undefined, ignore]);
        return promise;
      }
      const ctx = create(null);
      ctx.log = log;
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
        status: () => request({ kind: "status" }),
        pending: () => request({ kind: "pending" }),
        risk: () => request({ kind: "risk" }),
      });
      ctx.trade = freeze({
        market: (options) => submitTrade("market", ["side", "amount", "slippage_bps", "sl", "tp", "reduce_only"], options),
        limit: (options) => submitTrade("limit", ["side", "amount", "price", "tif", "sl", "tp", "reduce_only"], options),
        stop: (options) => submitTrade("stop", ["side", "amount", "trigger", "limit_price", "reduce_only"], options),
        take: (options) => submitTrade("take", ["side", "amount", "trigger", "limit_price", "reduce_only"], options),
        scale: (options) => submitTrade("scale", ["side", "amount", "slices", "from", "to", "cubic", "reduce_only"], options),
        twap: (options) => submitTrade("twap", ["side", "amount", "minutes", "randomize", "reduce_only"], options),
        trailing: (options) => submitTrade("trailing", ["side", "amount", "distance", "activation_price", "reduce_only"], options),
        cancel: (options) => submitTrade("cancel", ["order_id"], options),
        amend: (options) => submitTrade("amend", ["order_id", "price", "amount"], options),
        cancelAll: (options) => submitTrade("cancel_all", [], options),
        cancelTwap: (options) => submitTrade("cancel_twap", ["twap_id"], options),
        close: (options) => submitTrade("close", ["amount"], options),
        protect: (options) => submitTrade("protect", ["amount", "sl", "tp"], options),
      });
      freeze(ctx);
      try {
        const hook = hooks[name];
        if (hook === undefined) return logs;

        if (event !== undefined) {
          if (name === "on_book_deltas") freezeBookDeltas(event);
          freezeTimedEvent(event);
        }
        const result = apply(hook, strategy, event === undefined ? [ctx] : [ctx, event]);
        active = false;
        if (result !== undefined && result !== null && typeof result.then === "function") {
          throw new ErrorType(`Strategy ${name} must complete synchronously`);
        }
        runMicrotasks();
        return logs;
      } finally {
        active = false;
        logs = undefined;
      }
    }

    return [invoke, {
      quote: hooks.on_quote !== undefined,
      trade: hooks.on_trade !== undefined,
      book_deltas: hooks.on_book_deltas !== undefined,
      bar: hooks.on_bar !== undefined,
    }];
  };
})();
