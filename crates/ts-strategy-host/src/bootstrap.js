(() => {
  "use strict";

  // deno_core's defaults include host printing, which would corrupt stdout frames.
  delete globalThis.Deno;
  delete globalThis.__bootstrap;
  delete globalThis.console;

  const { create, freeze, setPrototypeOf } = Object;
  const { apply } = Reflect;
  const arrayPush = Array.prototype.push;
  const stringSlice = String.prototype.slice;
  const timestampString = String;
  const ErrorType = TypeError;
  const names = ["on_start", "on_quote", "on_stop"];
  const maxLogLines = 16;
  const maxLogLength = 512;

  return function prepare(namespace) {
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

    let logs;
    const ctx = create(null);
    ctx.log = (message) => {
      if (typeof message !== "string") {
        throw new ErrorType("ctx.log requires a string");
      }
      if (logs !== undefined && logs.length < maxLogLines) {
        apply(arrayPush, logs, [apply(stringSlice, message, [0, maxLogLength])]);
      }
    };
    freeze(ctx);

    return function invoke(name, quote) {
      logs = setPrototypeOf([], null);
      try {
        const hook = hooks[name];
        if (hook === undefined) return logs;

      if (quote !== undefined) {
        // serde_v8 uses a BigInt when a nanosecond timestamp exceeds Number's safe range.
        quote.ts_event = timestampString(quote.ts_event);
        quote.ts_init = timestampString(quote.ts_init);
        freeze(quote);
      }
      const result = apply(hook, strategy, quote === undefined ? [ctx] : [ctx, quote]);
        if (result !== undefined && result !== null && typeof result.then === "function") {
          throw new ErrorType(`Strategy ${name} must complete synchronously`);
        }
        return logs;
      } finally {
        logs = undefined;
      }
    };
  };
})();
