// SPDX-License-Identifier: LGPL-3.0-or-later
(() => {
  const ops = globalThis.__testOps;
  const dispatcher = globalThis.__dispatcher;
  delete globalThis.__testOps;
  delete globalThis.__dispatcher;
  const cases = [];
  let logs = [];
  const stringify = JSON.stringify;
  globalThis.__veloTestHost = Object.freeze({
    dispatcher, init: ops.op_test_init, read: ops.op_test_read,
    trade: ops.op_test_trade, params: ops.op_test_params, market: ops.op_test_market,
    register(name, body) { cases.push([name, body]); },
    log(line) { if (logs.length < 256) logs.push(line); },
  });
  Object.defineProperty(globalThis, "__veloTests", {value:Object.freeze({
    names: () => stringify(cases.map(([name]) => name)),
    logs: () => stringify(logs),
    run(i) {
      logs = [];
      const result = cases[i][1]();
      if (result?.then) throw new Error("strategy tests must be synchronous");
    }
  })});
})();
