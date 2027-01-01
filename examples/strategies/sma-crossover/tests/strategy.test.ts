// SPDX-License-Identifier: MIT OR Apache-2.0
import { assert, createTestHarness, test } from "@velo/strategy-sdk/testing";
import strategy from "../src/index";

test("sma-crossover handles a local session", () => {
  const btc = "BTC-USD-PERP.HYPERLIQUID";
  const h = createTestHarness(strategy, {
    instrument: btc,
    fixtures: {
      instrument: { instrument: btc, symbol: "BTC", price_increment: "0.1", size_increment: "0.001" },
      status: { account_configured: false },
    },
  });
  h.start();
  let ts = 0;
  for (const close of [10, 9, 8, 7, 6, 10, 14]) {
    h.emitBar({ open: close, high: close, low: close, close, volume: 1, ts_ms: ts += 60000 });
  }
  assert.equal(h.trades[0].side, "BUY");
  h.stop();
});
