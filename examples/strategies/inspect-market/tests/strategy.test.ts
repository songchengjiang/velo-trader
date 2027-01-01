// SPDX-License-Identifier: MIT OR Apache-2.0
import { assert, createTestHarness, test } from "@velo/strategy-sdk/testing";
import strategy from "../src/index";

test("inspect-market handles a local session", () => {
  const btc = "BTC-USD-PERP.HYPERLIQUID";
  const h = createTestHarness(strategy, {
    instrument: btc,
    fixtures: {
      instrument: { instrument: btc, symbol: "BTC", price_increment: "0.1", size_increment: "0.001" },
      status: { account_configured: false },
    },
  });
  h.start();
  assert.ok(h.logs.some(line => line.includes("tick=0.1")));
  h.stop();
});
